use super::{calculate, capture::Upload, AppError, AppState, RUNNERS};
use serde_json::{json, Value};
use std::time::Duration;
use uuid::Uuid;

#[derive(sqlx::FromRow)]
pub(super) struct Lobby {
    pub(super) account_id: String,
    pub(super) user_id: Uuid,
    pub(super) cm_id: i32,
    pub(super) round_no: i16,
    pub(super) race_num: i16,
    source: Value,
    pub(super) replay_id: Option<Uuid>,
    r2_key: Option<String>,
}

fn number(value: &Value) -> Option<u64> {
    value.as_u64().or_else(|| value.as_str()?.parse().ok())
}

fn recorded_seed(value: &Value) -> Option<i32> {
    let seed = value.as_i64().or_else(|| value.as_str()?.parse().ok())?;
    // Some exporters write the unsigned representation of the game's signed seed.
    i32::try_from(seed)
        .ok()
        .or_else(|| u32::try_from(seed).ok().map(|seed| seed as i32))
}

fn condition(value: &Value, labels: &[&str]) -> Option<u64> {
    if let Some(id) = number(value) {
        return Some(id);
    }
    let name = value.as_str()?;
    labels
        .iter()
        .position(|label| name.eq_ignore_ascii_case(label))
        .map(|index| index as u64 + 1)
}

fn roster_member(runner: &Value, account: &str) -> bool {
    runner["is_self"] == true
        || ["trainer_id", "viewer_id", "owner_viewer_id"]
            .iter()
            .any(|key| number(&runner[*key]).is_some_and(|id| id.to_string() == account))
}

pub(super) async fn recorded_race(
    db: &sqlx::PgPool,
    account: &str,
    cm_id: i32,
    round_no: i16,
    race_num: i16,
) -> Result<Option<Value>, sqlx::Error> {
    sqlx::query_scalar::<_, Value>(
        "SELECT race FROM trainer_cm_results
         CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(team_json->'races')='array'
               THEN team_json->'races' ELSE '[]' END) AS entries(race)
         WHERE account_id=$1 AND cm_id=$2 AND round_no=$3 AND race->>'race_num'=$4 LIMIT 1",
    )
    .bind(account)
    .bind(cm_id)
    .bind(round_no)
    .bind(race_num.to_string())
    .fetch_optional(db)
    .await
}

pub(super) fn recorded_win(race: &Value, account: &str) -> Option<bool> {
    let runners = race["runners"].as_array()?;
    let team = runners
        .iter()
        .find(|r| roster_member(r, account))?
        .get("team_id")?;
    let mut winners = runners
        .iter()
        .filter(|r| r["rank"] == 1 || r["finish_order"] == 1);
    let winner = winners.next()?;
    if winners.next().is_some() {
        return None;
    }
    Some(number(winner.get("team_id")?)? == number(team)?)
}

fn incompatible() -> AppError {
    AppError::BadRequest("The replay needs a complete CM field, your three runners, the winner and course conditions.".into())
}

fn first<'a>(object: &'a Value, names: &[&str]) -> Option<&'a Value> {
    names
        .iter()
        .find_map(|name| object.get(name).filter(|v| !v.is_null()))
}

fn snake_case(key: &str) -> String {
    let mut out = String::new();
    for letter in key.chars() {
        if letter.is_ascii_uppercase() {
            out.push('_');
        }
        out.push(letter.to_ascii_lowercase());
    }
    out
}

impl Lobby {
    pub(super) async fn from_recording(
        db: &sqlx::PgPool,
        account_id: String,
        user_id: Uuid,
        slot: super::ReplaySlot,
    ) -> Result<Self, AppError> {
        let source = recorded_race(db, &account_id, slot.cm_id, slot.round_no, slot.race_num)
            .await?
            .ok_or_else(|| {
                AppError::NotFound("No race data is available for this result.".into())
            })?;

        Ok(Self {
            account_id,
            user_id,
            cm_id: slot.cm_id,
            round_no: slot.round_no,
            race_num: slot.race_num,
            source,
            replay_id: None,
            r2_key: None,
        })
    }

    pub(super) fn from_replay(
        replay: crate::models::companion::RaceReplayRow,
        user_id: Uuid,
        slot: super::ReplaySlot,
    ) -> Result<Self, AppError> {
        if !matches!(replay.race_kind.as_str(), "cm" | "champions_meeting")
            || replay.cm_id.is_some_and(|id| id != slot.cm_id)
        {
            return Err(AppError::BadRequest(
                "This replay belongs to a different event.".into(),
            ));
        }
        if replay
            .r2_size_bytes
            .is_some_and(|n| !(1..=8388608).contains(&n))
        {
            return Err(incompatible());
        }
        let lobby = Self {
            account_id: replay.account_id,
            user_id,
            cm_id: slot.cm_id,
            round_no: slot.round_no,
            race_num: slot.race_num,
            source: replay.summary,
            replay_id: Some(replay.replay_id),
            r2_key: Some(replay.r2_key),
        };
        lobby.check_slot(&lobby.source)?;
        Ok(lobby)
    }

    fn check_slot(&self, race: &Value) -> Result<(), AppError> {
        for (names, value) in [
            (["cm_id", "cmId"], i64::from(self.cm_id)),
            (["round_no", "roundNo"], i64::from(self.round_no)),
            (["race_num", "raceNum"], i64::from(self.race_num)),
        ] {
            if let Some(recorded) = first(race, &names).and_then(number) {
                if value != 0 && recorded != 0 && Some(recorded) != value.try_into().ok() {
                    return Err(AppError::BadRequest(
                        "The meeting, round or race does not match the stored replay.".into(),
                    ));
                }
            }
        }
        Ok(())
    }

    pub(super) async fn load(&self, state: &AppState) -> Result<Upload, AppError> {
        let Some(key) = &self.r2_key else {
            return self.upload(&self.source).ok_or_else(incompatible);
        };
        let bucket = state.r2.as_ref().ok_or_else(super::unavailable)?;
        let compressed = bucket
            .get_object(&bucket.config.replays_bucket, key)
            .await
            .map_err(|_| super::unavailable())?
            .ok_or_else(|| AppError::NotFound("Race replay not found.".into()))?;
        let bytes = super::scenario::expand(&compressed).ok_or_else(incompatible)?;
        let payload: Value = serde_json::from_slice(&bytes).map_err(|_| incompatible())?;
        for source in [
            &payload,
            &payload["race"],
            &payload["data"],
            &payload["replay"],
            &self.source,
        ] {
            self.check_slot(source)?;
        }
        self.upload(&payload).ok_or_else(incompatible)
    }

    fn upload(&self, payload: &Value) -> Option<Upload> {
        let race = first(payload, &["data", "race"]).unwrap_or(payload);
        let room = first(race, &["room_info", "roomInfo"]).unwrap_or(&Value::Null);
        let lookup = |names: &[&str]| {
            [race, &payload["replay"], room, payload, &self.source]
                .into_iter()
                .find_map(|obj| first(obj, names))
        };
        let source = lookup(&[
            "race_horse_data_array",
            "raceHorseDataArray",
            "raceHorse",
            "<RaceHorse>k__BackingField",
            "runners",
        ])?
        .as_array()?;
        if source.len() != RUNNERS {
            return None;
        }
        let mut teams = Vec::new();
        let mut own = Vec::new();
        let scenario = lookup(&[
            "race_scenario",
            "raceScenario",
            "<SimDataBase64>k__BackingField",
            "simDataBase64",
        ])
        .and_then(Value::as_str)
        .and_then(super::scenario::ranks);
        let mut winners = Vec::new();
        let mut ranks = [None; RUNNERS];
        let mut runners = Vec::with_capacity(RUNNERS);
        for wrapper in source {
            let runner =
                first(wrapper, &["_responseHorseData", "responseHorseData"]).unwrap_or(wrapper);
            let entrant: serde_json::Map<_, _> = runner
                .as_object()?
                .iter()
                .map(|(key, value)| (snake_case(key), value.clone()))
                .collect();
            let mut entrant = Value::Object(entrant);
            let frame = number(&entrant["frame_order"])?;
            if roster_member(&entrant, &self.account_id) {
                own.push(frame);
            }
            let gate = usize::try_from(frame).ok()?.checked_sub(1)?;
            let rank = scenario
                .as_ref()
                .and_then(|places| places.get(gate).copied())
                .or_else(|| {
                    let place = number(first(&entrant, &["rank", "finish_order"])?)?;
                    (1..=9).contains(&place).then_some(place as u8)
                });
            *ranks.get_mut(gate)? = rank;
            if rank == Some(1) {
                winners.push(frame);
            }
            let team = number(first(
                &entrant,
                &["team_id", "viewer_id", "owner_viewer_id", "trainer_id"],
            )?)?;
            if !teams.contains(&team) {
                teams.push(team);
            }
            entrant["team_id"] = json!(teams.iter().position(|&id| id == team)? + 1);
            runners.push(entrant);
        }
        let attr = |names: &[&str]| number(lookup(names)?);
        let resolve = |value: i64, names: &[&str]| {
            if value > 0 {
                Some(value)
            } else {
                i64::try_from(attr(names)?).ok()
            }
        };
        let cm_id = resolve(i64::from(self.cm_id), &["cm_id", "cmId"])?;
        let round_no = resolve(i64::from(self.round_no), &["round_no", "roundNo"])?;
        let race_num = resolve(i64::from(self.race_num), &["race_num", "raceNum"])?;
        let winner = match winners.as_slice() {
            [gate] => *gate,
            [] => attr(&["winner_gate", "winnerGate"])?,
            _ => return None,
        };
        let own = if own.is_empty() {
            lookup(&["own_gates"])?.clone()
        } else {
            json!(own)
        };
        let course =
            attr(&["course_id", "courseId", "<CourseId>k__BackingField"]).or_else(|| {
                number(
                    &lookup(&[
                        "race_course_set",
                        "raceCourseSet",
                        "<RaceCourseSet>k__BackingField",
                    ])?["id"],
                )
            })?;
        let season = condition(
            lookup(&["season", "<Season>k__BackingField"])?,
            &["Spring", "Summer", "Fall", "Winter", "CherryBlossom"],
        )?;
        let weather = condition(
            lookup(&["weather", "<Weather>k__BackingField"])?,
            &["Sunny", "Cloudy", "Rainy", "Snow"],
        )?;
        let ground = condition(
            lookup(&[
                "ground_condition",
                "groundCondition",
                "<GroundCondition>k__BackingField",
            ])?,
            &["Good", "Soft", "Hard", "Bad"],
        )?;
        serde_json::from_value(json!({
            "cm_id":cm_id,
            "round_no":round_no,
            "race_num":race_num,
            "courseId":course,
            "raceInstanceId":attr(&["race_instance_id","raceInstanceId"]).filter(|id|*id>0),
            "season":season,
            "weather":weather,
            "ground_condition":ground,
            "own_gates":own,
            "winner_gate":winner,
            "ranks":ranks,
            "recorded_seed":lookup(&["random_seed","randomSeed","<RandomSeed>k__BackingField"]).and_then(recorded_seed),
            "grade":attr(&["grade","race_grade","raceGrade"]).and_then(|grade|u32::try_from(grade).ok()),
            "time":attr(&["race_time","raceTime"]).and_then(|time|u8::try_from(time).ok()),
            "is_dirt_grade":attr(&["is_dirt_grade","isDirtGrade"]).filter(|n|*n<=1),
            "runners":runners
        }))
        .ok()
    }
}

pub(crate) async fn run(state: AppState) {
    if state.simulator.is_none() {
        return;
    }
    let mut cursor = (String::new(), 0_i32, 0_i16, 0_i16, Uuid::nil());
    let mut since: Option<chrono::DateTime<chrono::Utc>> = None;
    let mut sweep_start = chrono::Utc::now();
    let mut next_retry = sweep_start + chrono::Duration::hours(1);
    loop {
        let page = sqlx::query_as::<_, Lobby>(include_str!("pending.sql"))
            .bind(&cursor.0)
            .bind(cursor.1)
            .bind(cursor.2)
            .bind(cursor.3)
            .bind(state.r2.is_some())
            .bind(cursor.4)
            .bind(since)
            .fetch_all(&state.db)
            .await;
        let more = match page {
            Ok(rows) => {
                let more = rows.len() == 16;
                for lobby in rows {
                    cursor = (
                        lobby.account_id.clone(),
                        lobby.cm_id,
                        lobby.round_no,
                        lobby.race_num,
                        lobby.replay_id.unwrap_or_default(),
                    );
                    match calculate(&state, lobby).await {
                        Ok(_) | Err(AppError::BadRequest(_)) => {}
                        Err(error) => tracing::warn!("Could not process CM win rate: {error}"),
                    }
                }
                more
            }
            Err(error) => {
                tracing::warn!("Could not read uploaded CM lobbies: {error}");
                false
            }
        };
        if !more {
            // Retry incomplete historical recordings hourly while checking newly synced ones every two minutes.
            since = Some(sweep_start);
            sweep_start = chrono::Utc::now();
            if sweep_start >= next_retry {
                since = None;
                next_retry = sweep_start + chrono::Duration::hours(1);
            }
            cursor = Default::default();
            tokio::time::sleep(Duration::from_secs(120)).await;
        }
    }
}
