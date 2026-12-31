use super::{calculate, capture::Upload, AppError, AppState, RUNNERS};
use chrono::{DateTime, Utc};
use serde_json::{json, Value};
use sqlx::PgPool;
use std::{
    collections::{HashMap, HashSet},
    sync::{OnceLock, RwLock},
    time::Duration,
};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CmScheduleCandidate {
    cm_id: i32,
    start_date: Option<i64>,
    end_date: Option<i64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct CmRoundWindow {
    round_no: i16,
    start_date: i64,
    end_date: i64,
}

static COURSE_ID_CACHE: OnceLock<RwLock<HashMap<u32, u32>>> = OnceLock::new();
static CM_ID_CACHE: OnceLock<RwLock<HashMap<u32, Vec<CmScheduleCandidate>>>> = OnceLock::new();
static CM_ROUND_CACHE: OnceLock<RwLock<HashMap<i32, Vec<CmRoundWindow>>>> = OnceLock::new();
static RESOURCES_HTTP: OnceLock<reqwest::Client> = OnceLock::new();

#[derive(Default)]
struct UploadHints {
    cm_id: Option<i32>,
    round_no: Option<i16>,
    race_num: Option<i16>,
    course_id: Option<u32>,
    own_gates: Option<Vec<u8>>,
}

#[derive(sqlx::FromRow)]
struct MatchedRecordedRace {
    cm_id: i32,
    round_no: i16,
    race_num: i16,
    race: Value,
}

fn resources_urls() -> Vec<String> {
    let mut urls = Vec::new();
    if let Ok(url) = std::env::var("RESOURCES_INTERNAL_URL") {
        let trimmed = url.trim().trim_end_matches('/').to_owned();
        if !trimmed.is_empty() {
            urls.push(trimmed);
        }
    }
    let is_beta = std::env::var("APP_ENV")
        .map(|v| v.eq_ignore_ascii_case("beta"))
        .unwrap_or(false);
    let defaults = if is_beta {
        [
            "http://umamoe-resources-beta:3204",
            "http://umamoe-resources:3204",
        ]
    } else {
        [
            "http://umamoe-resources:3204",
            "http://umamoe-resources-beta:3204",
        ]
    };
    for url in defaults {
        if !urls.iter().any(|existing| existing == url) {
            urls.push(url.to_owned());
        }
    }
    urls
}

pub(in crate::handlers::companion) async fn resolve_course_id(
    race_instance_id: u32,
) -> Option<u32> {
    if race_instance_id == 0 {
        return None;
    }
    let cache = COURSE_ID_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = cache.read() {
        if let Some(&course_id) = guard.get(&race_instance_id) {
            return Some(course_id);
        }
    }

    let client = RESOURCES_HTTP.get_or_init(|| {
        reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(4))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    });

    let sql = format!(
        "SELECT ri.id, r.course_set FROM race_instance ri JOIN race r ON r.id = ri.race_id WHERE ri.id = {race_instance_id}"
    );
    for base in resources_urls() {
        let Ok(mut url) = reqwest::Url::parse(&format!("{base}/resources/current/sql")) else {
            continue;
        };
        url.query_pairs_mut().append_pair("sql", &sql);
        let Ok(response) = client.get(url).send().await else {
            continue;
        };
        if !response.status().is_success() {
            continue;
        }
        let Ok(body) = response.json::<Value>().await else {
            continue;
        };
        let Some(rows) = body.get("rows").and_then(Value::as_array) else {
            continue;
        };
        for row in rows {
            let Some(cells) = row.as_array() else {
                continue;
            };
            let id = cells
                .first()
                .and_then(number)
                .and_then(|v| u32::try_from(v).ok());
            let course = cells
                .get(1)
                .and_then(number)
                .and_then(|v| u32::try_from(v).ok());
            if let (Some(id), Some(course)) = (id, course) {
                if id == race_instance_id && course > 0 {
                    if let Ok(mut guard) = cache.write() {
                        if guard.len() < 4096 {
                            guard.insert(id, course);
                        }
                    }
                    return Some(course);
                }
            }
        }
    }

    None
}

fn signed_number(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_u64().and_then(|v| i64::try_from(v).ok()))
        .or_else(|| value.as_str()?.trim().parse::<i64>().ok())
}

fn pick_cm_id(candidates: &[CmScheduleCandidate], recorded_at: DateTime<Utc>) -> Option<i32> {
    match candidates {
        [] => return None,
        [only] => return Some(only.cm_id),
        _ => {}
    }

    let ts = recorded_at.timestamp();
    const WINDOW_TOLERANCE_SECS: i64 = 7 * 86_400;

    if let Some(best) = candidates
        .iter()
        .filter_map(|candidate| {
            let start = candidate.start_date?;
            let end = candidate.end_date.unwrap_or(start);
            let low = start.min(end).saturating_sub(WINDOW_TOLERANCE_SECS);
            let high = start.max(end).saturating_add(WINDOW_TOLERANCE_SECS);
            if (low..=high).contains(&ts) {
                let mid = start / 2 + end / 2;
                Some((
                    ts.abs_diff(mid),
                    std::cmp::Reverse(candidate.cm_id),
                    candidate.cm_id,
                ))
            } else {
                None
            }
        })
        .min_by_key(|&(dist, rev_id, _)| (dist, rev_id))
    {
        return Some(best.2);
    }

    if let Some(best) = candidates
        .iter()
        .filter_map(|candidate| {
            let anchor = match (candidate.start_date, candidate.end_date) {
                (Some(start), Some(end)) => start / 2 + end / 2,
                (Some(start), None) => start,
                (None, Some(end)) => end,
                (None, None) => return None,
            };
            Some((
                ts.abs_diff(anchor),
                std::cmp::Reverse(candidate.cm_id),
                candidate.cm_id,
            ))
        })
        .min_by_key(|&(dist, rev_id, _)| (dist, rev_id))
    {
        return Some(best.2);
    }

    candidates.iter().map(|c| c.cm_id).max()
}

pub(in crate::handlers::companion) async fn resolve_cm_id(
    race_instance_id: u32,
    recorded_at: DateTime<Utc>,
) -> Option<i32> {
    if !(600_000..=609_999).contains(&race_instance_id) {
        return None;
    }
    let cache = CM_ID_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = cache.read() {
        if let Some(candidates) = guard.get(&race_instance_id) {
            return pick_cm_id(candidates, recorded_at);
        }
    }

    let client = RESOURCES_HTTP.get_or_init(|| {
        reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(4))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    });

    let sql = format!(
        "SELECT c.champions_id, MIN(s.start_date), MAX(s.end_date) \
         FROM champions_race_condition c \
         LEFT JOIN champions_schedule s ON s.id = c.champions_id \
         WHERE c.race_instance_id = {race_instance_id} \
         GROUP BY c.champions_id \
         ORDER BY c.champions_id DESC"
    );
    for base in resources_urls() {
        let Ok(mut url) = reqwest::Url::parse(&format!("{base}/resources/current/sql")) else {
            continue;
        };
        url.query_pairs_mut().append_pair("sql", &sql);
        let Ok(response) = client.get(url).send().await else {
            continue;
        };
        if !response.status().is_success() {
            continue;
        }
        let Ok(body) = response.json::<Value>().await else {
            continue;
        };
        let Some(rows) = body.get("rows").and_then(Value::as_array) else {
            continue;
        };
        let mut candidates = Vec::new();
        for row in rows {
            let Some(cells) = row.as_array() else {
                continue;
            };
            let Some(cm_id) = cells
                .first()
                .and_then(signed_number)
                .and_then(|v| i32::try_from(v).ok())
                .filter(|&v| v > 0)
            else {
                continue;
            };
            let start_date = cells.get(1).and_then(signed_number).filter(|&v| v > 0);
            let end_date = cells.get(2).and_then(signed_number).filter(|&v| v > 0);
            candidates.push(CmScheduleCandidate {
                cm_id,
                start_date,
                end_date,
            });
        }
        if !candidates.is_empty() {
            if let Ok(mut guard) = cache.write() {
                if guard.len() < 4096 {
                    guard.insert(race_instance_id, candidates.clone());
                }
            }
            return pick_cm_id(&candidates, recorded_at);
        }
    }

    None
}

fn pick_round_no(windows: &[CmRoundWindow], recorded_at: DateTime<Utc>) -> Option<i16> {
    if windows.is_empty() {
        return None;
    }
    let ts = recorded_at.timestamp();
    if let Some(exact) = windows
        .iter()
        .find(|w| ts >= w.start_date && ts <= w.end_date)
    {
        return Some(exact.round_no);
    }
    const GRACE_SECS: i64 = 3 * 3600;
    if let Some(near) = windows
        .iter()
        .filter(|w| {
            ts >= w.start_date.saturating_sub(GRACE_SECS)
                && ts <= w.end_date.saturating_add(GRACE_SECS)
        })
        .min_by_key(|w| {
            let mid = w.start_date / 2 + w.end_date / 2;
            ts.abs_diff(mid)
        })
    {
        return Some(near.round_no);
    }
    const MAX_DIST_SECS: u64 = 7 * 86_400;
    windows
        .iter()
        .map(|w| {
            let dist = if ts < w.start_date {
                (w.start_date - ts) as u64
            } else {
                (ts - w.end_date) as u64
            };
            (dist, w.round_no)
        })
        .filter(|&(dist, _)| dist <= MAX_DIST_SECS)
        .min_by_key(|&(dist, round_no)| (dist, round_no))
        .map(|(_, round_no)| round_no)
}

pub(in crate::handlers::companion) async fn resolve_cm_round_no(
    cm_id: i32,
    recorded_at: DateTime<Utc>,
) -> Option<i16> {
    if cm_id <= 0 {
        return None;
    }
    let cache = CM_ROUND_CACHE.get_or_init(|| RwLock::new(HashMap::new()));
    if let Ok(guard) = cache.read() {
        if let Some(windows) = guard.get(&cm_id) {
            return pick_round_no(windows, recorded_at);
        }
    }

    let client = RESOURCES_HTTP.get_or_init(|| {
        reqwest::Client::builder()
            .no_proxy()
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(4))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    });

    let sql = format!(
        "SELECT round, MIN(start_date), MAX(end_date) \
         FROM champions_round_schedule \
         WHERE champions_id = {cm_id} AND round IN (1, 2, 3) \
         GROUP BY round \
         ORDER BY round ASC"
    );
    for base in resources_urls() {
        let Ok(mut url) = reqwest::Url::parse(&format!("{base}/resources/current/sql")) else {
            continue;
        };
        url.query_pairs_mut().append_pair("sql", &sql);
        let Ok(response) = client.get(url).send().await else {
            continue;
        };
        if !response.status().is_success() {
            continue;
        }
        let Ok(body) = response.json::<Value>().await else {
            continue;
        };
        let Some(rows) = body.get("rows").and_then(Value::as_array) else {
            continue;
        };
        let mut windows = Vec::new();
        for row in rows {
            let Some(cells) = row.as_array() else {
                continue;
            };
            let Some(round_no) = cells
                .first()
                .and_then(signed_number)
                .and_then(|v| i16::try_from(v).ok())
                .filter(|&r| (1..=3).contains(&r))
            else {
                continue;
            };
            let Some(start_date) = cells.get(1).and_then(signed_number).filter(|&v| v > 0) else {
                continue;
            };
            let Some(end_date) = cells.get(2).and_then(signed_number).filter(|&v| v > 0) else {
                continue;
            };
            windows.push(CmRoundWindow {
                round_no,
                start_date,
                end_date,
            });
        }
        if !windows.is_empty() {
            if let Ok(mut guard) = cache.write() {
                if guard.len() < 1024 {
                    guard.insert(cm_id, windows.clone());
                }
            }
            return pick_round_no(&windows, recorded_at);
        }
    }

    None
}

async fn resolve_replay_race_num(
    db: &PgPool,
    account_id: &str,
    cm_id: i32,
    round_no: i16,
    replay_id: Uuid,
) -> Option<i16> {
    if round_no == 3 {
        return Some(1);
    }
    if !(1..=2).contains(&round_no) {
        return None;
    }

    #[derive(sqlx::FromRow)]
    struct ReplaySlotRow {
        replay_id: Uuid,
        round_no: Option<i16>,
        race_num: Option<i16>,
        recorded_at: DateTime<Utc>,
    }

    let table = if super::super::race_storage::read_new_race_tables() {
        "races"
    } else {
        "race_replays"
    };
    let slot_sql = format!(
        "SELECT replay_id, round_no, race_num, recorded_at
         FROM {table}
         WHERE account_id = $1
           AND cm_id = $2
           AND race_kind IN ('cm', 'champions_meeting')
           AND (round_no = $3 OR round_no IS NULL)
         ORDER BY recorded_at ASC, replay_id ASC"
    );
    let existing_replays = sqlx::query_as::<_, ReplaySlotRow>(&slot_sql)
        .bind(account_id)
        .bind(cm_id)
        .bind(round_no)
        .fetch_all(db)
        .await
        .ok()?;

    let mut used: HashSet<i16> = sqlx::query_scalar::<_, i16>(
        "SELECT race_num FROM trainer_cm_win_rates
         WHERE account_id = $1 AND cm_id = $2 AND round_no = $3",
    )
    .bind(account_id)
    .bind(cm_id)
    .bind(round_no)
    .fetch_all(db)
    .await
    .unwrap_or_default()
    .into_iter()
    .collect();

    let mut round_replays = Vec::new();
    for row in existing_replays {
        let belongs = match row.round_no {
            Some(r) => r == round_no,
            None => resolve_cm_round_no(cm_id, row.recorded_at).await == Some(round_no),
        };
        if belongs {
            if let Some(n) = row.race_num.filter(|&n| (1..=40).contains(&n)) {
                if row.replay_id == replay_id {
                    return Some(n);
                }
                used.insert(n);
            }
            round_replays.push(row.replay_id);
        }
    }

    let pos = round_replays.iter().position(|&id| id == replay_id)?;
    let preferred = i16::try_from(pos + 1)
        .ok()
        .filter(|&n| (1..=40).contains(&n));
    if let Some(n) = preferred {
        if !used.contains(&n) {
            return Some(n);
        }
    }
    (1_i16..=40).find(|n| !used.contains(n))
}

fn normalized_runner(wrapper: &Value) -> Option<Value> {
    let runner = first(wrapper, &["_responseHorseData", "responseHorseData"]).unwrap_or(wrapper);
    let mut entrant: serde_json::Map<_, _> = runner
        .as_object()?
        .iter()
        .map(|(key, value)| {
            let stripped = key
                .strip_prefix('<')
                .and_then(|rest| rest.strip_suffix(">k__BackingField"))
                .unwrap_or(key);
            (snake_case(stripped), value.clone())
        })
        .collect();
    if !entrant.contains_key("pow") {
        if let Some(v) = entrant
            .get("power")
            .or_else(|| entrant.get("power_value"))
            .cloned()
        {
            entrant.insert("pow".to_owned(), v);
        }
    }
    if !entrant.contains_key("wiz") {
        if let Some(v) = entrant
            .get("wit")
            .or_else(|| entrant.get("wisdom"))
            .or_else(|| entrant.get("intelligence"))
            .or_else(|| entrant.get("wiz_value"))
            .cloned()
        {
            entrant.insert("wiz".to_owned(), v);
        }
    }
    if !entrant.contains_key("speed") {
        if let Some(v) = entrant.get("speed_value").cloned() {
            entrant.insert("speed".to_owned(), v);
        }
    }
    if !entrant.contains_key("stamina") {
        if let Some(v) = entrant.get("stamina_value").cloned() {
            entrant.insert("stamina".to_owned(), v);
        }
    }
    if !entrant.contains_key("guts") {
        if let Some(v) = entrant.get("guts_value").cloned() {
            entrant.insert("guts".to_owned(), v);
        }
    }
    if !entrant.contains_key("skill_array") {
        if let Some(v) = entrant
            .get("skill_data_array")
            .or_else(|| entrant.get("skills"))
            .cloned()
        {
            entrant.insert("skill_array".to_owned(), v);
        }
    }
    Some(Value::Object(entrant))
}

fn payload_sources<'a>(payload: &'a Value, extra: &'a Value) -> [&'a Value; 6] {
    let race = first(payload, &["data", "race"]).unwrap_or(payload);
    let start_info = first(race, &["race_start_info", "raceStartInfo"]).unwrap_or(&Value::Null);
    let room = first(race, &["room_info", "roomInfo"]).unwrap_or(&Value::Null);
    [race, start_info, &payload["replay"], room, payload, extra]
}

fn find_in<'a>(sources: &[&'a Value], names: &[&str]) -> Option<&'a Value> {
    sources.iter().find_map(|obj| first(obj, names))
}

fn extract_raw_runners<'a>(sources: &[&'a Value]) -> Option<&'a [Value]> {
    find_in(
        sources,
        &[
            "race_horse_data_array",
            "raceHorseDataArray",
            "race_horse_data",
            "raceHorse",
            "<RaceHorse>k__BackingField",
            "runners",
        ],
    )?
    .as_array()
    .map(Vec::as_slice)
}

fn extract_player_member_gates(sources: &[&Value], runner_count: usize) -> Vec<u8> {
    let mut gates = Vec::new();
    let Some(members) = find_in(
        sources,
        &[
            "player_team_member_array",
            "playerTeamMemberArray",
            "PlayerTeamMemberArray",
            "<PlayerTeamMemberArray>k__BackingField",
        ],
    )
    .and_then(Value::as_array) else {
        return gates;
    };
    for member in members {
        let gate = match first(member, &["horseIndex", "horse_index"]) {
            Some(idx) => number(idx)
                .filter(|&n| (n as usize) < runner_count)
                .and_then(|n| u8::try_from(n + 1).ok()),
            None => first(member, &["frame_order", "frameOrder"])
                .and_then(number)
                .filter(|&n| n >= 1 && (n as usize) <= runner_count)
                .and_then(|n| u8::try_from(n).ok()),
        };
        if let Some(gate) = gate {
            if !gates.contains(&gate) {
                gates.push(gate);
            }
        }
    }
    gates
}

fn has_distinct_teams(entrants: &[Value]) -> bool {
    let mut teams = HashSet::new();
    for entrant in entrants {
        let Some(team) = first(entrant, &["team_id", "teamId"]).and_then(number) else {
            return false;
        };
        teams.insert(team);
    }
    teams.len() >= 2
}

fn unique_team_gates(entrants: &[Value], matched_indices: &HashSet<usize>) -> Option<Vec<u8>> {
    if matched_indices.is_empty() {
        return None;
    }
    let mut matched_teams = HashSet::new();
    let mut team_gates: HashMap<u64, Vec<u8>> = HashMap::new();
    for (idx, entrant) in entrants.iter().enumerate() {
        let gate = number(&entrant["frame_order"])
            .and_then(|n| u8::try_from(n).ok())
            .filter(|&n| n > 0)
            .unwrap_or((idx + 1) as u8);
        if let Some(team) = number(first(entrant, &["team_id", "teamId"])?) {
            team_gates.entry(team).or_default().push(gate);
            if matched_indices.contains(&idx) {
                matched_teams.insert(team);
            }
        } else {
            return None;
        }
    }
    if team_gates.len() < 2 || matched_teams.len() != 1 {
        return None;
    }
    let team = *matched_teams.iter().next()?;
    let mut gates = team_gates.remove(&team)?;
    gates.sort_unstable();
    gates.dedup();
    (!gates.is_empty()).then_some(gates)
}

fn raw_matched_gates(entrants: &[Value], matched: &HashSet<usize>) -> Option<Vec<u8>> {
    if matched.is_empty() || (entrants.len() > 1 && matched.len() == entrants.len()) {
        return None;
    }
    let mut gates: Vec<u8> = matched
        .iter()
        .map(|&idx| {
            number(&entrants[idx]["frame_order"])
                .and_then(|n| u8::try_from(n).ok())
                .filter(|&n| n > 0)
                .unwrap_or((idx + 1) as u8)
        })
        .collect();
    gates.sort_unstable();
    gates.dedup();
    (!gates.is_empty()).then_some(gates)
}

fn resolve_matched_gates(entrants: &[Value], matched: &HashSet<usize>) -> Option<Vec<u8>> {
    if has_distinct_teams(entrants) {
        unique_team_gates(entrants, matched)
    } else {
        raw_matched_gates(entrants, matched)
    }
}

fn gates_from_recorded_race(
    entrants: &[Value],
    recorded_race: &Value,
    account_id: &str,
) -> Option<Vec<u8>> {
    let runners = recorded_race.get("runners").and_then(Value::as_array)?;
    let mut own_team_ids = HashSet::new();
    let mut own_cards = Vec::new();
    for runner in runners {
        if roster_member(runner, account_id) {
            if let Some(team) = runner.get("team_id").and_then(number) {
                own_team_ids.insert(team);
            }
            if let Some(card) = runner.get("card_id").and_then(number) {
                if card > 0 {
                    own_cards.push(card);
                }
            }
        }
    }
    own_cards.sort_unstable();
    if own_team_ids.len() == 1 {
        let target_team = *own_team_ids.iter().next()?;
        let mut by_team = Vec::new();
        let mut team_cards = Vec::new();
        for (idx, entrant) in entrants.iter().enumerate() {
            if entrant.get("team_id").and_then(number) == Some(target_team) {
                let gate = number(&entrant["frame_order"])
                    .and_then(|n| u8::try_from(n).ok())
                    .filter(|&n| n > 0)
                    .unwrap_or((idx + 1) as u8);
                by_team.push(gate);
                if let Some(card) = entrant.get("card_id").and_then(number) {
                    team_cards.push(card);
                }
            }
        }
        team_cards.sort_unstable();
        if by_team.len() == 3 && (own_cards.is_empty() || team_cards == own_cards) {
            by_team.sort_unstable();
            return Some(by_team);
        }
    }
    if own_cards.len() == 3 {
        let mut groups: HashMap<u64, (Vec<u8>, Vec<u64>)> = HashMap::new();
        for (idx, entrant) in entrants.iter().enumerate() {
            let team = entrant.get("team_id").and_then(number)?;
            let gate = number(&entrant["frame_order"])
                .and_then(|n| u8::try_from(n).ok())
                .filter(|&n| n > 0)
                .unwrap_or((idx + 1) as u8);
            let card = entrant.get("card_id").and_then(number).unwrap_or(0);
            let entry = groups.entry(team).or_default();
            entry.0.push(gate);
            entry.1.push(card);
        }
        let mut matching = Vec::new();
        for (_, (mut gates, mut cards)) in groups {
            cards.sort_unstable();
            if gates.len() == 3 && cards == own_cards {
                gates.sort_unstable();
                matching.push(gates);
            }
        }
        if matching.len() == 1 {
            return matching.into_iter().next();
        }
    }
    None
}

pub(in crate::handlers::companion) async fn resolve_owner_gates_from_db(
    db: &PgPool,
    account_id: &str,
    payload: &Value,
    extra: &Value,
) -> Option<Vec<u8>> {
    resolve_owner_gates_from_db_with_tables(
        db,
        account_id,
        payload,
        extra,
        super::super::career_reads::read_new_career_tables(),
    )
    .await
}

pub(in crate::handlers::companion) async fn resolve_owner_gates_from_db_with_tables(
    db: &PgPool,
    account_id: &str,
    payload: &Value,
    extra: &Value,
    use_new_career_tables: bool,
) -> Option<Vec<u8>> {
    let sources = payload_sources(payload, extra);
    let raw_runners = extract_raw_runners(&sources)?;
    let entrants: Vec<Value> = raw_runners.iter().filter_map(normalized_runner).collect();
    if entrants.len() != raw_runners.len() || entrants.is_empty() {
        return None;
    }

    let trained_ids: Vec<i64> = entrants
        .iter()
        .filter_map(|e| e.get("trained_chara_id").and_then(number))
        .filter_map(|id| i64::try_from(id).ok().filter(|&v| v > 0))
        .collect();
    if !trained_ids.is_empty() {
        let mut owned_ids: HashSet<i64> = HashSet::new();
        let runs_table = if use_new_career_tables {
            "careers"
        } else {
            "training_runs"
        };
        let owned_runs_sql = format!(
            "SELECT trained_chara_id FROM {runs_table}
             WHERE account_id = $1 AND trained_chara_id = ANY($2)"
        );
        for sql in [
            "SELECT trained_chara_id FROM veteran_characters
             WHERE account_id = $1 AND trained_chara_id = ANY($2)",
            owned_runs_sql.as_str(),
            "SELECT trained_chara_id FROM trainer_cm_chara_stats
             WHERE account_id = $1 AND trained_chara_id = ANY($2)",
            "SELECT trained_chara_id FROM trainer_loh_chara_stats
             WHERE account_id = $1 AND trained_chara_id = ANY($2)",
        ] {
            if let Ok(rows) = sqlx::query_scalar::<_, i64>(sql)
                .bind(account_id)
                .bind(&trained_ids)
                .fetch_all(db)
                .await
            {
                owned_ids.extend(rows);
            }
        }
        if !owned_ids.is_empty() {
            let matched: HashSet<usize> = entrants
                .iter()
                .enumerate()
                .filter_map(|(idx, e)| {
                    let id = e
                        .get("trained_chara_id")
                        .and_then(number)
                        .and_then(|v| i64::try_from(v).ok())?;
                    owned_ids.contains(&id).then_some(idx)
                })
                .collect();
            if let Some(gates) = resolve_matched_gates(&entrants, &matched) {
                return Some(gates);
            }
        }
    }

    let trainer_name: Option<String> = sqlx::query_scalar(
        "SELECT name FROM trainer WHERE account_id = $1 AND name IS NOT NULL AND btrim(name) <> ''",
    )
    .bind(account_id)
    .fetch_optional(db)
    .await
    .ok()
    .flatten();
    if let Some(name) = trainer_name
        .map(|n| n.trim().to_owned())
        .filter(|n| !n.is_empty())
    {
        let mut matched: HashSet<usize> = entrants
            .iter()
            .enumerate()
            .filter_map(|(idx, e)| {
                e.get("trainer_name")
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|&n| n == name)
                    .map(|_| idx)
            })
            .collect();
        if matched.is_empty() {
            if let Some(users) =
                find_in(&sources, &["room_user_array", "roomUserArray"]).and_then(Value::as_array)
            {
                let matching_teams: HashSet<u64> = users
                    .iter()
                    .filter(|u| {
                        first(u, &["name", "trainer_name", "trainerName"])
                            .and_then(Value::as_str)
                            .map(str::trim)
                            == Some(name.as_str())
                    })
                    .filter_map(|u| first(u, &["team_id", "teamId"]).and_then(number))
                    .collect();
                if matching_teams.len() == 1 {
                    let target_team = *matching_teams.iter().next()?;
                    for (idx, e) in entrants.iter().enumerate() {
                        if e.get("team_id").and_then(number) == Some(target_team) {
                            matched.insert(idx);
                        }
                    }
                }
            }
        }
        if let Some(gates) = resolve_matched_gates(&entrants, &matched) {
            return Some(gates);
        }
    }

    None
}

async fn match_recorded_cm_race(
    db: &PgPool,
    account_id: &str,
    cm_id: i32,
    room_id: Option<i64>,
    random_seed: Option<i32>,
    race_instance_id: Option<i32>,
) -> Option<MatchedRecordedRace> {
    if room_id.is_none() && random_seed.is_none() {
        return None;
    }
    let rows = sqlx::query_as::<_, MatchedRecordedRace>(
        "SELECT r.cm_id, r.round_no, (f.race->>'race_num')::smallint AS race_num, f.race
         FROM trainer_cm_results r
         CROSS JOIN LATERAL jsonb_array_elements(
             CASE WHEN jsonb_typeof(r.team_json->'races') = 'array' THEN r.team_json->'races' ELSE '[]'::jsonb END
         ) AS f(race)
         WHERE r.account_id = $1
           AND ($2 = 0 OR r.cm_id = $2)
           AND f.race->>'race_num' ~ '^[1-9][0-9]?$'
           AND (
               ($3::bigint IS NOT NULL AND f.race->>'room_id' = $3::text)
               OR (
                   $3::bigint IS NULL
                   AND $4::int IS NOT NULL
                   AND f.race->>'random_seed' = $4::text
                   AND ($5::int IS NULL OR f.race->>'race_instance_id' = $5::text)
               )
           )
         LIMIT 2",
    )
    .bind(account_id)
    .bind(cm_id)
    .bind(room_id)
    .bind(random_seed)
    .bind(race_instance_id)
    .fetch_all(db)
    .await
    .ok()?;
    (rows.len() == 1).then(|| rows.into_iter().next().unwrap())
}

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
    #[sqlx(default)]
    setup_json: Option<Value>,
    #[sqlx(default)]
    recorded_at: Option<DateTime<Utc>>,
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
            setup_json: None,
            recorded_at: None,
        })
    }

    pub(super) fn from_replay(
        replay: crate::models::companion::RaceReplayRow,
        setup_json: Option<Value>,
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
        if setup_json.is_none()
            && replay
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
            r2_key: replay.r2_key,
            setup_json,
            recorded_at: Some(replay.recorded_at),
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
        let loaded_race_setup =
            if self.setup_json.is_none() && super::super::race_storage::read_new_race_tables() {
                if let Some(replay_id) = self.replay_id {
                    super::super::race_storage::load_race_setup(&state.db, replay_id)
                        .await
                        .ok()
                        .flatten()
                } else {
                    None
                }
            } else {
                None
            };
        let setup_ref = self.setup_json.as_ref().or(loaded_race_setup.as_ref());
        let payload = if let Some(setup) = setup_ref {
            for source in [
                setup,
                &setup["race"],
                &setup["data"],
                &setup["replay"],
                &self.source,
            ] {
                self.check_slot(source)?;
            }
            setup.clone()
        } else if let Some(key) = &self.r2_key {
            let loaded = crate::handlers::companion::work_dir::read_recording_from_work_dir_or_r2(
                state.work_dir.as_deref(),
                state.r2.as_deref(),
                key,
                32 * 1024 * 1024,
            )
            .await
            .map_err(|err| match err {
                crate::handlers::companion::work_dir::ReadRecordingError::Corrupt { .. } => {
                    incompatible()
                }
                crate::handlers::companion::work_dir::ReadRecordingError::R2NotConfigured
                | crate::handlers::companion::work_dir::ReadRecordingError::Storage(_) => {
                    super::unavailable()
                }
            })?
            .ok_or_else(|| AppError::NotFound("Race replay not found.".into()))?;
            let payload = loaded.payload;
            for source in [
                &payload,
                &payload["race"],
                &payload["data"],
                &payload["replay"],
                &self.source,
            ] {
                self.check_slot(source)?;
            }
            payload
        } else {
            self.source.clone()
        };
        let hints = self.resolve_hints(&state.db, &payload).await;
        self.upload_with_hints(&payload, &hints)
            .ok_or_else(incompatible)
    }

    async fn resolve_hints(&self, db: &PgPool, payload: &Value) -> UploadHints {
        let mut hints = UploadHints::default();
        let sources = payload_sources(payload, &self.source);

        let has_course = find_in(
            &sources,
            &["course_id", "courseId", "<CourseId>k__BackingField"],
        )
        .and_then(number)
        .is_some_and(|id| id > 0)
            || find_in(
                &sources,
                &[
                    "race_course_set",
                    "raceCourseSet",
                    "RaceCourseSet",
                    "<RaceCourseSet>k__BackingField",
                ],
            )
            .and_then(|set| first(set, &["id", "Id", "<Id>k__BackingField"]))
            .and_then(number)
            .is_some_and(|id| id > 0);
        let race_instance = find_in(
            &sources,
            &[
                "race_instance_id",
                "raceInstanceId",
                "RaceInstanceId",
                "<RaceInstanceId>k__BackingField",
            ],
        )
        .and_then(number)
        .and_then(|v| u32::try_from(v).ok())
        .filter(|&v| v > 0);
        if !has_course {
            if let Some(instance_id) = race_instance {
                hints.course_id = resolve_course_id(instance_id).await;
            }
        }

        let room_id = find_in(&sources, &["room_id", "roomId"])
            .and_then(number)
            .and_then(|v| i64::try_from(v).ok())
            .filter(|&v| v > 0);
        let seed = find_in(
            &sources,
            &["random_seed", "randomSeed", "<RandomSeed>k__BackingField"],
        )
        .and_then(recorded_seed);

        let mut matched_race: Option<Value> = None;
        if self.cm_id == 0 || self.round_no == 0 || self.race_num == 0 {
            if let Some(found) = match_recorded_cm_race(
                db,
                &self.account_id,
                self.cm_id,
                room_id,
                seed,
                race_instance.and_then(|v| i32::try_from(v).ok()),
            )
            .await
            {
                hints.cm_id = Some(found.cm_id);
                hints.round_no = Some(found.round_no);
                hints.race_num = Some(found.race_num);
                matched_race = Some(found.race);
            }
        }

        let payload_cm_id = find_in(&sources, &["cm_id", "cmId", "champions_id", "championsId"])
            .and_then(number)
            .and_then(|v| i32::try_from(v).ok())
            .filter(|&v| v > 0);
        if self.cm_id == 0 && hints.cm_id.is_none() && payload_cm_id.is_none() {
            if let (Some(instance_id), Some(recorded_at)) = (race_instance, self.recorded_at) {
                hints.cm_id = resolve_cm_id(instance_id, recorded_at).await;
            }
        }
        let effective_cm_id = if self.cm_id > 0 {
            Some(self.cm_id)
        } else {
            hints.cm_id.or(payload_cm_id)
        };

        let payload_round_no = find_in(&sources, &["round_no", "roundNo"])
            .and_then(number)
            .and_then(|v| i16::try_from(v).ok())
            .filter(|&v| (1..=3).contains(&v));
        if self.round_no == 0 && hints.round_no.is_none() && payload_round_no.is_none() {
            if let (Some(cm_id), Some(recorded_at)) = (effective_cm_id, self.recorded_at) {
                hints.round_no = resolve_cm_round_no(cm_id, recorded_at).await;
            }
        }
        let effective_round_no = if self.round_no > 0 {
            Some(self.round_no)
        } else {
            hints.round_no.or(payload_round_no)
        };

        let payload_race_num = find_in(&sources, &["race_num", "raceNum"])
            .and_then(number)
            .and_then(|v| i16::try_from(v).ok())
            .filter(|&v| (1..=40).contains(&v));
        if self.race_num == 0 && hints.race_num.is_none() && payload_race_num.is_none() {
            if let (Some(cm_id), Some(round_no), Some(replay_id)) =
                (effective_cm_id, effective_round_no, self.replay_id)
            {
                hints.race_num =
                    resolve_replay_race_num(db, &self.account_id, cm_id, round_no, replay_id).await;
            }
        }

        if let Some(raw_runners) = extract_raw_runners(&sources) {
            let entrants: Vec<Value> = raw_runners.iter().filter_map(normalized_runner).collect();
            if entrants.len() == RUNNERS {
                let has_direct_owner = entrants.iter().any(|e| roster_member(e, &self.account_id))
                    || find_in(&sources, &["own_gates"])
                        .and_then(Value::as_array)
                        .is_some_and(|gates| gates.len() == 3)
                    || extract_player_member_gates(&sources, RUNNERS).len() == 3;
                if !has_direct_owner {
                    if matched_race.is_none()
                        && self.cm_id > 0
                        && self.round_no > 0
                        && self.race_num > 0
                    {
                        matched_race = recorded_race(
                            db,
                            &self.account_id,
                            self.cm_id,
                            self.round_no,
                            self.race_num,
                        )
                        .await
                        .ok()
                        .flatten();
                    }
                    if let Some(race) = matched_race.as_ref() {
                        hints.own_gates =
                            gates_from_recorded_race(&entrants, race, &self.account_id);
                    }
                    if hints.own_gates.is_none() {
                        hints.own_gates = resolve_owner_gates_from_db(
                            db,
                            &self.account_id,
                            payload,
                            &self.source,
                        )
                        .await;
                    }
                }
            }
        }

        hints
    }

    fn upload_with_hints(&self, payload: &Value, hints: &UploadHints) -> Option<Upload> {
        let sources = payload_sources(payload, &self.source);
        let lookup = |names: &[&str]| find_in(&sources, names);
        let source = extract_raw_runners(&sources)?;
        if source.len() != RUNNERS {
            return None;
        }
        let room_own_team = find_in(&sources, &["room_user_array", "roomUserArray"])
            .and_then(Value::as_array)
            .and_then(|users| {
                users.iter().find_map(|u| {
                    let viewer = first(u, &["viewer_id", "viewerId", "trainer_id", "trainerId"])
                        .and_then(number)?;
                    (viewer.to_string() == self.account_id)
                        .then(|| first(u, &["team_id", "teamId"]).and_then(number))
                        .flatten()
                })
            });
        let mut teams = Vec::new();
        let mut own = Vec::new();
        let scenario = lookup(&[
            "race_scenario",
            "raceScenario",
            "<SimDataBase64>k__BackingField",
            "simDataBase64",
        ])
        .and_then(Value::as_str)
        .and_then(super::scenario::ranks)
        .or_else(|| {
            let arr = lookup(&["ranks"])?.as_array()?;
            if arr.len() != RUNNERS {
                return None;
            }
            let mut out = [0_u8; RUNNERS];
            for (slot, val) in out.iter_mut().zip(arr.iter()) {
                let rank = number(val).and_then(|n| u8::try_from(n).ok())?;
                if !(1..=9).contains(&rank) {
                    return None;
                }
                *slot = rank;
            }
            Some(out)
        });
        let mut winners = Vec::new();
        let mut ranks = [None; RUNNERS];
        let mut runners = Vec::with_capacity(RUNNERS);
        for wrapper in source {
            let mut entrant = normalized_runner(wrapper)?;
            let frame = number(&entrant["frame_order"])?;
            let in_room_team =
                room_own_team.is_some() && entrant.get("team_id").and_then(number) == room_own_team;
            if roster_member(&entrant, &self.account_id) || in_room_team {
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
        let resolve = |value: i64, hint: Option<i64>, names: &[&str]| {
            if value > 0 {
                Some(value)
            } else if let Some(h) = hint.filter(|&v| v > 0) {
                Some(h)
            } else {
                i64::try_from(attr(names)?).ok()
            }
        };
        let cm_id = resolve(
            i64::from(self.cm_id),
            hints.cm_id.map(i64::from),
            &["cm_id", "cmId", "champions_id", "championsId"],
        )?;
        let round_no = resolve(
            i64::from(self.round_no),
            hints.round_no.map(i64::from),
            &["round_no", "roundNo"],
        )?;
        let race_num = resolve(
            i64::from(self.race_num),
            hints.race_num.map(i64::from),
            &["race_num", "raceNum"],
        )?;
        let winner = match winners.as_slice() {
            [gate] => *gate,
            [] => attr(&["winner_gate", "winnerGate"])?,
            _ => return None,
        };
        let own = if !own.is_empty() {
            json!(own)
        } else if let Some(gates) =
            lookup(&["own_gates"]).filter(|v| v.as_array().is_some_and(|items| items.len() == 3))
        {
            gates.clone()
        } else {
            let member_gates = extract_player_member_gates(&sources, RUNNERS);
            if member_gates.len() == 3 {
                json!(member_gates)
            } else if let Some(gates) = hints.own_gates.as_ref().filter(|g| g.len() == 3) {
                json!(gates)
            } else {
                return None;
            }
        };
        let course = attr(&["course_id", "courseId", "<CourseId>k__BackingField"])
            .filter(|&id| id > 0)
            .or_else(|| {
                let set = lookup(&[
                    "race_course_set",
                    "raceCourseSet",
                    "RaceCourseSet",
                    "<RaceCourseSet>k__BackingField",
                ])?;
                number(first(set, &["id", "Id", "<Id>k__BackingField"])?).filter(|&id| id > 0)
            })
            .or_else(|| hints.course_id.map(u64::from))?;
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
            "raceInstanceId":attr(&["race_instance_id","raceInstanceId","RaceInstanceId"]).filter(|id|*id>0),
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
    let pending_sql = if super::super::race_storage::read_new_race_tables() {
        include_str!("pending_races.sql")
    } else {
        include_str!("pending.sql")
    };
    loop {
        let page = match sqlx::query_as::<_, Lobby>(pending_sql)
            .bind(&cursor.0)
            .bind(cursor.1)
            .bind(cursor.2)
            .bind(cursor.3)
            .bind(state.r2.is_some())
            .bind(cursor.4)
            .bind(since)
            .fetch_all(&state.db)
            .await
        {
            Ok(rows) => Ok(rows),
            Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
                sqlx::query_as::<_, Lobby>(
                    "WITH candidates AS (
                        SELECT r.account_id, r.cm_id, r.round_no,
                               CASE WHEN f.race->>'race_num' ~ '^[1-9][0-9]?$' THEN (f.race->>'race_num')::smallint END AS race_num,
                               f.race AS source, NULL::uuid AS replay_id, NULL::text AS r2_key,
                               NULL::jsonb AS setup_json, r.recorded_at AS recorded_at
                        FROM trainer_cm_results r
                        CROSS JOIN LATERAL jsonb_array_elements(
                            CASE WHEN jsonb_typeof(team_json->'races') = 'array' THEN team_json->'races' ELSE '[]' END
                        ) AS f(race)
                        WHERE f.race#>'{runners,0,speed}' IS NOT NULL OR f.race#>'{race_horse_data_array,0,speed}' IS NOT NULL
                        UNION ALL
                        SELECT r.account_id, COALESCE(r.cm_id, 0), 0::smallint, 0::smallint,
                               summary, replay_id, r2_key, NULL::jsonb AS setup_json, r.recorded_at
                        FROM race_replays r
                        WHERE $5 AND r.race_kind IN ('cm', 'champions_meeting')
                          AND (r.r2_size_bytes IS NULL OR r.r2_size_bytes BETWEEN 1 AND 8388608)
                          AND ($7::timestamptz IS NULL OR r.updated_at >= $7)
                    )
                    SELECT c.*, owner.user_id
                    FROM candidates c
                    JOIN LATERAL (
                        SELECT user_id FROM linked_accounts l
                        WHERE l.account_id = c.account_id AND verification_status = 'verified'
                          AND EXISTS (
                              SELECT 1 FROM companion_sessions s WHERE s.user_id = l.user_id
                              AND s.last_used_at IS NOT NULL AND s.revoked_at IS NULL AND 'companion:ingest' = ANY(s.scopes)
                          )
                        ORDER BY user_id LIMIT 1
                    ) owner ON TRUE
                    LEFT JOIN companion_sync_prefs p ON p.account_id = c.account_id
                    WHERE (c.account_id,c.cm_id,c.round_no,c.race_num,COALESCE(c.replay_id,'00000000-0000-0000-0000-000000000000'::uuid)) > ($1,$2,$3,$4,$6)
                      AND c.race_num IS NOT NULL
                      AND COALESCE(p.sync_cm_results,TRUE)
                      AND (c.replay_id IS NULL OR COALESCE(p.sync_replays,TRUE))
                      AND NOT EXISTS (
                          SELECT 1 FROM trainer_cm_win_rates s
                          WHERE (s.account_id,s.cm_id,s.round_no,s.race_num) = (c.account_id,c.cm_id,c.round_no,c.race_num)
                            OR s.replay_id = c.replay_id
                      )
                    ORDER BY c.account_id,c.cm_id,c.round_no,c.race_num,c.replay_id NULLS FIRST
                    LIMIT 16",
                )
                .bind(&cursor.0)
                .bind(cursor.1)
                .bind(cursor.2)
                .bind(cursor.3)
                .bind(state.r2.is_some())
                .bind(cursor.4)
                .bind(since)
                .fetch_all(&state.db)
                .await
            }
            Err(err) => Err(err),
        };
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

#[cfg(test)]
mod tests {
    use super::*;

    fn scrubbed_cm_payload() -> Value {
        let runners: Vec<Value> = (0..9)
            .map(|idx| {
                json!({
                    "team_id": idx % 3,
                    "team_member_id": idx / 3 + 1,
                    "frame_order": idx + 1,
                    "card_id": 100101 + idx * 100,
                    "trained_chara_id": 5000 + idx,
                    "trainer_name": format!("Trainer {}", idx % 3),
                    "speed": 1200,
                    "stamina": 900,
                    "power": 910,
                    "guts": 700,
                    "wit": 1010,
                    "running_style": 2,
                    "motivation": 3,
                    "proper_distance_short": 1,
                    "proper_distance_mile": 6,
                    "proper_distance_middle": 8,
                    "proper_distance_long": 7,
                    "proper_running_style_nige": 1,
                    "proper_running_style_senko": 7,
                    "proper_running_style_sashi": 1,
                    "proper_running_style_oikomi": 1,
                    "proper_ground_turf": 7,
                    "proper_ground_dirt": 1,
                    "rank": if idx == 3 { 1 } else { idx + 2 },
                    "skill_data_array": [{"skill_id": 200011, "level": 1}]
                })
            })
            .collect();
        json!({
            "room_info": {
                "room_id": 888111,
                "race_instance_id": 600027,
                "season": 1,
                "weather": 2,
                "ground_condition": 1,
                "random_seed": 12345
            },
            "room_user_array": [
                {"room_id": 888111, "team_id": 0, "name": "Trainer 0"},
                {"room_id": 888111, "team_id": 1, "name": "Trainer 1"},
                {"room_id": 888111, "team_id": 2, "name": "Trainer 2"}
            ],
            "race_horse_data_array": runners
        })
    }

    #[test]
    fn scrubbed_cm_payload_parses_with_course_and_owner_gate_hints() {
        let payload = scrubbed_cm_payload();
        let lobby = Lobby {
            account_id: "280420104509".to_owned(),
            user_id: Uuid::nil(),
            cm_id: 24,
            round_no: 1,
            race_num: 1,
            source: json!({"race_instance_id": 600027}),
            replay_id: Some(Uuid::nil()),
            r2_key: Some("u/280420104509/2026-12/test.json.gz".to_owned()),
            setup_json: None,
            recorded_at: None,
        };
        let hints = UploadHints {
            course_id: Some(10606),
            own_gates: Some(vec![1, 4, 7]),
            ..UploadHints::default()
        };

        let mut upload = lobby
            .upload_with_hints(&payload, &hints)
            .expect("scrubbed CM payload should parse with hints");
        let prepared = upload
            .prepare()
            .expect("prepared CM upload should be valid");
        assert!(upload.won());
        assert_eq!(upload.lineup.course, 10606);
        assert_eq!(upload.lineup.instance, Some(600027));
        assert_eq!(
            prepared.own,
            [true, false, false, true, false, false, true, false, false]
        );
    }

    #[test]
    fn resolve_matched_gates_handles_zero_indexed_teams_ambiguity_and_non_team_races() {
        let cm_entrants: Vec<Value> = (0..9)
            .map(|idx| json!({"team_id": idx % 3, "frame_order": idx + 1}))
            .collect();
        let single_match = HashSet::from([3_usize]);
        assert_eq!(
            resolve_matched_gates(&cm_entrants, &single_match),
            Some(vec![1, 4, 7])
        );

        let ambiguous = HashSet::from([0_usize, 1_usize]);
        assert_eq!(resolve_matched_gates(&cm_entrants, &ambiguous), None);

        let room_match_entrants: Vec<Value> = (0..9)
            .map(|idx| json!({"team_id": 0, "frame_order": idx + 1}))
            .collect();
        assert_eq!(
            resolve_matched_gates(&room_match_entrants, &HashSet::from([2_usize])),
            Some(vec![3])
        );
    }

    #[test]
    fn pick_round_no_maps_cm23_timestamps_to_exact_round() {
        let windows = vec![
            CmRoundWindow {
                round_no: 1,
                start_date: 1797631200,
                end_date: 1797803999,
            },
            CmRoundWindow {
                round_no: 2,
                start_date: 1797804000,
                end_date: 1797976799,
            },
            CmRoundWindow {
                round_no: 3,
                start_date: 1797976800,
                end_date: 1798149599,
            },
        ];
        let r1 = DateTime::from_timestamp(1797700000, 0).unwrap();
        let r2 = DateTime::from_timestamp(1797886527, 0).unwrap();
        let r3 = DateTime::from_timestamp(1798100000, 0).unwrap();
        assert_eq!(pick_round_no(&windows, r1), Some(1));
        assert_eq!(pick_round_no(&windows, r2), Some(2));
        assert_eq!(pick_round_no(&windows, r3), Some(3));
    }

    #[test]
    fn pick_cm_id_resolves_unique_and_scheduled_cups() {
        let recorded = DateTime::<Utc>::from_timestamp(1_760_000_000, 0).unwrap();
        assert_eq!(pick_cm_id(&[], recorded), None);
        assert_eq!(
            pick_cm_id(
                &[CmScheduleCandidate {
                    cm_id: 24,
                    start_date: None,
                    end_date: None,
                }],
                recorded
            ),
            Some(24)
        );
        let candidates = [
            CmScheduleCandidate {
                cm_id: 12,
                start_date: Some(1_730_000_000),
                end_date: Some(1_730_500_000),
            },
            CmScheduleCandidate {
                cm_id: 24,
                start_date: Some(1_759_900_000),
                end_date: Some(1_760_400_000),
            },
        ];
        assert_eq!(pick_cm_id(&candidates, recorded), Some(24));

        let much_later = DateTime::<Utc>::from_timestamp(1_790_000_000, 0).unwrap();
        assert_eq!(pick_cm_id(&candidates, much_later), Some(24));

        let much_earlier = DateTime::<Utc>::from_timestamp(1_720_000_000, 0).unwrap();
        assert_eq!(pick_cm_id(&candidates, much_earlier), Some(12));
    }
}
