mod capture;
mod moods;
pub(super) use moods::draw_moods;
mod replay;
pub(super) mod scenario;
pub(super) use replay::replay;
pub(in crate::handlers::companion) mod stored;
#[cfg(test)]
use capture::Upload;
pub(crate) use stored::run as process_cm_uploads;
pub(in crate::handlers::companion) use stored::{
    resolve_cm_id, resolve_cm_round_no, resolve_course_id, resolve_owner_gates_from_db,
};
#[cfg(test)]
mod tests;

use super::AuthenticatedUser;
use super::{enforce_section_visibility, require_owner, RecordsViewer};
use crate::{
    errors::AppError,
    handlers::{
        simulator::Simulator,
        simulator_guard::{Refused, RouteLimit, Run, SimulatorGuard},
    },
    models::companion::CmWinRate,
    AppState,
};
use axum::{
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::PgPool;
use std::time::Duration;
use tokio::sync::{Semaphore, SemaphorePermit};
use uuid::Uuid;

const RUNS: usize = 1000;
const RUNNERS: usize = 9;
static SIMULATION_SLOTS: Semaphore = Semaphore::const_new(3);
// Reserve capacity for live playback when multiple 1,000-run estimates are pending.
static ESTIMATE_SLOTS: Semaphore = Semaphore::const_new(2);

#[derive(Deserialize)]
pub(super) struct Filter {
    cm_id: Option<i32>,
}

pub(super) async fn list(
    RecordsViewer(viewer): RecordsViewer,
    State(state): State<AppState>,
    Path(account): Path<String>,
    Query(query): Query<Filter>,
) -> Result<Json<Vec<CmWinRate>>, AppError> {
    enforce_section_visibility(&state, Some(&viewer), &account, "cm_results").await?;
    Ok(Json(
        outcomes(&state.db, &account, query.cm_id, viewer.user_id).await?,
    ))
}

pub(super) async fn outcomes_with_tables(
    db: &PgPool,
    account: &str,
    cm_id: Option<i32>,
    viewer: Uuid,
    use_new_tables: bool,
) -> Result<Vec<CmWinRate>, sqlx::Error> {
    if use_new_tables {
        return sqlx::query_as(
            "SELECT w.cm_id, w.round_no, w.race_num, w.team_wins, w.dealt_team_wins, w.runs, w.won,
                    (w.user_id=$3 OR (w.replay_id IS NOT NULL AND r.visibility='public' AND NOT r.redact_trainer)) AS race_details_visible,
                    CASE
                        WHEN w.user_id=$3 OR (w.replay_id IS NOT NULL AND r.visibility='public' AND NOT r.redact_trainer)
                        THEN w.runners
                        ELSE '[]'::jsonb
                    END AS runners,
                    w.user_id=$3 AND w.round_no < 3 AND w.dealt_team_wins IS NULL AND (
                        w.replay_input IS NOT NULL OR w.replay_id IS NOT NULL OR w.has_mood_draw_source
                    ) AS can_draw_moods,
                    CASE WHEN w.user_id=$3 THEN w.replay_id END AS replay_id,
                    w.replay_input IS NOT NULL AND (
                        w.user_id=$3 OR (w.replay_id IS NOT NULL AND r.visibility='public' AND NOT r.redact_trainer)
                    ) AS replay_available
             FROM trainer_cm_win_rates w
             JOIN linked_accounts l ON l.account_id=w.account_id AND l.user_id=w.user_id
             LEFT JOIN races r ON r.replay_id=w.replay_id AND r.account_id=w.account_id
             WHERE w.account_id=$1 AND ($2::int IS NULL OR w.cm_id=$2)
               AND l.verification_status='verified'
             ORDER BY w.cm_id DESC, w.round_no, w.race_num",
        )
        .bind(account)
        .bind(cm_id)
        .bind(viewer)
        .fetch_all(db)
        .await;
    }

    let fast = sqlx::query_as(
        "SELECT w.cm_id, w.round_no, w.race_num, w.team_wins, w.dealt_team_wins, w.runs, w.won,
                (w.user_id=$3 OR (w.replay_id IS NOT NULL AND r.visibility='public' AND NOT r.redact_trainer)) AS race_details_visible,
                CASE
                    WHEN w.user_id=$3 OR (w.replay_id IS NOT NULL AND r.visibility='public' AND NOT r.redact_trainer)
                    THEN w.runners
                    ELSE '[]'::jsonb
                END AS runners,
                w.user_id=$3 AND w.round_no < 3 AND w.dealt_team_wins IS NULL AND (
                    w.replay_input IS NOT NULL OR w.replay_id IS NOT NULL OR w.has_mood_draw_source
                ) AS can_draw_moods,
                CASE WHEN w.user_id=$3 THEN w.replay_id END AS replay_id,
                w.replay_input IS NOT NULL AND (
                    w.user_id=$3 OR (w.replay_id IS NOT NULL AND r.visibility='public' AND NOT r.redact_trainer)
                ) AS replay_available
         FROM trainer_cm_win_rates w
         JOIN linked_accounts l ON l.account_id=w.account_id AND l.user_id=w.user_id
         LEFT JOIN race_replays r ON r.replay_id=w.replay_id AND r.account_id=w.account_id
         WHERE w.account_id=$1 AND ($2::int IS NULL OR w.cm_id=$2)
           AND l.verification_status='verified'
         ORDER BY w.cm_id DESC, w.round_no, w.race_num",
    )
    .bind(account)
    .bind(cm_id)
    .bind(viewer)
    .fetch_all(db)
    .await;

    match fast {
        Ok(rows) => Ok(rows),
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            sqlx::query_as(
                "SELECT w.cm_id, w.round_no, w.race_num, w.team_wins, w.dealt_team_wins, w.runs, w.won,
                        (w.user_id=$3 OR (w.replay_id IS NOT NULL AND r.visibility='public' AND NOT r.redact_trainer)) AS race_details_visible,
                        CASE
                            WHEN w.user_id=$3 OR (w.replay_id IS NOT NULL AND r.visibility='public' AND NOT r.redact_trainer)
                            THEN w.runners
                            ELSE '[]'::jsonb
                        END AS runners,
                        w.user_id=$3 AND w.round_no < 3 AND w.dealt_team_wins IS NULL AND (
                            w.replay_input IS NOT NULL OR w.replay_id IS NOT NULL OR EXISTS (
                                SELECT 1 FROM trainer_cm_results t
                                CROSS JOIN LATERAL jsonb_array_elements(CASE WHEN jsonb_typeof(t.team_json->'races')='array'
                                     THEN t.team_json->'races' ELSE '[]' END) AS entries(race)
                                WHERE t.account_id=w.account_id AND t.cm_id=w.cm_id AND t.round_no=w.round_no
                                  AND race->>'race_num'=w.race_num::text
                                  AND (race#>'{runners,0,speed}' IS NOT NULL OR race#>'{race_horse_data_array,0,speed}' IS NOT NULL)
                            )
                        ) AS can_draw_moods,
                        CASE WHEN w.user_id=$3 THEN w.replay_id END AS replay_id,
                        w.replay_input IS NOT NULL AND (
                            w.user_id=$3 OR (w.replay_id IS NOT NULL AND r.visibility='public' AND NOT r.redact_trainer)
                        ) AS replay_available
                 FROM trainer_cm_win_rates w
                 JOIN linked_accounts l ON l.account_id=w.account_id AND l.user_id=w.user_id
                 LEFT JOIN race_replays r ON r.replay_id=w.replay_id AND r.account_id=w.account_id
                 WHERE w.account_id=$1 AND ($2::int IS NULL OR w.cm_id=$2)
                   AND l.verification_status='verified'
                 ORDER BY w.cm_id DESC, w.round_no, w.race_num",
            )
            .bind(account)
            .bind(cm_id)
            .bind(viewer)
            .fetch_all(db)
            .await
        }
        Err(err) => Err(err),
    }
}

pub(super) async fn outcomes(
    db: &PgPool,
    account: &str,
    cm_id: Option<i32>,
    viewer: Uuid,
) -> Result<Vec<CmWinRate>, sqlx::Error> {
    outcomes_with_tables(
        db,
        account,
        cm_id,
        viewer,
        super::race_storage::read_new_race_tables(),
    )
    .await
}

fn busy(seconds: u64) -> Response {
    (
        StatusCode::TOO_MANY_REQUESTS,
        [(header::RETRY_AFTER, seconds.to_string())],
        Json(json!({"error":"Simulator busy. Retry shortly."})),
    )
        .into_response()
}

fn conflict() -> Response {
    (
        StatusCode::CONFLICT,
        Json(json!({"error":"This race or slot already has a different result."})),
    )
        .into_response()
}

async fn existing(db: &PgPool, lobby: &stored::Lobby) -> Result<Option<Response>, AppError> {
    let stored = sqlx::query_as::<_, CmWinRate>(
        "SELECT replay_id, cm_id, round_no, race_num, team_wins, dealt_team_wins, runs, won, runners,
                TRUE AS race_details_visible,
                round_no < 3 AND dealt_team_wins IS NULL AS can_draw_moods,
                replay_input IS NOT NULL AS replay_available
         FROM trainer_cm_win_rates WHERE account_id = $1 AND user_id = $6 AND
             ((cm_id = $2 AND round_no = $3 AND race_num = $4) OR replay_id = $5)",
    )
    .bind(&lobby.account_id)
    .bind(lobby.cm_id)
    .bind(lobby.round_no)
    .bind(lobby.race_num)
    .bind(lobby.replay_id)
    .bind(lobby.user_id)
    .fetch_optional(db)
    .await?;

    Ok(stored.map(|row| {
        if row.replay_id == lobby.replay_id
            && row.cm_id == lobby.cm_id
            && row.round_no == lobby.round_no
            && row.race_num == lobby.race_num
        {
            Json(row).into_response()
        } else {
            conflict()
        }
    }))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ReplaySlot {
    cm_id: i32,
    round_no: i16,
    race_num: i16,
}

pub(super) async fn from_replay(
    RecordsViewer(owner): RecordsViewer,
    State(state): State<AppState>,
    Path((account, replay_id)): Path<(String, Uuid)>,
    Json(slot): Json<ReplaySlot>,
) -> Result<Response, AppError> {
    require_owner(&state, &owner, &account).await?;
    if slot.cm_id <= 0 || slot.round_no <= 0 || slot.race_num <= 0 {
        return Err(AppError::BadRequest(
            "Choose a valid meeting, round and race.".into(),
        ));
    }
    let (replay, setup_json) =
        super::fetch_owned_replay_with_setup(&state.db, &account, replay_id).await?;
    let lobby = stored::Lobby::from_replay(replay, setup_json, owner.user_id, slot)?;
    calculate(&state, lobby).await
}

async fn captured_wins(simulator: &Simulator, field: &capture::Field) -> Result<i16, AppError> {
    let finishes = run_engine(simulator, "/sim/monte-carlo", &field.request).await?;
    count_wins(finishes, &field.own)
}

pub(super) async fn forecast(
    RecordsViewer(owner): RecordsViewer,
    State(state): State<AppState>,
    Path(account): Path<String>,
    Json(mut lineup): Json<capture::Lineup>,
) -> Result<Response, AppError> {
    require_owner(&state, &owner, &account).await?;
    let field = lineup.prepare()?;
    let simulator = state.simulator.as_deref().ok_or_else(unavailable)?;
    let _run = match start_run(simulator, owner.user_id, Operation::WinRate) {
        Ok(permit) => permit,
        Err(response) => return Ok(response),
    };

    let wins = captured_wins(simulator, &field).await?;
    let estimate = json!({
        "cm_id": lineup.cm_id,
        "round_no": lineup.round_no,
        "race_num": lineup.race_num,
        "team_wins": wins,
        "runs": RUNS
    });

    Ok((
        [(header::CACHE_CONTROL, "private, no-store")],
        Json(estimate),
    )
        .into_response())
}

async fn calculate(state: &AppState, mut lobby: stored::Lobby) -> Result<Response, AppError> {
    if let Some(response) = existing(&state.db, &lobby).await? {
        return Ok(response);
    }
    let simulator = state.simulator.as_deref().ok_or_else(unavailable)?;
    let user_id = lobby.user_id;
    let account = &lobby.account_id;
    let _run = match start_run(simulator, user_id, Operation::WinRate) {
        Ok(permit) => permit,
        Err(response) => return Ok(response),
    };

    let mut upload = lobby.load(state).await?;
    let field = upload.prepare()?;
    let lineup = &upload.lineup;
    if lobby.cm_id == 0 || lobby.round_no == 0 || lobby.race_num == 0 {
        lobby.cm_id = lineup.cm_id;
        lobby.round_no = lineup.round_no;
        lobby.race_num = lineup.race_num;
        if let Some(response) = existing(&state.db, &lobby).await? {
            return Ok(response);
        }
    }

    let recorded = stored::recorded_race(
        &state.db,
        account,
        lineup.cm_id,
        lineup.round_no,
        lineup.race_num,
    )
    .await?;
    if let Some(won) = recorded
        .as_ref()
        .and_then(|race| stored::recorded_win(race, account))
    {
        if upload.won() != won {
            return Err(AppError::BadRequest(
                "The winning team differs from the synced CM result.".into(),
            ));
        }
    }

    let wins = captured_wins(simulator, &field).await?;
    let mut result = CmWinRate {
        cm_id: lineup.cm_id,
        round_no: lineup.round_no,
        race_num: lineup.race_num,
        runs: RUNS as i16,
        replay_available: upload.recorded_seed.is_some(),
        race_details_visible: true,
        runners: sqlx::types::Json(upload.results()),
        team_wins: wins,
        dealt_team_wins: (lineup.round_no == 3).then_some(wins),
        can_draw_moods: lineup.round_no < 3,
        won: upload.won(),
        replay_id: lobby.replay_id,
    };

    let has_mood_draw_source =
        upload.recorded_seed.is_some() || lobby.replay_id.is_some() || recorded.is_some();
    let inserted = match sqlx::query(
        "INSERT INTO trainer_cm_win_rates
             (user_id,account_id,cm_id,round_no,race_num,won,team_wins,runs,replay_id,runners,replay_input,dealt_team_wins,has_mood_draw_source)
         SELECT user_id,account_id,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13
         FROM linked_accounts
         WHERE user_id = $1 AND account_id = $2 AND verification_status = 'verified'
           AND ($9::uuid IS NOT NULL OR EXISTS (
               SELECT 1 FROM trainer_cm_results t
               WHERE t.account_id = $2 AND t.cm_id = $3 AND t.round_no = $4
               FOR KEY SHARE
           ))
         ON CONFLICT DO NOTHING",
    )
    .bind(user_id)
    .bind(account)
    .bind(result.cm_id)
    .bind(result.round_no)
    .bind(result.race_num)
    .bind(result.won)
    .bind(result.team_wins)
    .bind(result.runs)
    .bind(lobby.replay_id)
    .bind(&result.runners)
    .bind(upload.recorded_seed.map(|_| sqlx::types::Json(&upload)))
    .bind(result.dealt_team_wins)
    .bind(has_mood_draw_source)
    .execute(&state.db)
    .await
    {
        Ok(res) => res,
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            sqlx::query(
                "INSERT INTO trainer_cm_win_rates
                     (user_id,account_id,cm_id,round_no,race_num,won,team_wins,runs,replay_id,runners,replay_input,dealt_team_wins)
                 SELECT user_id,account_id,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12
                 FROM linked_accounts
                 WHERE user_id = $1 AND account_id = $2 AND verification_status = 'verified'
                   AND ($9::uuid IS NOT NULL OR EXISTS (
                       SELECT 1 FROM trainer_cm_results t
                       WHERE t.account_id = $2 AND t.cm_id = $3 AND t.round_no = $4
                       FOR KEY SHARE
                   ))
                 ON CONFLICT DO NOTHING",
            )
            .bind(user_id)
            .bind(account)
            .bind(result.cm_id)
            .bind(result.round_no)
            .bind(result.race_num)
            .bind(result.won)
            .bind(result.team_wins)
            .bind(result.runs)
            .bind(lobby.replay_id)
            .bind(&result.runners)
            .bind(upload.recorded_seed.map(|_| sqlx::types::Json(&upload)))
            .bind(result.dealt_team_wins)
            .execute(&state.db)
            .await?
        }
        Err(err) => return Err(err.into()),
    };

    if inserted.rows_affected() == 0 {
        require_owner(state, &AuthenticatedUser { user_id }, account).await?;
        return Ok(existing(&state.db, &lobby).await?.unwrap_or_else(conflict));
    }
    if let Some(replay_id) = lobby.replay_id {
        let _ = sqlx::query(
            "UPDATE race_replays
             SET cm_id = COALESCE(cm_id, $2),
                 round_no = COALESCE(round_no, $3),
                 race_num = COALESCE(race_num, $4)
             WHERE replay_id = $1 AND account_id = $5
               AND (cm_id IS NULL OR round_no IS NULL OR race_num IS NULL)",
        )
        .bind(replay_id)
        .bind(result.cm_id)
        .bind(result.round_no)
        .bind(result.race_num)
        .bind(account)
        .execute(&state.db)
        .await;
    }
    // Persist the captured estimate first so it survives a missing or interrupted second batch.
    if result.can_draw_moods {
        if let Err(error) =
            moods::estimate(state, simulator, user_id, account, &mut result, field).await
        {
            tracing::warn!("Captured CM estimate saved, mood draws unavailable: {error}");
        }
    }

    Ok(Json(result).into_response())
}

#[derive(Clone, Copy)]
enum Operation {
    WinRate,
    Replay,
}

impl Operation {
    fn reserve(self, guard: &SimulatorGuard, user_id: Uuid) -> Result<Run, Refused> {
        match self {
            // The background worker and owner-triggered estimates share one allowance.
            Self::WinRate => guard.startRun(
                &format!("cm-estimate:{user_id}"),
                "cm-win-rates",
                RouteLimit::Fixed {
                    runs: 40,
                    window: Duration::from_secs(60),
                },
            ),
            // A full meeting has 81 races. The default route allowance supports 96 single races.
            Self::Replay => {
                guard.startRun(&user_id.to_string(), "cm-replay", RouteLimit::PerMinute(12))
            }
        }
    }
}

struct SimulationPermit {
    _slot: SemaphorePermit<'static>,
    _estimate: Option<SemaphorePermit<'static>>,
    _run: Run,
}

fn start_run(
    simulator: &Simulator,
    user_id: Uuid,
    operation: Operation,
) -> Result<SimulationPermit, Response> {
    let estimate = match operation {
        Operation::WinRate => Some(ESTIMATE_SLOTS.try_acquire().map_err(|_| busy(2))?),
        Operation::Replay => None,
    };
    let slot = SIMULATION_SLOTS.try_acquire().map_err(|_| busy(2))?;
    let run = match operation.reserve(&simulator.guard, user_id) {
        Ok(run) => run,
        Err(Refused::Running) => return Err(busy(2)),
        Err(Refused::TooMany { retryAfter }) => return Err(busy(retryAfter)),
    };

    Ok(SimulationPermit {
        _slot: slot,
        _estimate: estimate,
        _run: run,
    })
}

fn unavailable() -> AppError {
    AppError::ServiceUnavailable("Could not simulate this race. Try again later.".into())
}

#[derive(Deserialize)]
struct Finishes {
    runs: usize,
    finish_order: Vec<[u8; RUNNERS]>,
}

fn count_wins(finishes: Finishes, own: &[bool; RUNNERS]) -> Result<i16, AppError> {
    if finishes.runs != RUNS || finishes.finish_order.len() != RUNS {
        return Err(unavailable());
    }
    let mut wins = 0;
    for order in finishes.finish_order {
        let mut seen = [false; RUNNERS];
        for index in order {
            let slot = seen.get_mut(usize::from(index)).ok_or_else(unavailable)?;
            if *slot {
                return Err(unavailable());
            }
            *slot = true;
        }
        wins += i16::from(own[usize::from(order[0])]);
    }
    Ok(wins)
}

async fn run_engine<T: serde::de::DeserializeOwned>(
    simulator: &Simulator,
    path: &str,
    request: &Value,
) -> Result<T, AppError> {
    let mut url = simulator.baseUrl.clone();
    url.set_path(path);
    let mut response = simulator
        .client
        .post(url)
        .timeout(Duration::from_secs(110))
        .json(request)
        .send()
        .await
        .map_err(|_| unavailable())?;
    if matches!(
        response.status(),
        StatusCode::BAD_REQUEST | StatusCode::UNPROCESSABLE_ENTITY
    ) {
        return Err(AppError::BadRequest(
            "The simulator could not read this CM capture or course.".into(),
        ));
    }
    if !response.status().is_success() {
        return Err(unavailable());
    }

    let mut bytes = Vec::new();
    while let Some(chunk) = response.chunk().await.map_err(|_| unavailable())? {
        if bytes.len() + chunk.len() > 16 * 1024 * 1024 {
            return Err(unavailable());
        }
        bytes.extend_from_slice(&chunk);
    }
    serde_json::from_slice(&bytes).map_err(|_| unavailable())
}
