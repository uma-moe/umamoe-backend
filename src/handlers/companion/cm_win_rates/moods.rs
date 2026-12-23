use super::{
    capture::{Field, Upload},
    count_wins, require_owner, run_engine, start_run,
    stored::Lobby,
    unavailable, AppError, AppState, CmWinRate, Finishes, Operation, RecordsViewer, ReplaySlot,
    Simulator, RUNNERS, RUNS,
};
use axum::{
    extract::{Path, State},
    response::{IntoResponse, Response},
    Json,
};
use serde::Deserialize;
use serde_json::json;
use uuid::Uuid;

#[derive(sqlx::FromRow)]
struct StoredRace {
    #[sqlx(flatten)]
    result: CmWinRate,
    replay_input: Option<sqlx::types::Json<Upload>>,
}

impl StoredRace {
    async fn restore(
        &self,
        state: &AppState,
        account: &str,
        owner: Uuid,
    ) -> Result<Upload, AppError> {
        let slot = ReplaySlot {
            cm_id: self.result.cm_id,
            round_no: self.result.round_no,
            race_num: self.result.race_num,
        };
        let lobby = match self.result.replay_id {
            Some(id) => {
                let (replay, setup_json) =
                    super::super::fetch_owned_replay_with_setup(&state.db, account, id).await?;
                Lobby::from_replay(replay, setup_json, owner, slot)?
            }
            None => Lobby::from_recording(&state.db, account.to_owned(), owner, slot).await?,
        };
        lobby.load(state).await
    }

    async fn field(
        &mut self,
        state: &AppState,
        account: &str,
        owner: Uuid,
    ) -> Result<Field, AppError> {
        let mut upload = match self.replay_input.take() {
            Some(input) => input.0,
            None => self.restore(state, account, owner).await?,
        };
        let field = upload.prepare()?;
        let original = &self.result;
        let same_runners = original.runners.len() == RUNNERS
            && upload
                .results()
                .iter()
                .zip(original.runners.iter())
                .all(|(runner, stored)| {
                    runner.frame_order == stored.frame_order
                        && runner.team_id == stored.team_id
                        && runner.card_id == stored.card_id
                        && runner.running_style == stored.running_style
                        && runner.is_self == stored.is_self
                        && (runner.rank == Some(1)) == (stored.rank == Some(1))
                });

        if !same_runners
            || upload.won() != original.won
            || upload.lineup.cm_id != original.cm_id
            || upload.lineup.round_no != original.round_no
            || upload.lineup.race_num != original.race_num
        {
            return Err(AppError::BadRequest(
                "The stored race no longer matches this CM result.".into(),
            ));
        }
        Ok(field)
    }
}

pub(in crate::handlers::companion) async fn draw_moods(
    RecordsViewer(owner): RecordsViewer,
    State(state): State<AppState>,
    Path((account, cm_id, round_no, race_num)): Path<(String, i32, i16, i16)>,
) -> Result<Response, AppError> {
    require_owner(&state, &owner, &account).await?;
    let mut race = sqlx::query_as::<_, StoredRace>(
        "SELECT cm_id, round_no, race_num, replay_id, team_wins, dealt_team_wins, runs, won,
                TRUE AS race_details_visible,
                runners, replay_input, replay_input IS NOT NULL AS replay_available,
                round_no < 3 AND dealt_team_wins IS NULL AS can_draw_moods
         FROM trainer_cm_win_rates
         WHERE account_id=$1 AND user_id=$2 AND cm_id=$3 AND round_no=$4 AND race_num=$5",
    )
    .bind(&account)
    .bind(owner.user_id)
    .bind(cm_id)
    .bind(round_no)
    .bind(race_num)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("No CM estimate found for this race.".into()))?;

    if !race.result.can_draw_moods {
        return Ok(Json(race.result).into_response());
    }

    let simulator = state.simulator.as_deref().ok_or_else(unavailable)?;
    let _run = match start_run(simulator, owner.user_id, Operation::WinRate) {
        Ok(permit) => permit,
        Err(response) => return Ok(response),
    };

    let field = race.field(&state, &account, owner.user_id).await?;
    estimate(
        &state,
        simulator,
        owner.user_id,
        &account,
        &mut race.result,
        field,
    )
    .await?;
    Ok(Json(race.result).into_response())
}

#[derive(Deserialize)]
struct Draws {
    #[serde(flatten)]
    finishes: Finishes,
    moods: Vec<[u8; RUNNERS]>,
    gates: Vec<[u8; RUNNERS]>,
}

impl Draws {
    fn wins(self, own: &[bool; RUNNERS]) -> Result<i16, AppError> {
        // Older engines may ignore moodDeal or reshuffle the field when dealing.
        let fixed_gates = self.gates.len() == RUNS
            && self
                .gates
                .iter()
                .all(|row| row == &[1, 2, 3, 4, 5, 6, 7, 8, 9]);
        let fresh_moods = self.moods.len() == RUNS
            && self
                .moods
                .iter()
                .flatten()
                .all(|level| (2..=5).contains(level))
            && self.moods.iter().any(|row| row != &self.moods[0]);
        if !fixed_gates || !fresh_moods {
            return Err(unavailable());
        }
        count_wins(self.finishes, own)
    }
}

pub(super) async fn dealt_wins(simulator: &Simulator, mut field: Field) -> Result<i16, AppError> {
    // When estimating both modes together, keep the same sequence of race seeds.
    field.request["moodDeal"] = json!("championsMeeting");
    let draws: Draws = run_engine(simulator, "/sim/monte-carlo", &field.request).await?;
    draws.wins(&field.own)
}

pub(super) async fn estimate(
    state: &AppState,
    simulator: &Simulator,
    owner: Uuid,
    account: &str,
    result: &mut CmWinRate,
    field: Field,
) -> Result<(), AppError> {
    let wins = dealt_wins(simulator, field).await?;

    let stored = sqlx::query_scalar::<_, i16>(
        "UPDATE trainer_cm_win_rates w SET dealt_team_wins=COALESCE(w.dealt_team_wins, $6)
         WHERE w.account_id=$1 AND w.user_id=$2 AND w.cm_id=$3 AND w.round_no=$4 AND w.race_num=$5
           AND w.team_wins=$7 AND w.replay_id IS NOT DISTINCT FROM $8 AND w.round_no < 3
           AND EXISTS (SELECT 1 FROM linked_accounts l WHERE l.account_id=$1 AND l.user_id=$2
                       AND l.verification_status='verified')
         RETURNING dealt_team_wins",
    )
    .bind(account)
    .bind(owner)
    .bind(result.cm_id)
    .bind(result.round_no)
    .bind(result.race_num)
    .bind(wins)
    .bind(result.team_wins)
    .bind(result.replay_id)
    .fetch_optional(&state.db)
    .await?
    .ok_or_else(|| AppError::NotFound("CM result no longer available.".into()))?;

    result.dealt_team_wins = Some(stored);
    result.can_draw_moods = false;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn draws() -> Draws {
        let mut moods = vec![[3; RUNNERS]; RUNS];
        moods[1][0] = 4;
        Draws {
            finishes: Finishes {
                runs: RUNS,
                finish_order: vec![[0, 1, 2, 3, 4, 5, 6, 7, 8]; RUNS],
            },
            gates: vec![[1, 2, 3, 4, 5, 6, 7, 8, 9]; RUNS],
            moods,
        }
    }

    #[test]
    fn rejects_an_engine_that_kept_the_captured_moods() {
        let mut unchanged = draws();
        unchanged.moods.fill([3; RUNNERS]);
        assert!(unchanged.wins(&[false; RUNNERS]).is_err());
    }

    #[test]
    fn rejects_an_engine_that_moved_runners_to_different_gates() {
        let mut reshuffled = draws();
        reshuffled.gates[0].swap(1, 2);
        assert!(reshuffled.wins(&[false; RUNNERS]).is_err());
    }
}
