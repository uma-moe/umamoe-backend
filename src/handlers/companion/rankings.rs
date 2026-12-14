use axum::{
    extract::{Query, State},
    Json,
};
use serde::{Deserialize, Serialize};

use crate::{errors::AppError, models::region::Region, AppState};

const PAGE_SIZE: i64 = 50;

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum Board {
    Runs,
    Awards,
    Titles,
    Trophies,
}

#[derive(Deserialize)]
pub(super) struct RankingsQuery {
    board: Board,
    #[serde(default)]
    region: Region,
    scenario: Option<i32>,
    card: Option<i32>,
    #[serde(default)]
    independent: bool,
    #[serde(default)]
    offset: u32,
}

#[derive(Serialize, sqlx::FromRow)]
pub(super) struct Standing {
    position: i64,
    total: i64,
    account_id: Option<String>,
    name: Option<String>,
    score: i64,
    titles: Option<i64>,
    trophies: Option<i64>,
    card_id: Option<i32>,
    scenario_id: Option<i32>,
    share_id: Option<String>,
    full_log: bool,
}

const RUNS: &str = r#"
    SELECT DISTINCT ON (account_id)
        account_id, rank_score AS score, card_id, scenario_id, share_id, redact_trainer,
        (has_turn_log AND share_scope = 'full_replay') AS full_log,
        NULL::bigint AS titles, NULL::bigint AS trophies
    FROM training_runs
    WHERE visibility = 'public' AND share_id IS NOT NULL
      AND status = 'completed' AND rank_score > 0
      AND region = $1 AND run_mode = $2
      AND ($3::int IS NULL OR scenario_id = $3)
      AND ($4::int IS NULL OR card_id = $4)
    ORDER BY account_id, rank_score DESC, completed_at ASC, run_id
"#;

const AWARDS: &str = r#"
    SELECT account_id, COUNT(*) FILTER (WHERE $1::text IS NULL OR kind = $1) AS score,
           COUNT(*) FILTER (WHERE kind = 'title') AS titles,
           COUNT(*) FILTER (WHERE kind = 'trophy') AS trophies,
           NULL::int AS card_id, NULL::int AS scenario_id, NULL::text AS share_id,
           FALSE AS redact_trainer, FALSE AS full_log
    FROM trainer_achievements
    WHERE kind IN ('title', 'trophy') AND item_id > 0
    GROUP BY account_id
"#;

pub(super) async fn rankings(
    _: super::RecordsViewer,
    State(state): State<AppState>,
    Query(query): Query<RankingsQuery>,
) -> Result<Json<Vec<Standing>>, AppError> {
    let runs = matches!(query.board, Board::Runs);
    let source = if runs { RUNS } else { AWARDS };
    // Redact before returning rows. Even a share link can identify an unclaimed account.
    let sql = format!(
        r#"
        WITH eligible AS (
            SELECT best.*,
                   NOT best.redact_trainer AND EXISTS (
                      SELECT 1 FROM linked_accounts l
                      WHERE l.account_id = best.account_id AND l.verification_status = 'verified'
                   ) AS claimed
            FROM ({source}) best
            LEFT JOIN user_privacy_settings p USING (account_id)
            LEFT JOIN companion_sync_prefs s USING (account_id)
            WHERE best.score > 0 AND COALESCE(s.allow_anon_aggregates, TRUE)
              AND NOT COALESCE(p.profile_hidden, FALSE)
              AND NOT COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
              AND NOT COALESCE({section} = ANY(p.hidden_sections), FALSE)
        ), ranked AS (
            SELECT *, RANK() OVER (ORDER BY score DESC) AS position,
                   COUNT(*) OVER () AS total
            FROM eligible
            ORDER BY score DESC, account_id
            LIMIT {PAGE_SIZE} OFFSET {offset}
        )
        SELECT r.position, r.total, r.score, r.titles, r.trophies, r.card_id, r.scenario_id,
               CASE WHEN r.claimed THEN r.account_id END AS account_id,
               CASE WHEN r.claimed THEN t.name END AS name,
               CASE WHEN r.claimed THEN r.share_id END AS share_id,
               (r.claimed AND r.full_log) AS full_log
        FROM ranked r
        LEFT JOIN trainer t ON t.account_id = r.account_id AND r.claimed
        ORDER BY r.score DESC, r.account_id
    "#,
        section = if runs {
            "'companion_summary'"
        } else {
            "'achievements'"
        },
        offset = query.offset
    );
    let statement = sqlx::query_as(&sql);
    let statement = match query.board {
        Board::Runs => statement
            .bind(query.region)
            .bind(if query.independent {
                "independent"
            } else {
                "manual"
            })
            .bind(query.scenario)
            .bind(query.card),
        other => {
            let kind = match other {
                Board::Titles => Some("title"),
                Board::Trophies => Some("trophy"),
                _ => None,
            };
            statement.bind(kind)
        }
    };
    Ok(Json(statement.fetch_all(&state.db).await?))
}
