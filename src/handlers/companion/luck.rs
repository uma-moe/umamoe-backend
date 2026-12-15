use axum::{
    extract::{Path, Query, State},
    Json,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::time::Duration;

use super::{population::MIN_TRAINERS, require_owner};
use crate::{cache, errors::AppError, AppState};

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Kind {
    Pulls,
    Training,
}

#[derive(Deserialize)]
pub(super) struct LuckQuery {
    kind: Kind,
}

#[derive(sqlx::FromRow, Serialize, Deserialize)]
pub(super) struct Sample {
    group_id: i32,
    metric: String,
    mode: String,
    region: String,
    attempts: i64,
    hits: i64,
    trainers: i64,
}

#[derive(Serialize)]
pub(super) struct Comparison {
    personal: Vec<Sample>,
    community: Vec<Sample>,
}

impl Kind {
    fn source(self) -> &'static str {
        match self {
            Self::Pulls => {
                r#"
                SELECT account_id, banner_id AS group_id, gacha_type AS metric,
                       '' AS mode, '' AS region, rarity >= 3 AS hit
                FROM trainer_gacha_pulls
                WHERE rarity > 0 AND gacha_type IN ('character', 'support')
            "#
            }
            Self::Training => {
                r#"
                SELECT account_id, scenario_id AS group_id, metric, run_mode AS mode,
                       region, stars = '3' AS hit
                FROM training_runs
                CROSS JOIN LATERAL (VALUES
                    ('blue', sparks->>'blue_stars'),
                    ('pink', sparks->>'pink_stars')
                ) AS spark(metric, stars)
                WHERE status = 'completed' AND stars IN ('1', '2', '3')
            "#
            }
        }
    }

    async fn samples(self, db: &PgPool, account: Option<&str>) -> Result<Vec<Sample>, AppError> {
        let selection = if account.is_some() {
            "WHERE records.account_id = $1"
        } else {
            r#"LEFT JOIN companion_sync_prefs AS prefs USING (account_id)
               LEFT JOIN user_privacy_settings AS privacy USING (account_id)
               WHERE COALESCE(prefs.allow_anon_aggregates, TRUE)
                 AND NOT COALESCE(privacy.profile_hidden, FALSE)
                 AND (NOT $1 OR NOT COALESCE('companion_summary' = ANY(privacy.hidden_sections), FALSE))"#
        };
        let sql = format!(
            r#"
            SELECT group_id, metric, mode, region, COUNT(*) AS attempts,
                   COUNT(*) FILTER (WHERE hit) AS hits, COUNT(DISTINCT records.account_id) AS trainers
            FROM ({}) AS records
            {selection}
            GROUP BY group_id, metric, mode, region
            HAVING COUNT(DISTINCT records.account_id) >= $2
            ORDER BY group_id DESC, metric, mode, region
        "#,
            self.source()
        );

        let query = sqlx::query_as(&sql);
        let query = match account {
            Some(id) => query.bind(id).bind(1_i64),
            None => query
                .bind(matches!(self, Self::Training))
                .bind(MIN_TRAINERS),
        };
        Ok(query.fetch_all(db).await?)
    }
}

pub(super) async fn get_luck(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<LuckQuery>,
    super::RecordsViewer(auth_user): super::RecordsViewer,
) -> Result<Json<Comparison>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let personal = query.kind.samples(&state.db, Some(&account_id)).await?;
    if personal.is_empty() {
        return Ok(Json(Comparison {
            personal,
            community: vec![],
        }));
    }

    let key = format!("population:luck:{:?}", query.kind);
    let mut community: Vec<Sample> = match cache::get(&key) {
        Some(samples) => samples,
        None => {
            let samples = query.kind.samples(&state.db, None).await?;
            if let Err(error) = cache::set(&key, &samples, Duration::from_secs(300)) {
                tracing::warn!(%error, "Could not cache community rates");
            }
            samples
        }
    };
    community.retain(|sample| {
        personal.iter().any(|row| {
            row.group_id == sample.group_id
                && row.metric == sample.metric
                && row.mode == sample.mode
                && row.region == sample.region
        })
    });
    Ok(Json(Comparison {
        personal,
        community,
    }))
}
