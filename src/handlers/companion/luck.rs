use axum::{
    extract::{Path, Query, State},
    Json,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::collections::{BTreeMap, HashSet};

use super::{community_stats::snapshot, require_owner};
use crate::{errors::AppError, AppState};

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
    #[serde(skip_serializing_if = "Option::is_none")]
    second_hits: Option<i64>,
    trainers: i64,
    #[sqlx(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    odds: Option<PullOdds>,
}

#[derive(Serialize, Deserialize)]
struct PullOdds {
    high: f64,
    middle: f64,
    low: f64,
    average: f64,
}

#[derive(Serialize, Deserialize)]
struct PullTotals {
    attempts: i64,
    hits: i64,
    second_hits: i64,
    odds: PullOdds,
}

#[derive(Default, Serialize, Deserialize)]
struct Window {
    community: Vec<Sample>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    community_totals: BTreeMap<String, PullTotals>,
}

#[derive(Default, Serialize, Deserialize)]
struct Community {
    #[serde(flatten)]
    lifetime: Window,
    #[serde(skip_serializing_if = "Option::is_none")]
    last_30_days: Option<Window>,
}

impl Sample {
    fn group(&self) -> (i32, &str, &str, &str) {
        (self.group_id, &self.metric, &self.mode, &self.region)
    }
}

impl Community {
    fn match_personal_groups(&mut self, personal: &[Sample]) {
        let groups: HashSet<_> = personal.iter().map(Sample::group).collect();
        self.lifetime
            .community
            .retain(|row| groups.contains(&row.group()));

        if let Some(window) = &mut self.last_30_days {
            window.community.retain(|row| groups.contains(&row.group()));
        }
    }
}

#[derive(Serialize)]
pub(super) struct Comparison {
    personal: Vec<Sample>,
    #[serde(flatten)]
    community: Community,
}

impl Kind {
    fn source(self) -> &'static str {
        match self {
            Self::Pulls => {
                r#"
                SELECT account_id, banner_id AS group_id, gacha_type AS metric,
                       '' AS mode, '' AS region, rarity = 3 AS hit, (rarity = 2)::int AS second_tier
                FROM trainer_gacha_pulls
                WHERE rarity IN (1, 2, 3) AND gacha_type IN ('character', 'support')
            "#
            }
            Self::Training => {
                r#"
                SELECT account_id, scenario_id AS group_id, metric, run_mode AS mode,
                       region, stars = '3' AS hit, NULL::int AS second_tier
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

    async fn personal(self, db: &PgPool, account: &str) -> Result<Vec<Sample>, AppError> {
        let sql = format!(
            r#"
            SELECT group_id, metric, mode, region, COUNT(*) AS attempts,
                   COUNT(*) FILTER (WHERE hit) AS hits, SUM(second_tier) AS second_hits,
                   1::bigint AS trainers
            FROM ({}) AS records
            WHERE account_id = $1
            GROUP BY group_id, metric, mode, region
            ORDER BY group_id DESC, metric, mode, region
        "#,
            self.source()
        );

        Ok(sqlx::query_as(&sql).bind(account).fetch_all(db).await?)
    }
}

pub(super) async fn get_luck(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<LuckQuery>,
    super::RecordsViewer(auth_user): super::RecordsViewer,
) -> Result<Json<Comparison>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let personal = query.kind.personal(&state.db, &account_id).await?;
    if personal.is_empty() {
        return Ok(Json(Comparison {
            personal,
            community: Community::default(),
        }));
    }

    let key = match query.kind {
        Kind::Pulls => "pulls-v1",
        Kind::Training => "training-v1",
    };
    let mut community: Community = snapshot(&state.db, key).await?;
    community.match_personal_groups(&personal);

    Ok(Json(Comparison {
        personal,
        community,
    }))
}
