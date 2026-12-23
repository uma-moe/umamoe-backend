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

fn is_missing_relation_or_column(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(db_err)
            if matches!(db_err.code().as_deref(), Some("42P01") | Some("42703"))
    )
}

impl Kind {
    fn raw_source(self) -> &'static str {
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

    async fn personal_from_rollups(
        self,
        db: &PgPool,
        account: &str,
    ) -> Result<Option<Vec<Sample>>, AppError> {
        let rows = match self {
            Self::Pulls => {
                sqlx::query_as::<_, Sample>(
                    r#"
                    SELECT banner_id AS group_id,
                           gacha_type AS metric,
                           '' AS mode,
                           '' AS region,
                           (rarity_3_pulls + rarity_2_pulls + rarity_1_pulls)::bigint AS attempts,
                           rarity_3_pulls::bigint AS hits,
                           rarity_2_pulls::bigint AS second_hits,
                           1::bigint AS trainers
                    FROM trainer_gacha_banner_summary
                    WHERE account_id = $1
                      AND gacha_type IN ('character', 'support')
                      AND (rarity_3_pulls + rarity_2_pulls + rarity_1_pulls) > 0
                    ORDER BY banner_id DESC, gacha_type
                    "#,
                )
                .bind(account)
                .fetch_all(db)
                .await
            }
            Self::Training => {
                sqlx::query_as::<_, Sample>(
                    r#"
                    SELECT group_id, metric, mode, region, attempts, hits,
                           NULL::bigint AS second_hits, 1::bigint AS trainers
                    FROM (
                        SELECT scenario_id AS group_id, 'blue'::text AS metric, run_mode AS mode, region,
                               blue_recorded_count AS attempts, blue_3star_count AS hits
                        FROM trainer_run_region_rollup
                        WHERE account_id = $1 AND blue_recorded_count > 0
                        UNION ALL
                        SELECT scenario_id AS group_id, 'pink'::text AS metric, run_mode AS mode, region,
                               pink_recorded_count AS attempts, pink_3star_count AS hits
                        FROM trainer_run_region_rollup
                        WHERE account_id = $1 AND pink_recorded_count > 0
                    ) rolled
                    ORDER BY group_id DESC, metric, mode, region
                    "#,
                )
                .bind(account)
                .fetch_all(db)
                .await
            }
        };

        match rows {
            Ok(list) if !list.is_empty() => Ok(Some(list)),
            Ok(_) => Ok(None),
            Err(err) if is_missing_relation_or_column(&err) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    async fn personal(self, db: &PgPool, account: &str) -> Result<Vec<Sample>, AppError> {
        if let Some(rolled) = self.personal_from_rollups(db, account).await? {
            return Ok(rolled);
        }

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
            self.raw_source()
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
    let mut community: Community = snapshot(&state, key).await?;
    community.match_personal_groups(&personal);

    Ok(Json(Comparison {
        personal,
        community,
    }))
}
