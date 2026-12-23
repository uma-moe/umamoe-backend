mod deck;

use super::require_owner;
use crate::{
    errors::AppError,
    models::{companion::TrainingRunRow, region::Region},
    name_search, AppState,
};
use axum::{
    extract::{Path, Query, State},
    Json,
};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use uuid::Uuid;

#[derive(Deserialize)]
pub(super) struct LogFilter {
    region: Option<Region>,
    scenario: Option<i32>,
    card: Option<i32>,
    support: Option<i32>,
    trainer: Option<String>,
    #[serde(default)]
    best: bool,
    #[serde(default)]
    offset: u32,
}

#[derive(sqlx::FromRow, Serialize)]
pub(super) struct LogSummary {
    reference: String,
    name: Option<String>,
    card_id: Option<i32>,
    scenario_id: i32,
    region: String,
    rank_score: Option<i64>,
    turn_count: i32,
    final_stats: serde_json::Value,
    deck: serde_json::Value,
    #[sqlx(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    talent_level: Option<i32>,
    #[sqlx(skip)]
    #[serde(skip_serializing_if = "Option::is_none")]
    final_skill_ids: Option<Vec<i32>>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    historical_log_score: Option<i16>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    historical_log_score_runs: Option<i32>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    current_log_score: Option<i16>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    log_score_locked_at: Option<chrono::DateTime<chrono::Utc>>,
    completed_at: Option<chrono::DateTime<chrono::Utc>>,
}

pub(super) const DISCOVERABLE_RUN: &str = r#"
    r.visibility = 'public' AND r.share_id IS NOT NULL
    AND COALESCE(s.allow_anon_aggregates, TRUE)
    AND NOT COALESCE(p.profile_hidden, FALSE)
    AND NOT COALESCE('leaderboards' = ANY(p.hidden_sections), FALSE)
    AND NOT COALESCE('companion_summary' = ANY(p.hidden_sections), FALSE)
"#;

pub(super) const IDENTIFIED_TRAINER: &str = r#"
    NOT r.redact_trainer
    AND EXISTS (SELECT 1 FROM linked_accounts l WHERE l.account_id=r.account_id
                AND l.verification_status='verified')
"#;

pub(super) const FULL_REPLAY: &str = r#"
    r.share_scope = 'full_replay' AND r.has_turn_log AND r.turn_count > 0 AND r.run_mode = 'manual'
"#;

// Keep the browser and the best-per-trainer board on the same deck formats and filters.
pub(super) const INDEXED_LOG_FILTERS: &str = r#"
    ($2::text IS NULL OR r.region = $2)
    AND ($3::int IS NULL OR r.scenario_id = $3)
    AND ($4::int IS NULL OR r.card_id = $4)
    AND ($5::text IS NULL OR t.name ~* $5)
    AND ($8::int IS NULL OR r.deck_card_ids @> ARRAY[$8::int])
"#;

pub(super) const LOG_FILTERS: &str = r#"
    ($2::text IS NULL OR r.region = $2)
    AND ($3::int IS NULL OR r.scenario_id = $3)
    AND ($4::int IS NULL OR r.card_id = $4)
    AND ($5::text IS NULL OR t.name ~* $5)
    AND ($8::int IS NULL OR r.deck @> jsonb_build_array($8::int)
        OR r.deck @> jsonb_build_array(jsonb_build_object('card_id', $8::int))
        OR r.deck @> jsonb_build_array(jsonb_build_object('support_card_id', $8::int))
        OR r.deck @> jsonb_build_array(jsonb_build_object('id', $8::int)))
"#;

// The veteran and its captured deck share the same visibility gate. The roster can change later.
pub(super) const BUILD_JOIN: &str = r#"
    LEFT JOIN LATERAL (
        SELECT v.skill_array, v.talent_level, v.support_card_list,
               CASE WHEN capture.info->'card_id' = to_jsonb(r.card_id)
                     AND capture.info->'scenario_id' = to_jsonb(r.scenario_id)
                    THEN capture.info->'support_card_array' END AS captured_supports
        FROM (SELECT r.summary_metrics #> '{career_static,chara_info}' AS info) capture
        LEFT JOIN veteran_characters v
            ON r.status = 'completed' AND r.trained_chara_id > 0
           AND v.account_id = r.account_id AND v.trained_chara_id = r.trained_chara_id
           AND r.card_id > 0 AND r.scenario_id > 0
           AND v.card_id = r.card_id AND v.scenario_id = r.scenario_id
           AND (r.rank_score IS NULL OR v.rank_score IS NULL OR r.rank_score = v.rank_score)
    ) build
"#;

// Only an authenticated owner lookup sets $1.
pub(super) const VETERAN_VISIBLE: &str = r#"
    ($1::text IS NOT NULL OR NOT COALESCE('veterans' = ANY(p.hidden_sections), FALSE))
"#;

#[derive(sqlx::FromRow)]
pub(super) struct WithBuild<T> {
    #[sqlx(flatten)]
    pub(super) run: T,
    #[sqlx(flatten)]
    pub(super) supports: deck::DeckSources,
    #[sqlx(default)]
    pub(super) skill_array: Option<serde_json::Value>,
    talent_level: Option<i32>,
}

impl<T> WithBuild<T> {
    pub(super) fn talent_level(&self) -> Option<i32> {
        self.talent_level.filter(|level| (1..=5).contains(level))
    }
}

impl WithBuild<TrainingRunRow> {
    pub(super) fn into_run(mut self) -> TrainingRunRow {
        let level = self.talent_level();
        if let Some(metrics) = self.run.summary_metrics.as_object_mut() {
            metrics.remove("deck_limit_breaks");
            if let Some(levels) = self.supports.known_levels(&self.run.deck) {
                metrics.insert("deck_limit_breaks".into(), levels);
            }

            metrics.remove("talent_level");
            if let Some(level) = level {
                metrics.insert("talent_level".into(), level.into());
            }
        }

        self.run
    }
}

const MAX_FINAL_SKILLS: usize = 128;

pub(super) fn final_skill_ids(skills: Option<serde_json::Value>) -> Option<Vec<i32>> {
    let serde_json::Value::Array(skills) = skills? else {
        return None;
    };
    if skills.is_empty() || skills.len() > MAX_FINAL_SKILLS {
        return None;
    }

    // Reject partial builds rather than reporting a misleading SP total.
    let mut ids = Vec::with_capacity(skills.len());
    for skill in skills {
        let id = i32::try_from(skill.get("skill_id")?.as_i64()?).ok()?;
        if id <= 0 || ids.contains(&id) {
            return None;
        }
        ids.push(id);
    }

    Some(ids)
}

pub(super) enum Detail<'a> {
    Shared(&'a str),
    Owned { account_id: &'a str, run_id: Uuid },
}

pub(super) async fn detail(db: &PgPool, lookup: Detail<'_>) -> Result<TrainingRunRow, AppError> {
    let (owner, run_id, share_id, missing) = match lookup {
        Detail::Shared(id) => (None, None, Some(id), "Shared run not found"),
        Detail::Owned { account_id, run_id } => (
            Some(account_id),
            Some(run_id),
            None,
            "Training run not found",
        ),
    };

    let sql = format!(
        r#"
        SELECT r.*, build.*
        FROM training_runs r
        LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
        LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
        {BUILD_JOIN}
           ON {VETERAN_VISIBLE}
          AND ($1::text IS NOT NULL OR ({DISCOVERABLE_RUN} AND {IDENTIFIED_TRAINER} AND {FULL_REPLAY}))
        WHERE (r.account_id = $1 AND r.run_id = $2)
           OR (r.share_id = $3 AND r.visibility IN ('unlisted', 'public'))
        "#
    );

    let mut row = sqlx::query_as::<_, WithBuild<TrainingRunRow>>(&sql)
        .bind(owner)
        .bind(run_id)
        .bind(share_id)
        .fetch_optional(db)
        .await?
        .ok_or_else(|| AppError::NotFound(missing.into()))?;

    if let Some(metrics) = row.run.summary_metrics.as_object_mut() {
        metrics.remove("final_skill_ids");
        if let Some(ids) = final_skill_ids(row.skill_array.take()) {
            metrics.insert("final_skill_ids".into(), serde_json::json!(ids));
        }
    }

    Ok(row.into_run())
}

pub(super) async fn public_logs(
    _: super::RecordsViewer,
    State(state): State<AppState>,
    Query(query): Query<LogFilter>,
) -> Result<Json<Vec<LogSummary>>, AppError> {
    list(&state.db, query, None).await
}

pub(super) async fn personal_logs(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<LogFilter>,
    super::RecordsViewer(user): super::RecordsViewer,
) -> Result<Json<Vec<LogSummary>>, AppError> {
    require_owner(&state, &user, &account_id).await?;
    list(&state.db, query, Some(&account_id)).await
}

async fn list(
    db: &PgPool,
    query: LogFilter,
    owner: Option<&str>,
) -> Result<Json<Vec<LogSummary>>, AppError> {
    let trainer_regex = query
        .trainer
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(name_search::name_contains_regex);
    // Resolve veteran builds only for the selected page of eligible logs.
    let order = "CASE WHEN $6 THEN r.rank_score END DESC NULLS LAST, r.completed_at DESC NULLS LAST, r.run_id";
    let build_sql = |filters: &str, score_cols: &str| {
        format!(
            r#"
            WITH page AS (
                SELECT r.*, t.name, {VETERAN_VISIBLE} AS show_build
                FROM training_runs r
                LEFT JOIN trainer t ON t.account_id = r.account_id
                LEFT JOIN user_privacy_settings p ON p.account_id = r.account_id
                LEFT JOIN companion_sync_prefs s ON s.account_id = r.account_id
                WHERE r.status = 'completed'
                  AND (($1 IS NOT NULL AND r.account_id = $1 AND r.has_turn_log
                        AND r.turn_count > 0 AND r.run_mode = 'manual')
                       OR ($1 IS NULL AND {DISCOVERABLE_RUN} AND {IDENTIFIED_TRAINER} AND {FULL_REPLAY}))
                  AND {filters}
                ORDER BY {order}
                LIMIT 26 OFFSET $7
            )
            SELECT CASE WHEN $1::text IS NULL THEN r.share_id ELSE r.run_id::text END AS reference,
                   r.name, r.card_id, r.scenario_id, r.region, r.rank_score, r.turn_count, r.completed_at,
                   r.final_stats, r.deck, {score_cols}build.*
            FROM page r
            {BUILD_JOIN} ON r.show_build
            ORDER BY {order}
        "#
        )
    };

    let indexed_sql = build_sql(
        INDEXED_LOG_FILTERS,
        "r.historical_log_score, r.historical_log_score_runs, r.current_log_score, r.log_score_locked_at, ",
    );
    let rows = match sqlx::query_as::<_, WithBuild<LogSummary>>(&indexed_sql)
        .bind(owner)
        .bind(query.region)
        .bind(query.scenario)
        .bind(query.card)
        .bind(trainer_regex.as_deref())
        .bind(query.best)
        .bind(i64::from(query.offset))
        .bind(query.support)
        .fetch_all(db)
        .await
    {
        Ok(rows) => rows,
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            let legacy_sql = build_sql(LOG_FILTERS, "");
            sqlx::query_as::<_, WithBuild<LogSummary>>(&legacy_sql)
                .bind(owner)
                .bind(query.region)
                .bind(query.scenario)
                .bind(query.card)
                .bind(trainer_regex.as_deref())
                .bind(query.best)
                .bind(i64::from(query.offset))
                .bind(query.support)
                .fetch_all(db)
                .await?
        }
        Err(err) => return Err(err.into()),
    };
    let logs = rows
        .into_iter()
        .map(|mut row| {
            row.run.deck = row.supports.public_deck(&row.run.deck);
            row.run.talent_level = row.talent_level();
            row.run.final_skill_ids = final_skill_ids(row.skill_array);
            row.run
        })
        .collect();
    Ok(Json(logs))
}

#[cfg(test)]
mod tests {
    use super::final_skill_ids;
    use serde_json::json;

    #[test]
    fn only_numeric_skill_ids_leave_the_veteran_record() {
        let raw = json!([
            {"skill_id": 1000013, "level": 4, "name":"private"},
            {"skill_id": 202051, "cost": 120}
        ]);

        assert_eq!(final_skill_ids(Some(raw)), Some(vec![1000013, 202051]));
    }

    #[test]
    fn malformed_or_duplicated_skills_do_not_produce_partial_sp() {
        let invalid = [
            json!(null),
            json!([]),
            json!({"skill_id": 10}),
            json!([10]),
            json!([{"skill_id": 10}, {"other": 1}]),
            json!([{"skill_id": 10}, {"skill_id": 10}]),
            json!([{"skill_id": 0}]),
            json!([{"skill_id": -2}]),
            json!([{"skill_id": 3.5}]),
            json!([{"skill_id": "10"}]),
            json!([{"skill_id": 2147483648_i64}]),
            (1..=129).map(|id| json!({"skill_id":id})).collect(),
        ];

        assert_eq!(final_skill_ids(None), None);
        for skills in invalid {
            assert_eq!(final_skill_ids(Some(skills)), None);
        }
    }
}
