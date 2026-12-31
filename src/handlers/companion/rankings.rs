use axum::{
    extract::{Query, State},
    Json,
};
use serde::{de::IntoDeserializer, Deserialize, Deserializer, Serialize};
use std::time::Duration;

use super::{career_reads, training_logs};
use crate::{cache, errors::AppError, models::region::Region, name_search, AppState};

const PAGE_SIZE: i64 = 50;
const RANKINGS_L1_TTL: Duration = Duration::from_secs(30);
const RANKINGS_L2_TTL_SECS: u64 = 45;
// A board for one trainee or support card is built from all of its runs.
const FILTERED_TTL: Duration = Duration::from_secs(300);

#[derive(Deserialize, Default)]
pub(super) struct RankingsQuery {
    pub(super) board: Board,
    #[serde(default = "default_region", deserialize_with = "ranking_region")]
    pub(super) region: Option<Region>,
    pub(super) scenario: Option<i32>,
    pub(super) card: Option<i32>,
    pub(super) trainer: Option<String>,
    pub(super) support: Option<i32>,
    #[serde(default)]
    pub(super) newest: bool,
    #[serde(default)]
    pub(super) independent: bool,
    #[serde(default)]
    pub(super) offset: u32,
}

#[derive(Clone, Copy, Default, Deserialize)]
#[serde(rename_all = "lowercase")]
pub(super) enum Board {
    #[default]
    Runs,
    Awards,
    Titles,
    Trophies,
    Completionists,
}

impl Board {
    fn as_str(self) -> &'static str {
        match self {
            Self::Runs => "runs",
            Self::Awards => "awards",
            Self::Titles => "titles",
            Self::Trophies => "trophies",
            Self::Completionists => "completionists",
        }
    }
}

fn default_region() -> Option<Region> {
    Some(Region::Global)
}

fn ranking_region<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<Region>, D::Error> {
    let value = String::deserialize(deserializer)?;
    if value.trim().eq_ignore_ascii_case("all") {
        return Ok(None);
    }

    Region::deserialize(value.into_deserializer()).map(Some)
}

#[derive(Serialize, Deserialize, sqlx::FromRow)]
pub(super) struct Standing {
    position: i64,
    total: i64,
    account_id: Option<String>,
    name: Option<String>,
    score: i64,
    titles: Option<i64>,
    trophies: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    completionist_trainee_ids: Option<Vec<i32>>,
    card_id: Option<i32>,
    scenario_id: Option<i32>,
    share_id: Option<String>,
    full_log: bool,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    region: Option<String>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_count: Option<i32>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    completed_at: Option<chrono::DateTime<chrono::Utc>>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    final_stats: Option<serde_json::Value>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    deck: Option<serde_json::Value>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    final_skill_ids: Option<Vec<i32>>,
    #[sqlx(default)]
    #[serde(skip_serializing_if = "Option::is_none")]
    talent_level: Option<i32>,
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
}

fn is_missing_relation_or_column(error: &sqlx::Error) -> bool {
    matches!(
        error,
        sqlx::Error::Database(db_err)
            if matches!(db_err.code().as_deref(), Some("42P01") | Some("42703"))
    )
}

async fn get_cached_page(state: &AppState, cache_key: &str) -> Option<Vec<Standing>> {
    if let Some(hit) = cache::get::<Vec<Standing>>(cache_key) {
        return Some(hit);
    }
    if let Some(redis) = &state.redis_store {
        let rkey = redis.key("rankings", cache_key);
        if let Ok(Some(raw)) = redis.get_string(&rkey).await {
            if let Ok(parsed) = serde_json::from_str::<Vec<Standing>>(&raw) {
                let _ = cache::set(cache_key, &parsed, RANKINGS_L1_TTL);
                return Some(parsed);
            }
        }
    }
    None
}

async fn put_cached_page(
    state: &AppState,
    cache_key: &str,
    rows: &[Standing],
    l1_ttl: Duration,
    l2_ttl_secs: u64,
) {
    let _ = cache::set(cache_key, &rows, l1_ttl);
    if let Some(redis) = &state.redis_store {
        if let Ok(serialized) = serde_json::to_string(rows) {
            let rkey = redis.key("rankings", cache_key);
            let _ = redis.set_string_ex(&rkey, &serialized, l2_ttl_secs).await;
        }
    }
}

async fn precomputed_runs(
    state: &AppState,
    query: &RankingsQuery,
    mode: &str,
    trainer_regex: Option<&str>,
) -> Result<Option<Vec<Standing>>, AppError> {
    if query.card.is_some() || query.support.is_some() {
        return Ok(None);
    }

    let scope_region = match query.region {
        Some(Region::Global) => "global",
        Some(Region::Jp) => "jp",
        None => "all",
    };
    let scope_scenario = query.scenario.unwrap_or(0);
    let cache_key = (query.offset == 0 && trainer_regex.is_none()).then(|| {
        format!(
            "runs:{scope_region}:{mode}:{scope_scenario}:{}",
            u8::from(query.newest)
        )
    });
    if let Some(key) = cache_key.as_deref() {
        if let Some(cached) = get_cached_page(state, key).await {
            return Ok(Some(cached));
        }
    }

    let order = if query.newest {
        "CASE WHEN claimed THEN completed_at END DESC NULLS LAST, score DESC, account_id"
    } else {
        "score DESC, account_id"
    };
    // A name search ranks the trainers it found.
    let (place, name_filter) = if trainer_regex.is_some() {
        (
            "RANK() OVER (ORDER BY score DESC) AS position, COUNT(*) OVER () AS total",
            "AND claimed AND trainer_name ~* $5",
        )
    } else {
        ("position, total", "AND $5::text IS NULL")
    };
    let sql = format!(
        r#"
        SELECT {place}, score, card_id, scenario_id,
               NULL::bigint AS titles, NULL::bigint AS trophies, NULL::int[] AS completionist_trainee_ids,
               CASE WHEN claimed THEN account_id END AS account_id,
               CASE WHEN claimed THEN trainer_name END AS name,
               CASE WHEN claimed THEN run_id::text END AS share_id,
               (claimed AND full_log) AS full_log,
               CASE WHEN claimed THEN region END AS region,
               CASE WHEN claimed THEN turn_count END AS turn_count,
               CASE WHEN claimed THEN completed_at END AS completed_at,
               CASE WHEN claimed THEN final_stats END AS final_stats,
               CASE WHEN claimed THEN deck END AS deck,
               CASE WHEN claimed THEN final_skill_ids END AS final_skill_ids,
               CASE WHEN claimed THEN talent_level::int END AS talent_level,
               historical_log_score,
               historical_log_score_runs,
               current_log_score,
               log_score_locked_at
        FROM companion_public_best_runs
        WHERE scope_region = $1
          AND run_mode = $2
          AND scope_scenario_id = $3
          {name_filter}
        ORDER BY {order}
        LIMIT {PAGE_SIZE} OFFSET $4
        "#
    );

    match sqlx::query_as::<_, Standing>(&sql)
        .bind(scope_region)
        .bind(mode)
        .bind(scope_scenario)
        .bind(i64::from(query.offset))
        .bind(trainer_regex)
        .fetch_all(&state.db)
        .await
    {
        Ok(rows) if !rows.is_empty() => {
            if let Some(key) = cache_key.as_deref() {
                put_cached_page(state, key, &rows, RANKINGS_L1_TTL, RANKINGS_L2_TTL_SECS).await;
            }
            Ok(Some(rows))
        }
        // Nobody on this page. Only a board that was never built is read from the runs.
        Ok(rows) => {
            let is_built: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM companion_public_best_runs WHERE run_mode = $1)",
            )
            .bind(mode)
            .fetch_one(&state.db)
            .await?;
            Ok(is_built.then_some(rows))
        }
        Err(err) if is_missing_relation_or_column(&err) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

#[derive(sqlx::FromRow)]
struct CareerStandingWithStats {
    #[sqlx(flatten)]
    standing: Standing,
    has_career_row: bool,
    #[sqlx(flatten)]
    stats: career_reads::CareerStandingStatsRow,
}

#[cfg(test)]
pub(super) async fn best_runs_with_tables(
    db: &sqlx::PgPool,
    query: &RankingsQuery,
    use_new_tables: bool,
) -> Result<Vec<Standing>, AppError> {
    let mode = if query.independent {
        "independent"
    } else {
        "manual"
    };
    let trainer_regex = query
        .trainer
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(name_search::name_contains_regex);
    let accounts = match trainer_regex.as_deref() {
        Some(regex) => training_logs::trainers_named(db, regex).await?,
        None => None,
    };
    best_runs_query(
        db,
        query,
        mode,
        trainer_regex.as_deref(),
        accounts,
        use_new_tables,
    )
    .await
}

async fn best_runs_query(
    db: &sqlx::PgPool,
    query: &RankingsQuery,
    mode: &str,
    trainer_regex: Option<&str>,
    accounts: Option<Vec<String>>,
    use_new_tables: bool,
) -> Result<Vec<Standing>, AppError> {
    if use_new_tables {
        let sql = format!(
            include_str!("rankings/runs_careers.sql"),
            identified_trainer = training_logs::IDENTIFIED_TRAINER,
            discoverable_run = training_logs::DISCOVERABLE_RUN,
            filters = training_logs::LOG_FILTERS,
            full_replay = training_logs::FULL_REPLAY,
            build_join = career_reads::CAREER_BUILD_JOIN,
            veteran_visible = training_logs::VETERAN_VISIBLE,
            page_size = PAGE_SIZE,
        );

        let rows = sqlx::query_as::<_, training_logs::WithBuild<CareerStandingWithStats>>(&sql)
            .persistent(false)
            .bind(None::<&str>)
            .bind(query.region)
            .bind(query.scenario)
            .bind(query.card)
            .bind(trainer_regex)
            .bind(query.newest)
            .bind(i64::from(query.offset))
            .bind(query.support)
            .bind(mode)
            .bind(accounts)
            .fetch_all(db)
            .await?;

        return Ok(rows
            .into_iter()
            .map(|row| {
                let talent_level = row.talent_level();
                let final_skill_ids = training_logs::final_skill_ids(row.skill_array);
                let mut standing = row.run.standing;
                if row.run.has_career_row {
                    let s = &row.run.stats;
                    standing.final_stats = Some(career_reads::rebuild_final_stats(
                        s.speed,
                        s.stamina,
                        s.power,
                        s.guts,
                        s.wit,
                        s.extra.as_ref(),
                    ));
                    let raw_deck = career_reads::rebuild_deck(
                        s.deck_card_ids.as_deref().unwrap_or(&[]),
                        s.extra.as_ref(),
                    );
                    standing.deck = Some(row.supports.public_deck(&raw_deck));
                } else {
                    standing.final_stats = None;
                    standing.deck = None;
                }
                standing.talent_level = talent_level;
                standing.final_skill_ids = final_skill_ids;
                standing
            })
            .collect());
    }

    let sql = format!(
        include_str!("rankings/runs.sql"),
        identified_trainer = training_logs::IDENTIFIED_TRAINER,
        discoverable_run = training_logs::DISCOVERABLE_RUN,
        filters = training_logs::LOG_FILTERS,
        score_cols = "r.historical_log_score, r.historical_log_score_runs, r.current_log_score, r.log_score_locked_at, ",
        full_replay = training_logs::FULL_REPLAY,
        build_join = training_logs::BUILD_JOIN,
        veteran_visible = training_logs::VETERAN_VISIBLE,
        page_size = PAGE_SIZE,
    );

    let rows = match sqlx::query_as::<_, training_logs::WithBuild<Standing>>(&sql)
        .persistent(false)
        .bind(None::<&str>)
        .bind(query.region)
        .bind(query.scenario)
        .bind(query.card)
        .bind(trainer_regex)
        .bind(query.newest)
        .bind(i64::from(query.offset))
        .bind(query.support)
        .bind(mode)
        .bind(&accounts)
        .fetch_all(db)
        .await
    {
        Ok(rows) => rows,
        Err(err) if is_missing_relation_or_column(&err) => {
            let legacy_sql = format!(
                include_str!("rankings/runs.sql"),
                identified_trainer = training_logs::IDENTIFIED_TRAINER,
                discoverable_run = training_logs::DISCOVERABLE_RUN,
                filters = training_logs::LOG_FILTERS,
                score_cols = "",
                full_replay = training_logs::FULL_REPLAY,
                build_join = training_logs::BUILD_JOIN,
                veteran_visible = training_logs::VETERAN_VISIBLE,
                page_size = PAGE_SIZE,
            );
            sqlx::query_as::<_, training_logs::WithBuild<Standing>>(&legacy_sql)
                .persistent(false)
                .bind(None::<&str>)
                .bind(query.region)
                .bind(query.scenario)
                .bind(query.card)
                .bind(trainer_regex)
                .bind(query.newest)
                .bind(i64::from(query.offset))
                .bind(query.support)
                .bind(mode)
                .bind(accounts)
                .fetch_all(db)
                .await?
        }
        Err(err) => return Err(err.into()),
    };

    Ok(rows
        .into_iter()
        .map(|mut row| {
            row.run.deck = row
                .run
                .deck
                .as_ref()
                .map(|deck| row.supports.public_deck(deck));
            row.run.talent_level = row.talent_level();
            row.run.final_skill_ids = training_logs::final_skill_ids(row.skill_array);
            row.run
        })
        .collect())
}

async fn best_runs(state: &AppState, query: RankingsQuery) -> Result<Vec<Standing>, AppError> {
    let mode = if query.independent {
        "independent"
    } else {
        "manual"
    };
    let trainer_regex = query
        .trainer
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(name_search::name_contains_regex);
    let accounts = match trainer_regex.as_deref() {
        Some(regex) => training_logs::trainers_named(&state.db, regex).await?,
        None => None,
    };
    if accounts.is_none() {
        let rows = precomputed_runs(state, &query, mode, trainer_regex.as_deref()).await?;
        if let Some(rows) = rows {
            return Ok(rows);
        }
    }

    let cache_key = (query.offset == 0 && trainer_regex.is_none()).then(|| {
        format!(
            "filtered:{}:{mode}:{:?}:{:?}:{:?}:{}",
            query.region.map_or("all", |region| match region {
                Region::Global => "global",
                Region::Jp => "jp",
            }),
            query.scenario,
            query.card,
            query.support,
            u8::from(query.newest),
        )
    });
    if let Some(key) = cache_key.as_deref() {
        if let Some(cached) = get_cached_page(state, key).await {
            return Ok(cached);
        }
    }

    let rows = best_runs_query(
        &state.db,
        &query,
        mode,
        trainer_regex.as_deref(),
        accounts,
        career_reads::read_new_career_tables(),
    )
    .await?;
    if let Some(key) = cache_key.as_deref() {
        put_cached_page(state, key, &rows, FILTERED_TTL, FILTERED_TTL.as_secs()).await;
    }
    Ok(rows)
}

const AWARDS: &str = r#"
    SELECT account_id, COUNT(*) FILTER (WHERE $1::text IS NULL OR kind = $1) AS score,
           COUNT(*) FILTER (WHERE kind = 'title') AS titles,
           COUNT(*) FILTER (WHERE kind = 'trophy') AS trophies,
           NULL::int[] AS completionist_trainee_ids,
           NULL::int AS card_id, NULL::int AS scenario_id, NULL::text AS share_id,
           FALSE AS redact_trainer, FALSE AS full_log
    FROM trainer_achievements
    WHERE kind IN ('title', 'trophy') AND item_id > 0
    GROUP BY account_id
"#;

const COMPLETIONISTS: &str = include_str!("rankings/completionists.sql");

// Read the other award counts only for the page that survived privacy checks and pagination.
const COMPLETIONIST_PAGE: &str = r#"
    (
        SELECT ranked.*, totals.*
        FROM ranked
        CROSS JOIN LATERAL (
            SELECT COUNT(*) FILTER (WHERE kind = 'title') AS titles,
                   COUNT(*) FILTER (WHERE kind = 'trophy') AS trophies
            FROM trainer_achievements
            WHERE account_id = ranked.account_id AND kind IN ('title', 'trophy') AND item_id > 0
        ) totals
    )
"#;

async fn precomputed_awards(
    state: &AppState,
    board: Board,
    offset: u32,
) -> Result<Option<Vec<Standing>>, AppError> {
    let board_key = board.as_str();
    let cache_key = (offset == 0).then(|| format!("awards:{board_key}"));
    if let Some(key) = cache_key.as_deref() {
        if let Some(cached) = get_cached_page(state, key).await {
            return Ok(Some(cached));
        }
    }

    let sql = format!(
        r#"
        SELECT position, total, score, titles, trophies,
               NULL::int AS card_id, NULL::int AS scenario_id,
               CASE WHEN claimed THEN account_id END AS account_id,
               CASE WHEN claimed THEN trainer_name END AS name,
               NULL::text AS share_id,
               CASE WHEN claimed THEN completionist_trainee_ids END AS completionist_trainee_ids,
               FALSE AS full_log
        FROM companion_award_rankings
        WHERE board = $1
        ORDER BY score DESC, account_id
        LIMIT {PAGE_SIZE} OFFSET $2
        "#
    );

    match sqlx::query_as::<_, Standing>(&sql)
        .bind(board_key)
        .bind(i64::from(offset))
        .fetch_all(&state.db)
        .await
    {
        Ok(rows) if !rows.is_empty() => {
            if let Some(key) = cache_key.as_deref() {
                put_cached_page(state, key, &rows, RANKINGS_L1_TTL, RANKINGS_L2_TTL_SECS).await;
            }
            Ok(Some(rows))
        }
        Ok(_) => Ok(None),
        Err(err) if is_missing_relation_or_column(&err) => Ok(None),
        Err(err) => Err(err.into()),
    }
}

pub(super) async fn rankings(
    _: super::RecordsViewer,
    State(state): State<AppState>,
    Query(query): Query<RankingsQuery>,
) -> Result<Json<Vec<Standing>>, AppError> {
    if matches!(query.board, Board::Runs) {
        return Ok(Json(best_runs(&state, query).await?));
    }

    if let Some(rows) = precomputed_awards(&state, query.board, query.offset).await? {
        return Ok(Json(rows));
    }

    let (source, page, kind) = match query.board {
        Board::Runs => unreachable!(),
        Board::Completionists => (COMPLETIONISTS, COMPLETIONIST_PAGE, None),
        Board::Awards => (AWARDS, "ranked", None),
        Board::Titles => (AWARDS, "ranked", Some("title")),
        Board::Trophies => (AWARDS, "ranked", Some("trophy")),
    };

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
              AND NOT COALESCE('achievements' = ANY(p.hidden_sections), FALSE)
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
               CASE WHEN r.claimed THEN r.completionist_trainee_ids END AS completionist_trainee_ids,
               (r.claimed AND r.full_log) AS full_log
        FROM {page} r
        LEFT JOIN trainer t ON t.account_id = r.account_id AND r.claimed
        ORDER BY r.score DESC, r.account_id
    "#,
        offset = query.offset
    );
    let statement = sqlx::query_as(&sql);
    let statement = if matches!(query.board, Board::Completionists) {
        statement
    } else {
        statement.bind(kind)
    };
    Ok(Json(statement.fetch_all(&state.db).await?))
}
