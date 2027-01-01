mod access;
mod benchmarks;
pub(crate) mod career_backfill;
mod career_races;
mod career_reads;
mod career_storage;
mod cm_win_rates;
mod community_stats;
mod competition_logs;
mod installations;
mod loh;
mod luck;
mod population;
mod profile_records;
pub(crate) mod race_backfill;
mod race_rooms;
pub(crate) mod race_storage;
mod rankings;
#[cfg(test)]
mod records_tests;
mod replay_overview;
mod replay_setup;
mod replay_shares;
mod rewards;
mod run_privacy;
mod scout_activity;
mod stale_runs;
mod trainer_proofs;
mod training_history;
mod training_logs;
mod verified_runs;
pub(crate) mod work_dir;

pub(crate) use access::has_records_access;
pub(super) use access::RecordsViewer;
use async_trait::async_trait;
use axum::{
    extract::{ConnectInfo, FromRequestParts, Path, Query, State},
    http::{header::USER_AGENT, request::Parts, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, get, patch, post},
    Json, Router,
};
pub(crate) use career_backfill::{
    run_compaction as backfill_career_compaction, run_copy as backfill_careers,
};
pub(crate) use career_races::run_checker as process_career_races;
use chrono::Utc;
pub(crate) use cm_win_rates::process_cm_uploads;
use futures::stream::{self, StreamExt};
pub(super) use loh::account_results as loh_account_results;
pub(crate) use race_backfill::run as backfill_races;
pub(crate) use replay_overview::run as process_replay_overviews;
use serde_json::{json, value::RawValue};
use sha2::{Digest, Sha256};
pub(crate) use stale_runs::run as abandon_stale_runs;
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::sync::OnceLock;
pub(crate) use trainer_proofs::note_removed as note_removed_trainer;
use uuid::Uuid;
pub(crate) use verified_runs::{load_policy as load_run_policy, run as check_runs};

use crate::models::region::RegionParam;
use crate::{
    errors::AppError,
    middleware::{
        auth::{AuthRejection, AuthenticatedUser, SessionUser},
        companion_session::{
            companion_token_prefix, extract_companion_token, forget_cached_companion_session,
            forget_cached_user_companion_sessions, generate_companion_token, hash_companion_token,
            is_valid_companion_token_format, record_companion_session_used,
            resolve_companion_session_cached, DEFAULT_SCOPES,
            MAX_ACTIVE_COMPANION_SESSIONS_PER_USER, SCOPE_PREFS,
        },
        turnstile::extract_client_ip,
    },
    models::companion::{
        AchievementEntry, AnalyticsRollupEntry, AnalyticsRollupRow, AnalyticsSummaryResponse,
        AutomationAttestationStatus, CmCharaStatEntry, CmResultEntry, CompanionDeleteSummary,
        CompanionExportBundle, CompanionR2Manifest, CompanionSessionSummary, CompanionSyncPrefs,
        CreateCompanionSessionRequest, CreateCompanionSessionResponse, EconomyBalancesRow,
        EconomyDailyRow, EconomyQuery, EconomyResponse, EventListQuery, EventRankingEntry,
        EventRankingQuery, GachaListQuery, GachaListResponse, GachaPullEntry, GachaSummary,
        IncludeLogQuery, IncludePayloadQuery, ListCompanionSessionsQuery, LohAccountResponse,
        LohBorderPoint, LohCharaStatEntry, LohRankingEntry, PublicRunShareResponse,
        RaceReplayDetailResponse, RaceReplayRow, RecordAutomationAttestationRequest, RegionQuery,
        ReplayListQuery, RunListQuery, RunShareResponse, SupportRosterEntry, TrainerEventRecord,
        TrainerTraineeEntry, TrainingRunDetailResponse, TrainingRunRow, TtClassCutoffSummary,
        TtCutoffRow, TtCutoffsQuery, TtCutoffsResponse, TtVolumeQuery, TtVolumeResponse,
        TtVolumeTermSummary, TurnLogPayload, UpdateCompanionSyncPrefsRequest,
        UpdateRunShareRequest,
    },
    models::profile::ProfileVisibility,
    r2::{R2Client, R2Error},
    AppState,
};

pub fn public_router() -> Router<AppState> {
    Router::new()
        .route("/log-scores", get(community_stats::log_scores))
        .route("/cm-scores", get(community_stats::cm_scores))
        .route("/training-benchmarks", get(benchmarks::benchmarks))
        .route("/population", get(population::get_population))
        .route("/training-logs", get(training_logs::public_logs))
        .merge(profile_records::router())
        .route("/competition-logs", get(competition_logs::reports))
        .route("/competition-logs/events", get(competition_logs::events))
        .route("/rankings", get(rankings::rankings))
        .route("/shares/runs/:share_id", get(get_public_run_share))
        .route("/shares/replays/:share_id", get(replay_shares::get))
        .route(
            "/shares/career-races/:set_id/:replay_id",
            get(career_races::get_shared_race),
        )
        .route("/cm/:account_id", get(get_cm_results))
        .route("/cm/:account_id/win-rates", get(cm_win_rates::list))
        .route(
            "/cm/:account_id/win-rates/:cm_id/:round_no/:race_num/replay",
            get(cm_win_rates::replay),
        )
        .route("/cm/:account_id/chara-stats", get(get_cm_chara_stats))
        .route("/achievements/:account_id", get(get_achievements))
        .route("/loh/:account_id", get(get_loh_results))
        .route("/loh/borders/:heroes_id", get(get_loh_borders))
        .route("/loh/rankings/:heroes_id", get(get_loh_rankings))
        .route("/tt/cutoffs", get(get_tt_cutoffs))
        .route("/tt/volume", get(get_tt_volume))
        .route("/events/:account_id", get(get_events))
        .route(
            "/events/rankings/:event_type/:event_id",
            get(get_event_rankings),
        )
}

pub fn protected_router() -> Router<AppState> {
    Router::new()
        .route(
            "/sessions",
            get(list_companion_sessions)
                .post(create_companion_session)
                .delete(revoke_all_companion_sessions),
        )
        .route("/sessions/:session_id", delete(revoke_companion_session))
        .route("/installations", post(installations::register))
        .route(
            "/prefs/:account_id",
            get(get_sync_prefs).put(update_sync_prefs),
        )
        .route(
            "/cm/:account_id/win-rates/forecast",
            axum::routing::post(cm_win_rates::forecast)
                .layer(axum::extract::DefaultBodyLimit::max(256 * 1024)),
        )
        .route(
            "/cm/:account_id/win-rates/:cm_id/:round_no/:race_num/mood-draws",
            axum::routing::post(cm_win_rates::draw_moods),
        )
        .route(
            "/cm/:account_id/win-rates/replays/:replay_id",
            axum::routing::post(cm_win_rates::from_replay)
                .layer(axum::extract::DefaultBodyLimit::max(1024)),
        )
        .route("/roster/:account_id", get(get_support_roster))
        .route("/trainees/:account_id", get(get_trainees))
        .route("/gacha/:account_id", get(get_gacha_pulls))
        .route("/scout-activity", get(scout_activity::activity))
        .route("/luck/:account_id", get(luck::get_luck))
        .route("/analytics/:account_id", get(get_analytics))
        .route(
            "/training-logs/:account_id",
            get(training_logs::personal_logs),
        )
        .route(
            "/training-history/:account_id",
            get(training_history::history),
        )
        .route(
            "/training-derived/:account_id",
            get(training_history::derived),
        )
        .route("/economy/:account_id", get(get_economy))
        .route("/play-rewards/:account_id", get(rewards::history))
        .route("/runs/:account_id", get(list_runs))
        .route(
            "/runs/:account_id/:run_id",
            get(get_run_detail).delete(delete_run),
        )
        .route("/runs/:account_id/:run_id/share", patch(update_run_share))
        .route("/replays/:account_id", get(list_replays))
        .route(
            "/replays/:account_id/:replay_id",
            get(get_replay_detail).delete(delete_replay),
        )
        .route(
            "/replays/:account_id/:replay_id/share",
            patch(replay_shares::update),
        )
        .route("/career-races/:account_id", get(career_races::list_sets))
        .route(
            "/career-races/:account_id/:set_id",
            get(career_races::get_set).delete(career_races::delete_set),
        )
        .route(
            "/career-races/:account_id/:set_id/:replay_id",
            get(career_races::get_race),
        )
        .route(
            "/career-races/:account_id/:set_id/share",
            patch(career_races::update_share),
        )
        .route(
            "/automation/attestation/:account_id",
            get(get_automation_attestation).post(record_automation_attestation),
        )
        .merge(trainer_proofs::router())
        .route("/export/:account_id", get(export_companion_data))
        .route("/data/:account_id", delete(delete_companion_data))
}

// ── Public / Privacy-Checked Endpoints ───────────────────────────────────────

const RUN_SHARE_CACHE_POLICY: &str = "private, no-store";

async fn read_shared_run_log(
    r2: Option<&R2Client>,
    work_dir: Option<&work_dir::WorkDir>,
    run: &TrainingRunRow,
    is_owner: bool,
) -> Result<Option<TurnLogPayload>, AppError> {
    if !is_owner {
        if run.share_scope != "full_replay" || !run.has_turn_log || run.run_mode != "manual" {
            return Ok(None);
        }
        if !matches!(run.visibility.as_str(), "public" | "unlisted") {
            return Ok(None);
        }
        if run.status != "completed" {
            return Ok(None);
        }
    }

    if let Some(log) = fetch_run_turn_log_from_r2(r2, work_dir, run).await? {
        return Ok(Some(log));
    }

    if let Some(r2) = r2 {
        if let Some(share_id) = run.share_id.as_deref().filter(|_| !run.auto_shared) {
            let key = format!("runs/{share_id}.json.gz");
            if let Some(gz) = r2
                .get_object(&r2.config.shares_bucket, &key)
                .await
                .map_err(map_r2_err)?
            {
                let raw = work_dir::decompress_recording_bytes(&gz, work_dir::MAX_WORK_FILE_BYTES)
                    .ok_or_else(|| AppError::BadRequest("Unreadable run share".into()))?;
                let mut snapshot = serde_json::from_slice::<serde_json::Value>(&raw)
                    .map_err(|_| AppError::BadRequest("Unreadable run share".into()))?;
                return Ok(snapshot
                    .get_mut("turn_log")
                    .map(serde_json::Value::take)
                    .map(TurnLogPayload::Value));
            }
        }
    }

    Ok(None)
}

async fn get_public_run_share(
    RecordsViewer(viewer): RecordsViewer,
    State(state): State<AppState>,
    Path(id): Path<String>,
    Query(query): Query<IncludeLogQuery>,
) -> Result<Response, AppError> {
    let response = get_public_run_share_with_tables(
        &state,
        &id,
        viewer.user_id,
        query.include_log.unwrap_or(false),
        career_reads::read_new_career_tables(),
    )
    .await?;
    Ok((
        [(axum::http::header::CACHE_CONTROL, RUN_SHARE_CACHE_POLICY)],
        Json(response),
    )
        .into_response())
}

async fn get_public_run_share_with_tables(
    state: &AppState,
    id: &str,
    viewer_user_id: Uuid,
    include_log: bool,
    use_new_tables: bool,
) -> Result<PublicRunShareResponse, AppError> {
    let (mut run, is_owner, work_dir_prefix) =
        training_logs::shared_detail_with_tables(&state.db, id, viewer_user_id, use_new_tables)
            .await?;

    let storage_run = career_reads::storage_view_for_run(&run, work_dir_prefix.as_deref());
    if use_new_tables {
        if let Some(run_doc) =
            fetch_run_document(state.r2.as_deref(), state.work_dir.as_deref(), &storage_run).await?
        {
            career_reads::apply_run_document(&mut run, &run_doc);
        }
    }

    let has_turn_log = if is_owner {
        run.has_turn_log && run.turn_count > 0
    } else {
        run.share_scope == "full_replay"
            && run.has_turn_log
            && run.turn_count > 0
            && run.run_mode == "manual"
    };
    let mut turn_log = None;
    if include_log && has_turn_log {
        turn_log = read_shared_run_log(
            state.r2.as_deref(),
            state.work_dir.as_deref(),
            &storage_run,
            is_owner,
        )
        .await?;
    }

    if !is_owner && run.redact_trainer {
        for payload in [
            &mut run.summary_metrics,
            &mut run.final_stats,
            &mut run.deck,
            &mut run.parents,
            &mut run.sparks,
        ] {
            run_privacy::redact_trainer(payload);
        }

        if let Some(log) = &mut turn_log {
            log.redact_with(run_privacy::redact_trainer)
                .map_err(|e| AppError::DatabaseError(format!("Corrupt turn log JSON: {e}")))?;
        }
    }

    Ok(PublicRunShareResponse {
        share_id: run.run_id.to_string(),
        run_id: run.run_id,
        account_id: (is_owner || !run.redact_trainer).then_some(run.account_id),
        trained_chara_id: run.trained_chara_id,
        card_id: run.card_id,
        scenario_id: run.scenario_id,
        region: run.region,
        run_mode: run.run_mode,
        status: run.status,
        has_turn_log,
        turn_count: run.turn_count,
        visibility: run.visibility,
        share_scope: run.share_scope,
        redact_trainer: run.redact_trainer,
        rank_score: run.rank_score,
        luck_score: run.luck_score,
        historical_log_score: run.historical_log_score,
        historical_log_score_runs: run.historical_log_score_runs,
        current_log_score: run.current_log_score,
        log_score_locked_at: run.log_score_locked_at,
        final_stats: run.final_stats,
        deck: run.deck,
        parents: run.parents,
        sparks: run.sparks,
        summary_metrics: run.summary_metrics,
        completed_at: run.completed_at,
        verification: run.verification,
        verification_reason: run.verification_reason,
        cdn_url: String::new(),
        is_owner,
        turn_log,
    })
}

async fn get_cm_results(
    RecordsViewer(viewer): RecordsViewer,
    State(state): State<AppState>,
    Path(account_id): Path<String>,
) -> Result<Json<Vec<CmResultEntry>>, AppError> {
    enforce_section_visibility(&state, Some(&viewer), &account_id, "cm_results").await?;
    let is_owner = is_verified_owner(&state.db, Some(&viewer), &account_id).await?;

    let rows = cm_account_results(&state.db, &account_id, None, is_owner, true).await?;
    Ok(Json(rows))
}

pub(super) fn cm_replay_recaps_sql(
    use_new_race_tables: bool,
    use_new_career_tables: bool,
) -> String {
    let career_table = if use_new_career_tables {
        "careers"
    } else {
        "training_runs"
    };
    if use_new_race_tables {
        format!(
            r#"
        WITH account_region AS (
            SELECT CASE WHEN COUNT(*) = 1 THEN MIN(server.region)::varchar(16) END AS region
            FROM (VALUES ('global'), ('jp')) AS server(region)
            WHERE EXISTS (
                SELECT 1 FROM trainer_inventory_sync i
                WHERE i.account_id = $1 AND i.region = server.region
            ) OR EXISTS (
                SELECT 1 FROM trainer_loh_results l
                WHERE l.account_id = $1 AND l.region = server.region
            ) OR EXISTS (
                SELECT 1 FROM {career_table} t
                WHERE t.account_id = $1 AND t.region = server.region
            ) OR EXISTS (
                SELECT 1 FROM trainer_play_rewards p
                WHERE p.account_id = $1 AND p.region = server.region
            )
        )
        SELECT $1::varchar AS account_id,
               r.cm_id,
               (SELECT region FROM account_region) AS region,
               COALESCE(r.round_no, 0)::smallint AS round_no,
               ''::varchar AS league,
               NULL::varchar AS group_id,
               LEAST(COUNT(*) FILTER (WHERE r.won IS TRUE), 32767)::smallint AS wins,
               LEAST(COUNT(*) FILTER (WHERE r.won IS FALSE), 32767)::smallint AS losses,
               NULL::smallint AS final_rank,
               '[]'::jsonb AS team_json,
               MIN(r.recorded_at) AS recorded_at,
               MAX(r.updated_at) AS updated_at
        FROM races r
        WHERE r.account_id = $1
          AND r.race_kind IN ('cm', 'champions_meeting')
          AND r.cm_id IS NOT NULL AND r.cm_id > 0
          AND r.has_overview
          AND r.won IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM trainer_cm_results t
              WHERE t.account_id = r.account_id
                AND t.cm_id = r.cm_id
                AND (r.round_no IS NULL OR t.round_no = r.round_no)
          )
        GROUP BY r.cm_id, COALESCE(r.round_no, 0)
        HAVING COUNT(*) FILTER (WHERE r.won IS NOT NULL) > 0
        ORDER BY r.cm_id DESC, COALESCE(r.round_no, 0) DESC
        "#
        )
    } else {
        format!(
            r#"
        WITH account_region AS (
            SELECT CASE WHEN COUNT(*) = 1 THEN MIN(server.region)::varchar(16) END AS region
            FROM (VALUES ('global'), ('jp')) AS server(region)
            WHERE EXISTS (
                SELECT 1 FROM trainer_inventory_sync i
                WHERE i.account_id = $1 AND i.region = server.region
            ) OR EXISTS (
                SELECT 1 FROM trainer_loh_results l
                WHERE l.account_id = $1 AND l.region = server.region
            ) OR EXISTS (
                SELECT 1 FROM {career_table} t
                WHERE t.account_id = $1 AND t.region = server.region
            ) OR EXISTS (
                SELECT 1 FROM trainer_play_rewards p
                WHERE p.account_id = $1 AND p.region = server.region
            )
        )
        SELECT $1::varchar AS account_id,
               r.cm_id,
               (SELECT region FROM account_region) AS region,
               COALESCE(r.round_no, 0)::smallint AS round_no,
               ''::varchar AS league,
               NULL::varchar AS group_id,
               LEAST(COUNT(*) FILTER (WHERE r.owner_overview->>'won' = 'true'), 32767)::smallint AS wins,
               LEAST(COUNT(*) FILTER (WHERE r.owner_overview->>'won' = 'false'), 32767)::smallint AS losses,
               NULL::smallint AS final_rank,
               '[]'::jsonb AS team_json,
               MIN(r.recorded_at) AS recorded_at,
               MAX(r.updated_at) AS updated_at
        FROM race_replays r
        WHERE r.account_id = $1
          AND r.race_kind IN ('cm', 'champions_meeting')
          AND r.cm_id IS NOT NULL AND r.cm_id > 0
          AND r.owner_overview IS NOT NULL
          AND r.owner_overview ? 'won'
          AND NOT EXISTS (
              SELECT 1 FROM trainer_cm_results t
              WHERE t.account_id = r.account_id
                AND t.cm_id = r.cm_id
                AND (r.round_no IS NULL OR t.round_no = r.round_no)
          )
        GROUP BY r.cm_id, COALESCE(r.round_no, 0)
        HAVING COUNT(*) FILTER (WHERE r.owner_overview->>'won' IN ('true', 'false')) > 0
        ORDER BY r.cm_id DESC, COALESCE(r.round_no, 0) DESC
        "#
        )
    }
}

pub(super) async fn cm_replay_recaps_with_tables(
    db: &sqlx::PgPool,
    account_id: &str,
    use_new_race_tables: bool,
    use_new_career_tables: bool,
) -> Result<Vec<CmResultEntry>, sqlx::Error> {
    let sql = cm_replay_recaps_sql(use_new_race_tables, use_new_career_tables);
    let result = sqlx::query_as::<_, CmResultEntry>(&sql)
        .bind(account_id)
        .fetch_all(db)
        .await;

    match result {
        Ok(rows) => Ok(rows),
        Err(sqlx::Error::Database(err))
            if matches!(err.code().as_deref(), Some("42P01") | Some("42703")) =>
        {
            Ok(Vec::new())
        }
        Err(err) => Err(err),
    }
}

async fn cm_replay_recaps(
    db: &sqlx::PgPool,
    account_id: &str,
) -> Result<Vec<CmResultEntry>, sqlx::Error> {
    cm_replay_recaps_with_tables(
        db,
        account_id,
        race_storage::read_new_race_tables(),
        career_reads::read_new_career_tables(),
    )
    .await
}

pub(super) async fn cm_account_results(
    db: &sqlx::PgPool,
    account_id: &str,
    limit: Option<i64>,
    include_private_details: bool,
    include_replay_fallback: bool,
) -> Result<Vec<CmResultEntry>, sqlx::Error> {
    let mut rows = sqlx::query_as::<_, CmResultEntry>(
        r#"
        SELECT account_id, cm_id, region, round_no, league, group_id,
               wins, losses, final_rank,
               CASE WHEN $3 THEN team_json ELSE '[]'::jsonb END AS team_json,
               recorded_at, updated_at
        FROM trainer_cm_results_with_region
        WHERE account_id = $1
        ORDER BY cm_id DESC, round_no DESC
        LIMIT $2
        "#,
    )
    .bind(account_id)
    .bind(limit)
    .bind(include_private_details)
    .fetch_all(db)
    .await?;

    if include_replay_fallback {
        let fallbacks = cm_replay_recaps(db, account_id).await?;
        if !fallbacks.is_empty() {
            let existing_pairs: BTreeSet<(i32, i16)> =
                rows.iter().map(|row| (row.cm_id, row.round_no)).collect();
            let existing_cms: BTreeSet<i32> = rows.iter().map(|row| row.cm_id).collect();
            for row in fallbacks {
                let skip = if row.round_no == 0 {
                    existing_cms.contains(&row.cm_id)
                } else {
                    existing_pairs.contains(&(row.cm_id, row.round_no))
                };
                if !skip {
                    rows.push(row);
                }
            }
            rows.sort_by(|a, b| {
                b.cm_id
                    .cmp(&a.cm_id)
                    .then_with(|| b.round_no.cmp(&a.round_no))
            });
            if let Some(max_rows) = limit.and_then(|v| usize::try_from(v).ok()) {
                rows.truncate(max_rows);
            }
        }
    }

    Ok(rows)
}

async fn get_achievements(
    _: RecordsViewer,
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    auth_user: Option<AuthenticatedUser>,
) -> Result<Json<Vec<AchievementEntry>>, AppError> {
    enforce_section_visibility(&state, auth_user.as_ref(), &account_id, "achievements").await?;

    let rows = sqlx::query_as::<_, AchievementEntry>(
        r#"
        SELECT account_id, kind, item_id, meta_json, unlocked_at, updated_at
        FROM trainer_achievements
        WHERE account_id = $1
        ORDER BY kind ASC, unlocked_at DESC NULLS LAST, item_id ASC
        "#,
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(rows))
}

async fn get_cm_chara_stats(
    RecordsViewer(viewer): RecordsViewer,
    State(state): State<AppState>,
    Path(account_id): Path<String>,
) -> Result<Json<Vec<CmCharaStatEntry>>, AppError> {
    enforce_section_visibility(&state, Some(&viewer), &account_id, "cm_results").await?;
    let is_owner = is_verified_owner(&state.db, Some(&viewer), &account_id).await?;

    let rows = sqlx::query_as::<_, CmCharaStatEntry>(
        r#"
        SELECT account_id, cm_id, trained_chara_id, card_id,
               race_count, win_count, second_count, third_count,
               CASE WHEN $2 THEN history_json ELSE '[]'::jsonb END AS history_json,
               updated_at
        FROM trainer_cm_chara_stats
        WHERE account_id = $1
        ORDER BY cm_id DESC, win_count DESC, trained_chara_id DESC
        "#,
    )
    .bind(&account_id)
    .bind(is_owner)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(rows))
}

async fn get_loh_results(
    _: RecordsViewer,
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    auth_user: Option<AuthenticatedUser>,
) -> Result<Json<LohAccountResponse>, AppError> {
    enforce_section_visibility(&state, auth_user.as_ref(), &account_id, "loh_results").await?;

    let results = loh_account_results(&state.db, &account_id, None).await?;

    let chara_stats = sqlx::query_as::<_, LohCharaStatEntry>(
        r#"
        SELECT account_id, heroes_id, trained_chara_id, card_id, running_style,
               rank_count_1, rank_count_2, rank_count_3, rank_count_unplaced,
               race_history_json, trained_chara_json, updated_at
        FROM trainer_loh_chara_stats
        WHERE account_id = $1
        ORDER BY heroes_id DESC, rank_count_1 DESC, trained_chara_id DESC
        "#,
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(LohAccountResponse {
        results,
        chara_stats,
    }))
}

async fn get_loh_borders(
    State(state): State<AppState>,
    Path(heroes_id): Path<i32>,
    Query(query): Query<RegionQuery>,
) -> Result<Json<Vec<LohBorderPoint>>, AppError> {
    let region = normalize_region(query.region.as_deref())?;
    let rows = sqlx::query_as::<_, LohBorderPoint>(
        r#"
        SELECT region, heroes_id, ranking_range_id, observed_bucket,
               league_score, sample_count, observed_at
        FROM loh_ranking_borders
        WHERE region = $1 AND heroes_id = $2
        ORDER BY observed_bucket ASC, ranking_range_id ASC
        "#,
    )
    .bind(&region)
    .bind(heroes_id)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(rows))
}

async fn get_loh_rankings(
    State(state): State<AppState>,
    Path(heroes_id): Path<i32>,
    Query(query): Query<RegionQuery>,
) -> Result<Json<Vec<LohRankingEntry>>, AppError> {
    let region = normalize_region(query.region.as_deref())?;
    let limit = query.limit.unwrap_or(96).clamp(1, 500);
    let rows = sqlx::query_as::<_, LohRankingEntry>(
        r#"
        SELECT region, heroes_id, viewer_id, snapshot_id, rank, league_score,
               team_name, leader_chara_id, leader_chara_dress_id,
               team_member_array, honor_data, inspected_charas_json, observed_at
        FROM loh_ranking_entries
        WHERE region = $1 AND heroes_id = $2
        ORDER BY rank ASC, league_score DESC
        LIMIT $3
        "#,
    )
    .bind(&region)
    .bind(heroes_id)
    .bind(limit)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(rows))
}

async fn get_tt_cutoffs(
    State(state): State<AppState>,
    Query(query): Query<TtCutoffsQuery>,
) -> Result<Json<TtCutoffsResponse>, AppError> {
    let region = normalize_region(query.region.as_deref())?;
    let resolved_term_id = match query.term_id {
        Some(tid) => Some(tid),
        None => {
            sqlx::query_scalar::<_, Option<i32>>(
                "SELECT MAX(term_id) FROM tt_cutoff_snapshots WHERE region = $1",
            )
            .bind(&region)
            .fetch_one(&state.db)
            .await?
        }
    };

    let Some(term_id) = resolved_term_id else {
        return Ok(Json(TtCutoffsResponse {
            region,
            term_id: None,
            estimated_total_players: None,
            classes: vec![],
            history: vec![],
        }));
    };

    let history = sqlx::query_as::<_, TtCutoffRow>(
        r#"
        SELECT region, term_id, team_class, observed_bucket,
               promotion_rank, keep_rank, demotion_rank,
               promotion_point, keep_point, demotion_point,
               max_observed_rank, estimated_class_players, sample_count, observed_at
        FROM tt_cutoff_snapshots
        WHERE region = $1 AND term_id = $2
        ORDER BY observed_bucket ASC, team_class ASC
        "#,
    )
    .bind(&region)
    .bind(term_id)
    .fetch_all(&state.db)
    .await?;

    let latest_classes = sqlx::query_as::<_, TtCutoffRow>(
        r#"
        SELECT DISTINCT ON (team_class)
               region, term_id, team_class, observed_bucket,
               promotion_rank, keep_rank, demotion_rank,
               promotion_point, keep_point, demotion_point,
               max_observed_rank, estimated_class_players, sample_count, observed_at
        FROM tt_cutoff_snapshots
        WHERE region = $1 AND term_id = $2
        ORDER BY team_class ASC, observed_bucket DESC
        "#,
    )
    .bind(&region)
    .bind(term_id)
    .fetch_all(&state.db)
    .await?;

    let classes: Vec<TtClassCutoffSummary> = latest_classes
        .into_iter()
        .map(summary_from_tt_row)
        .collect();
    let estimated_total_players = sum_class_player_estimates(&classes);

    Ok(Json(TtCutoffsResponse {
        region,
        term_id: Some(term_id),
        estimated_total_players,
        classes,
        history,
    }))
}

async fn get_tt_volume(
    State(state): State<AppState>,
    Query(query): Query<TtVolumeQuery>,
) -> Result<Json<TtVolumeResponse>, AppError> {
    let region = normalize_region(query.region.as_deref())?;
    let limit = query.limit.unwrap_or(26).clamp(1, 104);

    let rows = sqlx::query_as::<_, TtCutoffRow>(
        r#"
        WITH recent_terms AS (
            SELECT DISTINCT term_id
            FROM tt_cutoff_snapshots
            WHERE region = $1
            ORDER BY term_id DESC
            LIMIT $2
        )
        SELECT DISTINCT ON (t.term_id, t.team_class)
               t.region, t.term_id, t.team_class, t.observed_bucket,
               t.promotion_rank, t.keep_rank, t.demotion_rank,
               t.promotion_point, t.keep_point, t.demotion_point,
               t.max_observed_rank, t.estimated_class_players, t.sample_count, t.observed_at
        FROM tt_cutoff_snapshots t
        INNER JOIN recent_terms rt ON rt.term_id = t.term_id
        WHERE t.region = $1
        ORDER BY t.term_id DESC, t.team_class ASC, t.observed_bucket DESC
        "#,
    )
    .bind(&region)
    .bind(limit)
    .fetch_all(&state.db)
    .await?;

    let mut grouped: BTreeMap<i32, Vec<TtClassCutoffSummary>> = BTreeMap::new();
    for row in rows {
        grouped
            .entry(row.term_id)
            .or_default()
            .push(summary_from_tt_row(row));
    }

    let terms = grouped
        .into_iter()
        .rev()
        .map(|(term_id, classes)| {
            let estimated_total_players = sum_class_player_estimates(&classes);
            TtVolumeTermSummary {
                term_id,
                estimated_total_players,
                classes,
            }
        })
        .collect();

    Ok(Json(TtVolumeResponse { region, terms }))
}

async fn get_events(
    _: RecordsViewer,
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<EventListQuery>,
    auth_user: Option<AuthenticatedUser>,
) -> Result<Json<Vec<TrainerEventRecord>>, AppError> {
    enforce_section_visibility(&state, auth_user.as_ref(), &account_id, "events").await?;

    let rows = sqlx::query_as::<_, TrainerEventRecord>(
        r#"
        SELECT account_id, event_type, event_id, score, rank,
               win_count, clear_count, details_json, updated_at
        FROM trainer_event_records
        WHERE account_id = $1
          AND ($2::text IS NULL OR event_type = $2)
        ORDER BY updated_at DESC, event_type ASC, event_id DESC
        "#,
    )
    .bind(&account_id)
    .bind(query.event_type)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(rows))
}

async fn get_event_rankings(
    State(state): State<AppState>,
    Path((event_type, event_id)): Path<(String, i32)>,
    Query(query): Query<EventRankingQuery>,
) -> Result<Json<Vec<EventRankingEntry>>, AppError> {
    let region = normalize_region(query.region.as_deref())?;
    let board_key = query
        .board_key
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("overall");
    let limit = query.limit.unwrap_or(100).clamp(1, 500);

    let rows = sqlx::query_as::<_, EventRankingEntry>(
        r#"
        SELECT region, event_type, event_id, board_key, viewer_id,
               rank, score, payload_json, observed_at
        FROM event_ranking_snapshots
        WHERE region = $1 AND event_type = $2 AND event_id = $3 AND board_key = $4
        ORDER BY rank ASC, score DESC
        LIMIT $5
        "#,
    )
    .bind(&region)
    .bind(&event_type)
    .bind(event_id)
    .bind(board_key)
    .bind(limit)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(rows))
}

// ── Companion Sessions (Website JWT Only) ────────────────────────────────────

async fn create_companion_session(
    user: SessionUser,
    State(state): State<AppState>,
    connect_info: Option<ConnectInfo<SocketAddr>>,
    headers: HeaderMap,
    body: Option<Json<CreateCompanionSessionRequest>>,
) -> Result<Json<CreateCompanionSessionResponse>, AppError> {
    let req = body.map(|Json(b)| b).unwrap_or_default();
    let device_name = req
        .device_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("Companion Device")
        .to_string();

    if device_name.chars().count() > 128 {
        return Err(AppError::BadRequest(
            "device_name must be at most 128 characters".into(),
        ));
    }

    let active_count = sqlx::query_scalar::<_, i64>(
        "SELECT COUNT(*) FROM companion_sessions WHERE user_id = $1 AND revoked_at IS NULL",
    )
    .bind(user.user_id)
    .fetch_one(&state.db)
    .await?;

    if active_count >= MAX_ACTIVE_COMPANION_SESSIONS_PER_USER {
        return Err(AppError::BadRequest(format!(
            "Maximum {MAX_ACTIVE_COMPANION_SESSIONS_PER_USER} active companion sessions per user"
        )));
    }

    let raw_token = generate_companion_token();
    let token_prefix = companion_token_prefix(&raw_token);
    let token_hash = hash_companion_token(&raw_token);
    let scopes: Vec<String> = DEFAULT_SCOPES.iter().map(|s| (*s).to_string()).collect();

    let client_ip = extract_client_ip(&headers, connect_info.map(|ci| ci.0));
    let created_ip =
        crate::middleware::api_key::is_valid_taintable_ip(&client_ip).then_some(client_ip.as_str());
    let user_agent = headers
        .get(USER_AGENT)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(|s| crate::middleware::api_key::truncate_chars(s, 256));

    let (session_id, created_at) = sqlx::query_as::<_, (Uuid, chrono::DateTime<Utc>)>(
        r#"
        INSERT INTO companion_sessions (
            user_id, device_name, token_prefix, token_hash, scopes, created_ip, user_agent
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7)
        RETURNING session_id, created_at
        "#,
    )
    .bind(user.user_id)
    .bind(&device_name)
    .bind(&token_prefix)
    .bind(&token_hash)
    .bind(&scopes)
    .bind(created_ip)
    .bind(user_agent)
    .fetch_one(&state.db)
    .await?;

    tracing::info!(
        "Created companion session {} for user {} ({})",
        session_id,
        user.user_id,
        device_name
    );

    Ok(Json(CreateCompanionSessionResponse {
        session_id,
        device_name,
        token: raw_token,
        token_prefix,
        scopes,
        created_at,
    }))
}

async fn list_companion_sessions(
    user: SessionUser,
    State(state): State<AppState>,
    Query(query): Query<ListCompanionSessionsQuery>,
) -> Result<Json<Vec<CompanionSessionSummary>>, AppError> {
    let include_revoked = query.include_revoked.unwrap_or(false);
    let rows = sqlx::query_as::<_, CompanionSessionSummary>(
        r#"
        SELECT session_id, device_name, token_prefix, scopes, last_used_at, revoked_at, created_at
        FROM companion_sessions
        WHERE user_id = $1
          AND ($2::bool = TRUE OR revoked_at IS NULL)
        ORDER BY created_at DESC
        "#,
    )
    .bind(user.user_id)
    .bind(include_revoked)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(rows))
}

async fn revoke_companion_session(
    user: SessionUser,
    State(state): State<AppState>,
    Path(session_id): Path<Uuid>,
) -> Result<Json<serde_json::Value>, AppError> {
    let result = sqlx::query(
        "UPDATE companion_sessions SET revoked_at = NOW() \
         WHERE session_id = $1 AND user_id = $2 AND revoked_at IS NULL",
    )
    .bind(session_id)
    .bind(user.user_id)
    .execute(&state.db)
    .await?;

    if result.rows_affected() == 0 {
        return Err(AppError::NotFound("Companion session not found".into()));
    }

    forget_cached_companion_session(session_id);
    tracing::info!(
        "Revoked companion session {} for user {}",
        session_id,
        user.user_id
    );

    Ok(Json(json!({
        "status": "revoked",
        "session_id": session_id,
    })))
}

async fn revoke_all_companion_sessions(
    user: SessionUser,
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, AppError> {
    let result = sqlx::query(
        "UPDATE companion_sessions SET revoked_at = NOW() \
         WHERE user_id = $1 AND revoked_at IS NULL",
    )
    .bind(user.user_id)
    .execute(&state.db)
    .await?;

    forget_cached_user_companion_sessions(user.user_id);
    tracing::info!(
        "Revoked {} companion session(s) for user {}",
        result.rows_affected(),
        user.user_id
    );

    Ok(Json(json!({
        "status": "revoked",
        "revoked_count": result.rows_affected(),
    })))
}

// ── Authenticated Owner Endpoints ────────────────────────────────────────────

struct CompanionPrefsReader {
    user_id: Uuid,
}

enum CompanionPrefsRejection {
    Auth(AuthRejection),
    Custom(StatusCode, &'static str),
}

impl IntoResponse for CompanionPrefsRejection {
    fn into_response(self) -> Response {
        match self {
            Self::Auth(rej) => rej.into_response(),
            Self::Custom(status, message) => {
                let body = Json(json!({
                    "error": message,
                    "status": status.as_u16()
                }));
                (status, body).into_response()
            }
        }
    }
}

#[async_trait]
impl FromRequestParts<AppState> for CompanionPrefsReader {
    type Rejection = CompanionPrefsRejection;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        if let Some(raw_token) = extract_companion_token(&parts.headers) {
            if !is_valid_companion_token_format(raw_token) {
                return Err(CompanionPrefsRejection::Custom(
                    StatusCode::UNAUTHORIZED,
                    "Invalid companion session token",
                ));
            }

            let session = resolve_companion_session_cached(&state.db, raw_token)
                .await
                .map_err(|_| {
                    CompanionPrefsRejection::Custom(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "Internal error resolving companion session",
                    )
                })?
                .ok_or(CompanionPrefsRejection::Custom(
                    StatusCode::UNAUTHORIZED,
                    "Invalid or revoked companion session token",
                ))?;

            if !session.scopes.iter().any(|s| s == SCOPE_PREFS) {
                return Err(CompanionPrefsRejection::Custom(
                    StatusCode::FORBIDDEN,
                    "Companion session lacks companion:prefs scope",
                ));
            }

            record_companion_session_used(
                state.db.clone(),
                session.session_id,
                state.user_writes_disabled,
            );

            return Ok(Self {
                user_id: session.user_id,
            });
        }

        let auth_user = AuthenticatedUser::from_request_parts(parts, state)
            .await
            .map_err(CompanionPrefsRejection::Auth)?;

        Ok(Self {
            user_id: auth_user.user_id,
        })
    }
}

async fn get_sync_prefs(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    reader: CompanionPrefsReader,
) -> Result<Json<CompanionSyncPrefs>, AppError> {
    let auth_user = AuthenticatedUser {
        user_id: reader.user_id,
    };
    require_owner(&state, &auth_user, &account_id).await?;
    Ok(Json(
        fetch_sync_prefs_or_default(&state.db, &account_id).await?,
    ))
}

async fn update_sync_prefs(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    auth_user: AuthenticatedUser,
    Json(body): Json<UpdateCompanionSyncPrefsRequest>,
) -> Result<Json<CompanionSyncPrefs>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let saved = match sqlx::query_as::<_, CompanionSyncPrefs>(
        r#"
        INSERT INTO companion_sync_prefs (
            account_id, sync_support_roster, sync_cm_results, sync_achievements,
            sync_gacha_pulls, sync_training_runs, sync_replays, sync_profile_live,
            sync_loh_results, sync_events, sync_trainees, sync_economy,
            allow_anon_aggregates, updated_at
        ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, NOW())
        ON CONFLICT (account_id) DO UPDATE SET
            sync_support_roster = EXCLUDED.sync_support_roster,
            sync_cm_results = EXCLUDED.sync_cm_results,
            sync_achievements = EXCLUDED.sync_achievements,
            sync_gacha_pulls = EXCLUDED.sync_gacha_pulls,
            sync_training_runs = EXCLUDED.sync_training_runs,
            sync_replays = EXCLUDED.sync_replays,
            sync_profile_live = EXCLUDED.sync_profile_live,
            sync_loh_results = EXCLUDED.sync_loh_results,
            sync_events = EXCLUDED.sync_events,
            sync_trainees = EXCLUDED.sync_trainees,
            sync_economy = EXCLUDED.sync_economy,
            allow_anon_aggregates = EXCLUDED.allow_anon_aggregates,
            updated_at = NOW()
        RETURNING account_id, sync_support_roster, sync_cm_results, sync_achievements,
                  sync_gacha_pulls, sync_training_runs, sync_replays, sync_profile_live,
                  sync_loh_results, sync_events, sync_trainees, sync_economy,
                  allow_anon_aggregates, updated_at
        "#,
    )
    .bind(&account_id)
    .bind(body.sync_support_roster)
    .bind(body.sync_cm_results)
    .bind(body.sync_achievements)
    .bind(body.sync_gacha_pulls)
    .bind(body.sync_training_runs)
    .bind(body.sync_replays)
    .bind(body.sync_profile_live)
    .bind(body.sync_loh_results)
    .bind(body.sync_events)
    .bind(body.sync_trainees)
    .bind(body.sync_economy)
    .bind(body.allow_anon_aggregates)
    .fetch_one(&state.db)
    .await
    {
        Ok(row) => row,
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            sqlx::query_as::<_, CompanionSyncPrefs>(
                r#"
                INSERT INTO companion_sync_prefs (
                    account_id, sync_support_roster, sync_cm_results, sync_achievements,
                    sync_gacha_pulls, sync_training_runs, sync_replays, sync_profile_live,
                    sync_loh_results, sync_events, sync_trainees, allow_anon_aggregates, updated_at
                ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, NOW())
                ON CONFLICT (account_id) DO UPDATE SET
                    sync_support_roster = EXCLUDED.sync_support_roster,
                    sync_cm_results = EXCLUDED.sync_cm_results,
                    sync_achievements = EXCLUDED.sync_achievements,
                    sync_gacha_pulls = EXCLUDED.sync_gacha_pulls,
                    sync_training_runs = EXCLUDED.sync_training_runs,
                    sync_replays = EXCLUDED.sync_replays,
                    sync_profile_live = EXCLUDED.sync_profile_live,
                    sync_loh_results = EXCLUDED.sync_loh_results,
                    sync_events = EXCLUDED.sync_events,
                    sync_trainees = EXCLUDED.sync_trainees,
                    allow_anon_aggregates = EXCLUDED.allow_anon_aggregates,
                    updated_at = NOW()
                RETURNING account_id, sync_support_roster, sync_cm_results, sync_achievements,
                          sync_gacha_pulls, sync_training_runs, sync_replays, sync_profile_live,
                          sync_loh_results, sync_events, sync_trainees, allow_anon_aggregates, updated_at
                "#,
            )
            .bind(&account_id)
            .bind(body.sync_support_roster)
            .bind(body.sync_cm_results)
            .bind(body.sync_achievements)
            .bind(body.sync_gacha_pulls)
            .bind(body.sync_training_runs)
            .bind(body.sync_replays)
            .bind(body.sync_profile_live)
            .bind(body.sync_loh_results)
            .bind(body.sync_events)
            .bind(body.sync_trainees)
            .bind(body.allow_anon_aggregates)
            .fetch_one(&state.db)
            .await?
        }
        Err(err) => return Err(err.into()),
    };

    Ok(Json(saved))
}

async fn get_support_roster(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<RegionParam>,
    auth_user: AuthenticatedUser,
) -> Result<Json<Vec<SupportRosterEntry>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let rows = sqlx::query_as::<_, SupportRosterEntry>(
        r#"
        SELECT account_id, region, support_card_id, limit_break, level, experience, updated_at
        FROM trainer_support_roster
        WHERE account_id = $1 AND region = $2
        ORDER BY limit_break DESC, level DESC, support_card_id ASC
        "#,
    )
    .bind(&account_id)
    .bind(query.region)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(rows))
}

async fn get_trainees(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<RegionParam>,
    auth_user: AuthenticatedUser,
) -> Result<Json<Vec<TrainerTraineeEntry>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let rows = sqlx::query_as::<_, TrainerTraineeEntry>(
        r#"
        SELECT account_id, region, card_id, talent_level, rarity, hint_levels, updated_at
        FROM trainer_trainees
        WHERE account_id = $1 AND region = $2
        ORDER BY card_id ASC
        "#,
    )
    .bind(&account_id)
    .bind(query.region)
    .fetch_all(&state.db)
    .await?;

    Ok(Json(rows))
}

async fn pull_summary(
    db: &sqlx::PgPool,
    account: &str,
    banner: Option<i32>,
) -> Result<GachaSummary, sqlx::Error> {
    let cached = sqlx::query_as::<_, GachaSummary>(
        r#"
        SELECT COALESCE(SUM(total_pulls), 0)::bigint AS total_pulls,
               COALESCE(SUM(rarity_3_pulls), 0)::bigint AS ssr_or_3star_pulls,
               COALESCE(SUM(rarity_2_pulls), 0)::bigint AS sr_or_2star_pulls,
               COALESCE(SUM(pickup_pulls), 0)::bigint AS pickup_pulls,
               COALESCE(SUM(free_pulls), 0)::bigint AS free_pulls
        FROM trainer_gacha_banner_summary
        WHERE account_id = $1 AND ($2::int IS NULL OR banner_id = $2)
        "#,
    )
    .bind(account)
    .bind(banner)
    .fetch_one(db)
    .await;

    match cached {
        Ok(row) if row.total_pulls > 0 => return Ok(row),
        Ok(_) => {}
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42P01") => {}
        Err(err) => return Err(err),
    }

    sqlx::query_as::<_, GachaSummary>(
        r#"
        SELECT
            COUNT(*)::bigint AS total_pulls,
            COUNT(*) FILTER (WHERE rarity >= 3)::bigint AS ssr_or_3star_pulls,
            COUNT(*) FILTER (WHERE rarity = 2)::bigint AS sr_or_2star_pulls,
            COUNT(*) FILTER (WHERE is_pickup)::bigint AS pickup_pulls,
            COUNT(*) FILTER (WHERE is_free)::bigint AS free_pulls
        FROM trainer_gacha_pulls
        WHERE account_id = $1
          AND ($2::int IS NULL OR banner_id = $2)
        "#,
    )
    .bind(account)
    .bind(banner)
    .fetch_one(db)
    .await
}

async fn get_gacha_pulls(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<GachaListQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<GachaListResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let limit = query.limit.unwrap_or(100).clamp(1, 500);
    let offset = query.offset.unwrap_or(0).max(0);

    let summary_fut = pull_summary(&state.db, &account_id, query.banner_id);

    let pulls_fut = sqlx::query_as::<_, GachaPullEntry>(
        r#"
        SELECT account_id, pull_uid, banner_id, gacha_type, rarity, item_id,
               is_pickup, is_free, pity_count, pulled_at, created_at
        FROM trainer_gacha_pulls
        WHERE account_id = $1
          AND ($2::int IS NULL OR banner_id = $2)
        ORDER BY pulled_at DESC, pull_uid DESC
        LIMIT $3 OFFSET $4
        "#,
    )
    .bind(&account_id)
    .bind(query.banner_id)
    .bind(limit)
    .bind(offset)
    .fetch_all(&state.db);

    let (summary, pulls) = tokio::try_join!(summary_fut, pulls_fut)?;

    Ok(Json(GachaListResponse {
        account_id,
        summary,
        pulls,
    }))
}

async fn get_analytics(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    auth_user: AuthenticatedUser,
) -> Result<Json<AnalyticsSummaryResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let rows = sqlx::query_as::<_, AnalyticsRollupRow>(
        r#"
        SELECT account_id,
               scenario_id,
               run_mode,
               COALESCE(SUM(run_count), 0)::bigint AS run_count,
               COALESCE(MAX(best_rank_score), 0)::bigint AS best_rank_score,
               COALESCE(SUM(rank_score_sum), 0)::bigint AS rank_score_sum,
               COALESCE(SUM(total_sparks_3star), 0)::bigint AS total_sparks_3star,
               COALESCE(SUM(luck_score_sum), 0)::double precision AS luck_score_sum,
               COALESCE(SUM(luck_score_count), 0)::bigint AS luck_score_count,
               MAX(last_run_at) AS last_run_at,
               MAX(updated_at) AS updated_at
        FROM trainer_run_region_rollup
        WHERE account_id = $1
        GROUP BY account_id, scenario_id, run_mode
        ORDER BY scenario_id ASC, run_mode ASC
        "#,
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let mut manual = Vec::new();
    let mut independent = Vec::new();
    for row in rows {
        let entry = AnalyticsRollupEntry {
            scenario_id: row.scenario_id,
            run_mode: row.run_mode.clone(),
            run_count: row.run_count,
            best_rank_score: row.best_rank_score,
            avg_rank_score: if row.run_count > 0 {
                row.rank_score_sum as f64 / row.run_count as f64
            } else {
                0.0
            },
            total_sparks_3star: row.total_sparks_3star,
            avg_luck_score: (row.luck_score_count > 0)
                .then_some(row.luck_score_sum / row.luck_score_count as f64),
            last_run_at: row.last_run_at,
        };
        if row.run_mode == "independent" {
            independent.push(entry);
        } else {
            manual.push(entry);
        }
    }

    Ok(Json(AnalyticsSummaryResponse {
        account_id,
        manual,
        independent,
    }))
}

async fn get_economy(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<EconomyQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<EconomyResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let region = normalize_region(query.region.as_deref())?;
    let days = query.days.unwrap_or(90).clamp(1, 365);

    let balances_fut = sqlx::query_as::<_, EconomyBalancesRow>(
        r#"
        SELECT b.account_id, b.region, b.carats_free, b.carats_paid, b.monies,
               b.support_points, b.friend_points, b.club_points,
               b.tp, b.max_tp, b.tp_max_recovery_time,
               b.rp, b.max_rp, b.rp_max_recovery_time,
               t.fans, b.items_json, b.observed_at, b.updated_at
        FROM trainer_economy_balances b
        LEFT JOIN trainer t ON t.account_id = b.account_id
        WHERE b.account_id = $1 AND b.region = $2
        "#,
    )
    .bind(&account_id)
    .bind(&region)
    .fetch_optional(&state.db);

    let daily_fut = sqlx::query_as::<_, EconomyDailyRow>(
        r#"
        SELECT day,
               carats_free_in, carats_free_out,
               carats_paid_in, carats_paid_out,
               monies_in, monies_out,
               support_points_in, support_points_out,
               friend_points_in, friend_points_out,
               club_points_in, club_points_out,
               tp_used, tp_recovered, tp_resets, tp_resets_carats, tp_resets_item,
               rp_used, rp_recovered, rp_resets, rp_resets_carats, rp_resets_item,
               fans_gained, items_in_json, items_out_json, carat_deltas_json, updated_at
        FROM trainer_economy_daily
        WHERE account_id = $1 AND region = $2
        ORDER BY day DESC
        LIMIT $3
        "#,
    )
    .bind(&account_id)
    .bind(&region)
    .bind(days)
    .fetch_all(&state.db);

    let (balances, daily) = match tokio::try_join!(balances_fut, daily_fut) {
        Ok((b, d)) => (b, d),
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42P01") => {
            (None, Vec::new())
        }
        Err(err) => return Err(err.into()),
    };

    Ok(Json(EconomyResponse {
        account_id,
        region,
        balances,
        daily,
    }))
}

async fn list_runs(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<RunListQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<Vec<TrainingRunRow>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    Ok(Json(
        list_runs_with_tables(
            &state.db,
            &account_id,
            &query,
            career_reads::read_new_career_tables(),
        )
        .await?,
    ))
}

async fn list_runs_with_tables(
    db: &sqlx::PgPool,
    account_id: &str,
    query: &RunListQuery,
    use_new_tables: bool,
) -> Result<Vec<TrainingRunRow>, AppError> {
    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let offset = query.offset.unwrap_or(0).max(0);

    if use_new_tables {
        let cols = career_reads::CAREER_ROW_SELECT_COLUMNS;
        let build_join = career_reads::CAREER_BUILD_JOIN;
        let sql = format!(
            r#"
            SELECT {cols}, build.talent_level, build.support_card_list, build.captured_supports
            FROM (
                SELECT * FROM careers
                WHERE account_id = $1
                  AND ($2::int IS NULL OR scenario_id = $2)
                  AND ($3::text IS NULL OR region = $3)
                  AND ($4::text IS NULL OR run_mode = $4)
                  AND ($5::text IS NULL OR status = $5)
                  AND ($6::text IS NULL OR visibility = $6)
                ORDER BY created_at DESC
                LIMIT $7 OFFSET $8
            ) r
            {build_join} ON TRUE
            ORDER BY r.created_at DESC
            "#
        );
        let rows = sqlx::query_as::<_, training_logs::WithBuild<career_reads::CareerRow>>(&sql)
            .bind(account_id)
            .bind(query.scenario_id)
            .bind(query.region.as_deref())
            .bind(query.run_mode.as_deref())
            .bind(query.status.as_deref())
            .bind(query.visibility.as_deref())
            .bind(limit)
            .bind(offset)
            .fetch_all(db)
            .await?;

        return Ok(rows
            .into_iter()
            .map(|row| {
                let talent = row.talent_level();
                let (mut run, _) = row.run.into_run_and_prefix();
                career_reads::apply_build_to_summary_metrics(
                    &mut run.summary_metrics,
                    &run.deck,
                    &row.supports,
                    talent,
                    None,
                    false,
                );
                run.share_id = (run.visibility != "private").then(|| run.run_id.to_string());
                run
            })
            .collect());
    }

    let sql = format!(
        r#"
        SELECT r.*, build.talent_level, build.support_card_list, build.captured_supports
        FROM (
            SELECT * FROM training_runs
            WHERE account_id = $1
              AND ($2::int IS NULL OR scenario_id = $2)
              AND ($3::text IS NULL OR region = $3)
              AND ($4::text IS NULL OR run_mode = $4)
              AND ($5::text IS NULL OR status = $5)
              AND ($6::text IS NULL OR visibility = $6)
            ORDER BY created_at DESC
            LIMIT $7 OFFSET $8
        ) r
        {build_join} ON TRUE
        ORDER BY r.created_at DESC
        "#,
        build_join = training_logs::BUILD_JOIN
    );
    let rows = sqlx::query_as::<_, training_logs::WithBuild<TrainingRunRow>>(&sql)
        .bind(account_id)
        .bind(query.scenario_id)
        .bind(query.region.as_deref())
        .bind(query.run_mode.as_deref())
        .bind(query.status.as_deref())
        .bind(query.visibility.as_deref())
        .bind(limit)
        .bind(offset)
        .fetch_all(db)
        .await?;

    Ok(rows
        .into_iter()
        .map(|row| {
            let mut run = row.into_run();
            run.share_id = (run.visibility != "private").then(|| run.run_id.to_string());
            run
        })
        .collect())
}

async fn get_run_detail(
    State(state): State<AppState>,
    Path((account_id, run_id)): Path<(String, Uuid)>,
    Query(query): Query<IncludeLogQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<TrainingRunDetailResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    Ok(Json(
        get_run_detail_with_tables(
            &state,
            &account_id,
            run_id,
            query.include_log.unwrap_or(false),
            career_reads::read_new_career_tables(),
        )
        .await?,
    ))
}

async fn get_run_detail_with_tables(
    state: &AppState,
    account_id: &str,
    run_id: Uuid,
    include_log: bool,
    use_new_tables: bool,
) -> Result<TrainingRunDetailResponse, AppError> {
    let (mut run, work_dir_prefix) = training_logs::detail_with_tables(
        &state.db,
        training_logs::Detail::Owned { account_id, run_id },
        use_new_tables,
    )
    .await?;

    let storage_run = career_reads::storage_view_for_run(&run, work_dir_prefix.as_deref());
    if use_new_tables {
        if let Some(run_doc) =
            fetch_run_document(state.r2.as_deref(), state.work_dir.as_deref(), &storage_run).await?
        {
            career_reads::apply_run_document(&mut run, &run_doc);
        }
    }

    let turn_log = if include_log && run.has_turn_log {
        if state.r2.is_none() && state.work_dir.is_none() {
            return Err(AppError::ServiceUnavailable(
                "R2 storage is not configured".into(),
            ));
        }
        fetch_run_turn_log_from_r2(state.r2.as_deref(), state.work_dir.as_deref(), &storage_run)
            .await?
    } else {
        None
    };

    run.share_id = (run.visibility != "private").then(|| run.run_id.to_string());

    Ok(TrainingRunDetailResponse {
        run,
        turn_log,
        share_cdn_url: None,
    })
}

async fn update_run_share(
    State(state): State<AppState>,
    Path((account_id, run_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
    Json(body): Json<UpdateRunShareRequest>,
) -> Result<Json<RunShareResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let run = fetch_owned_run(&state.db, &account_id, run_id).await?;

    let desired_scope = body
        .share_scope
        .as_deref()
        .unwrap_or(run.share_scope.as_str());
    let redact_trainer = body.redact_trainer.unwrap_or(run.redact_trainer);
    validate_run_share_request(&run.run_mode, &body.visibility, desired_scope)?;

    sqlx::query(
        r#"
        UPDATE training_runs
        SET sharing_decided = TRUE,
            auto_shared = FALSE,
            visibility = $3,
            share_scope = $4,
            redact_trainer = $5,
            share_id = NULL,
            updated_at = NOW()
        WHERE account_id = $1 AND run_id = $2
        "#,
    )
    .bind(&account_id)
    .bind(run_id)
    .bind(&body.visibility)
    .bind(desired_scope)
    .bind(redact_trainer)
    .execute(&state.db)
    .await?;

    if let (Some(r2), Some(old_share_id)) = (state.r2.as_deref(), run.share_id.as_deref()) {
        let _ = r2
            .delete_object(
                &r2.config.shares_bucket,
                &format!("runs/{old_share_id}.json.gz"),
            )
            .await;
    }

    let share_id = (body.visibility != "private").then(|| run_id.to_string());
    Ok(Json(RunShareResponse {
        run_id,
        visibility: body.visibility,
        share_scope: desired_scope.to_string(),
        redact_trainer,
        share_id,
        share_cdn_url: None,
    }))
}

async fn delete_run(
    State(state): State<AppState>,
    Path((account_id, run_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
) -> Result<Json<serde_json::Value>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let run = fetch_owned_run(&state.db, &account_id, run_id).await?;
    remove_run(&state, &run).await?;

    Ok(Json(
        serde_json::json!({ "deleted": true, "run_id": run_id }),
    ))
}

async fn delete_run_storage_files(
    r2: Option<&R2Client>,
    work_dir: Option<&work_dir::WorkDir>,
    run: &TrainingRunRow,
) {
    if let Some(wd) = work_dir {
        if let Some(prefix) = work_dir::run_folder_prefix(
            &run.account_id,
            run.r2_prefix.as_deref(),
            run.r2_log_key.as_deref(),
            run.r2_turns_prefix.as_deref(),
            run.r2_key.as_deref(),
        ) {
            let _ = wd.delete_run_files(&prefix).await;
        }
    }

    if let Some(r2) = r2 {
        if run.r2_archived_key.is_none() {
            if let Some(log_key) = run.r2_log_key.as_deref() {
                let _ = r2.delete_object(&r2.config.runs_bucket, log_key).await;
            }
            if let Some(prefix) = run.r2_prefix.as_deref() {
                let normalized = format!("{}/", prefix.trim_end_matches('/'));
                let _ = r2.delete_prefix(&r2.config.runs_bucket, &normalized).await;
                if let Some(raw_key) = run
                    .r2_key
                    .as_deref()
                    .filter(|key| !key.starts_with(&normalized))
                {
                    let _ = r2.delete_object(&r2.config.runs_bucket, raw_key).await;
                }
            } else if let Some(raw_key) = run.r2_key.as_deref() {
                let _ = r2.delete_object(&r2.config.runs_bucket, raw_key).await;
            }
        }
        if let Some(share_id) = run.share_id.as_deref() {
            let _ = r2
                .delete_object(
                    &r2.config.shares_bucket,
                    &format!("runs/{share_id}.json.gz"),
                )
                .await;
        }
    }
}

async fn remove_run(state: &AppState, run: &TrainingRunRow) -> Result<(), AppError> {
    sqlx::query(
        "WITH removed AS (
            DELETE FROM training_runs WHERE account_id = $1 AND run_id = $2
            RETURNING region, trained_chara_id
        )
        DELETE FROM trainer_play_rewards p USING removed r
        WHERE p.account_id = $1 AND p.region = r.region AND p.trained_chara_id = r.trained_chara_id",
    )
        .bind(&run.account_id)
        .bind(run.run_id)
        .execute(&state.db)
        .await?;

    delete_run_storage_files(state.r2.as_deref(), state.work_dir.as_deref(), run).await;

    Ok(())
}

pub(super) async fn list_replays_with_tables(
    db: &sqlx::PgPool,
    account_id: &str,
    race_kind: Option<&str>,
    cm_id: Option<i32>,
    limit: i64,
    offset: i64,
    use_new_tables: bool,
) -> Result<Vec<RaceReplayRow>, AppError> {
    let rows = if use_new_tables {
        let sql = format!(
            "SELECT {}
             FROM races r
             WHERE r.account_id = $1
               AND ($2::text IS NULL OR r.race_kind = $2 OR ($2 = 'cm' AND r.race_kind = 'champions_meeting'))
               AND ($3::int IS NULL OR r.cm_id = $3)
             ORDER BY r.recorded_at DESC
             LIMIT $4 OFFSET $5",
            race_storage::RACES_SELECT_COLUMNS
        );
        sqlx::query_as::<_, race_storage::RaceFromRacesRow>(&sql)
            .bind(account_id)
            .bind(race_kind)
            .bind(cm_id)
            .bind(limit)
            .bind(offset)
            .fetch_all(db)
            .await?
            .into_iter()
            .map(|row| row.into_race_replay_row(true))
            .collect()
    } else {
        match sqlx::query_as::<_, RaceReplayRow>(
            r#"
            SELECT replay_id, account_id, race_kind, race_id, cm_id,
                   round_no, race_num, room_id, course_id, random_seed,
                   r2_key, r2_size_bytes, sim_status, signed, race_findings, race_confirmed,
                   CASE WHEN owner_overview IS NULL OR owner_overview = '{}'::jsonb
                              OR jsonb_typeof(summary) <> 'object' THEN summary
                        ELSE summary || jsonb_build_object('overview', owner_overview)
                   END AS summary,
                   share_id, visibility, redact_trainer, recorded_at, created_at, updated_at
            FROM race_replays
            WHERE account_id = $1
              AND ($2::text IS NULL OR race_kind = $2 OR ($2 = 'cm' AND race_kind = 'champions_meeting'))
              AND ($3::int IS NULL OR cm_id = $3)
            ORDER BY recorded_at DESC
            LIMIT $4 OFFSET $5
            "#,
        )
        .bind(account_id)
        .bind(race_kind)
        .bind(cm_id)
        .bind(limit)
        .bind(offset)
        .fetch_all(db)
        .await
        {
            Ok(rows) => rows,
            Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
                sqlx::query_as::<_, RaceReplayRow>(
                    r#"
                    SELECT replay_id, account_id, race_kind, race_id, cm_id,
                           r2_key, r2_size_bytes,
                           CASE WHEN owner_overview IS NULL OR owner_overview = '{}'::jsonb
                                      OR jsonb_typeof(summary) <> 'object' THEN summary
                                ELSE summary || jsonb_build_object('overview', owner_overview)
                           END AS summary,
                           share_id, visibility, redact_trainer, recorded_at, created_at, updated_at
                    FROM race_replays
                    WHERE account_id = $1
                      AND ($2::text IS NULL OR race_kind = $2 OR ($2 = 'cm' AND race_kind = 'champions_meeting'))
                      AND ($3::int IS NULL OR cm_id = $3)
                    ORDER BY recorded_at DESC
                    LIMIT $4 OFFSET $5
                    "#,
                )
                .bind(account_id)
                .bind(race_kind)
                .bind(cm_id)
                .bind(limit)
                .bind(offset)
                .fetch_all(db)
                .await?
            }
            Err(err) => return Err(err.into()),
        }
    };

    Ok(rows
        .into_iter()
        .map(|mut replay| {
            replay.share_id =
                (replay.visibility != "private").then(|| replay.replay_id.to_string());
            verified_runs::describe_race(&mut replay);
            replay
        })
        .collect())
}

async fn list_replays(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    Query(query): Query<ReplayListQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<Vec<RaceReplayRow>>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let limit = query.limit.unwrap_or(50).clamp(1, 200);
    let offset = query.offset.unwrap_or(0).max(0);
    let rows = list_replays_with_tables(
        &state.db,
        &account_id,
        query.race_kind.as_deref(),
        query.cm_id,
        limit,
        offset,
        race_storage::read_new_race_tables(),
    )
    .await?;

    Ok(Json(rows))
}

async fn get_replay_detail(
    State(state): State<AppState>,
    Path((account_id, replay_id)): Path<(String, Uuid)>,
    Query(query): Query<IncludePayloadQuery>,
    auth_user: AuthenticatedUser,
) -> Result<Json<RaceReplayDetailResponse>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let (mut replay, setup_json) =
        fetch_owned_replay_with_setup(&state.db, &account_id, replay_id).await?;
    verified_runs::describe_race(&mut replay);

    let payload = if query.include_payload.unwrap_or(false) {
        let mut from_storage = None;
        if let Some(r2_key) = replay.r2_key.as_deref() {
            match work_dir::read_recording_from_work_dir_or_r2(
                state.work_dir.as_deref(),
                state.r2.as_deref(),
                r2_key,
                32 * 1024 * 1024,
            )
            .await
            {
                Ok(Some(loaded)) => from_storage = Some(loaded.payload),
                Ok(None) => {}
                Err(work_dir::ReadRecordingError::Corrupt { .. }) => {
                    return Err(AppError::DatabaseError("Corrupt replay JSON".into()));
                }
                Err(work_dir::ReadRecordingError::R2NotConfigured) => {
                    return Err(AppError::ServiceUnavailable(
                        "R2 storage is not configured".into(),
                    ));
                }
                Err(work_dir::ReadRecordingError::Storage(msg)) => {
                    return Err(AppError::ServiceUnavailable(format!(
                        "Storage error: {msg}"
                    )));
                }
            }
        }
        if let Some(val) = from_storage {
            Some(val)
        } else if let Some(setup) = setup_json.as_ref() {
            let simulator = state.simulator.as_deref().ok_or_else(|| {
                AppError::ServiceUnavailable("Simulator is not configured".into())
            })?;
            let _run = simulator
                .guard
                .startRun(
                    &auth_user.user_id.to_string(),
                    "replay-playback",
                    crate::handlers::simulator_guard::RouteLimit::PerMinute(24),
                )
                .map_err(|_| {
                    AppError::ServiceUnavailable("Simulator busy. Retry shortly.".into())
                })?;
            let course_hint = replay.course_id.and_then(|v| u32::try_from(v).ok());
            let race_hint = replay.race_id.and_then(|v| u32::try_from(v).ok());
            Some(replay_setup::reconstruct_payload(simulator, setup, course_hint, race_hint).await?)
        } else {
            None
        }
    } else {
        None
    };

    replay.share_id = (replay.visibility != "private").then(|| replay.replay_id.to_string());

    Ok(Json(RaceReplayDetailResponse {
        replay,
        payload,
        share_cdn_url: None,
    }))
}

async fn delete_replay(
    State(state): State<AppState>,
    Path((account_id, replay_id)): Path<(String, Uuid)>,
    auth_user: AuthenticatedUser,
) -> Result<Json<serde_json::Value>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let replay = fetch_owned_replay(&state.db, &account_id, replay_id).await?;

    sqlx::query("DELETE FROM race_replays WHERE account_id = $1 AND replay_id = $2")
        .bind(&account_id)
        .bind(replay_id)
        .execute(&state.db)
        .await?;

    if let Some(wd) = state.work_dir.as_deref() {
        if let Some(r2_key) = replay.r2_key.as_deref() {
            let _ = wd.delete_replay_file(r2_key).await;
        }
    }

    if let Some(r2) = state.r2.as_deref() {
        if let Some(r2_key) = replay.r2_key.as_deref() {
            let _ = r2.delete_object(&r2.config.replays_bucket, r2_key).await;
        }
        if let Some(share_id) = replay.share_id.as_deref() {
            let _ = r2
                .delete_object(
                    &r2.config.shares_bucket,
                    &format!("replays/{share_id}.json.gz"),
                )
                .await;
        }
    }

    Ok(Json(
        serde_json::json!({ "deleted": true, "replay_id": replay_id }),
    ))
}

async fn get_automation_attestation(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    auth_user: AuthenticatedUser,
) -> Result<Json<AutomationAttestationStatus>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let pepper = attestation_pepper()?;
    let account_hash = compute_account_hash(&pepper, &account_id);

    #[derive(sqlx::FromRow)]
    struct AttestationRow {
        policy_version: String,
        accepted_at: chrono::DateTime<Utc>,
    }

    let row = sqlx::query_as::<_, AttestationRow>(
        "SELECT policy_version, accepted_at FROM automation_attestations WHERE account_hash = $1",
    )
    .bind(&account_hash)
    .fetch_optional(&state.db)
    .await?;

    Ok(Json(match row {
        Some(r) => AutomationAttestationStatus {
            attested: true,
            policy_version: Some(r.policy_version),
            accepted_at: Some(r.accepted_at),
        },
        None => AutomationAttestationStatus {
            attested: false,
            policy_version: None,
            accepted_at: None,
        },
    }))
}

async fn record_automation_attestation(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    auth_user: AuthenticatedUser,
    Json(body): Json<RecordAutomationAttestationRequest>,
) -> Result<Json<AutomationAttestationStatus>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;
    let version = body.policy_version.trim();
    if version.is_empty() || version.len() > 32 {
        return Err(AppError::BadRequest(
            "policy_version must be 1-32 characters".into(),
        ));
    }

    let pepper = attestation_pepper()?;
    let account_hash = compute_account_hash(&pepper, &account_id);

    #[derive(sqlx::FromRow)]
    struct AttestationRow {
        policy_version: String,
        accepted_at: chrono::DateTime<Utc>,
    }

    let row = sqlx::query_as::<_, AttestationRow>(
        r#"
        INSERT INTO automation_attestations (account_hash, policy_version, accepted_at)
        VALUES ($1, $2, NOW())
        ON CONFLICT (account_hash) DO UPDATE SET
            policy_version = EXCLUDED.policy_version,
            accepted_at = NOW()
        RETURNING policy_version, accepted_at
        "#,
    )
    .bind(&account_hash)
    .bind(version)
    .fetch_one(&state.db)
    .await?;

    Ok(Json(AutomationAttestationStatus {
        attested: true,
        policy_version: Some(row.policy_version),
        accepted_at: Some(row.accepted_at),
    }))
}

async fn export_companion_data(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    auth_user: AuthenticatedUser,
) -> Result<Json<CompanionExportBundle>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let prefs = fetch_sync_prefs_or_default(&state.db, &account_id).await?;

    let support_roster = sqlx::query_as::<_, SupportRosterEntry>(
        "SELECT account_id, region, support_card_id, limit_break, level, experience, updated_at FROM trainer_support_roster WHERE account_id = $1 ORDER BY region, support_card_id",
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let trainees = sqlx::query_as::<_, TrainerTraineeEntry>(
        r#"
        SELECT account_id, region, card_id, talent_level, rarity, hint_levels, updated_at
        FROM trainer_trainees WHERE account_id = $1 ORDER BY region, card_id
        "#,
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let cm_results = cm_account_results(&state.db, &account_id, None, true, false).await?;

    let achievements = sqlx::query_as::<_, AchievementEntry>(
        "SELECT account_id, kind, item_id, meta_json, unlocked_at, updated_at FROM trainer_achievements WHERE account_id = $1 ORDER BY kind, item_id",
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let gacha_pulls = sqlx::query_as::<_, GachaPullEntry>(
        "SELECT account_id, pull_uid, banner_id, gacha_type, rarity, item_id, is_pickup, is_free, pity_count, pulled_at, created_at FROM trainer_gacha_pulls WHERE account_id = $1 ORDER BY pulled_at DESC",
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let training_runs = export_training_runs_with_tables(
        &state,
        &account_id,
        career_reads::read_new_career_tables(),
    )
    .await?;

    let race_replays =
        export_replays_with_tables(&state.db, &account_id, race_storage::read_new_race_tables())
            .await?;

    let analytics_rollup = sqlx::query_as::<_, AnalyticsRollupRow>(
        r#"
        SELECT account_id,
               scenario_id,
               run_mode,
               COALESCE(SUM(run_count), 0)::bigint AS run_count,
               COALESCE(MAX(best_rank_score), 0)::bigint AS best_rank_score,
               COALESCE(SUM(rank_score_sum), 0)::bigint AS rank_score_sum,
               COALESCE(SUM(total_sparks_3star), 0)::bigint AS total_sparks_3star,
               COALESCE(SUM(luck_score_sum), 0)::double precision AS luck_score_sum,
               COALESCE(SUM(luck_score_count), 0)::bigint AS luck_score_count,
               MAX(last_run_at) AS last_run_at,
               MAX(updated_at) AS updated_at
        FROM trainer_run_region_rollup
        WHERE account_id = $1
        GROUP BY account_id, scenario_id, run_mode
        ORDER BY scenario_id, run_mode
        "#,
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let loh_results = loh_account_results(&state.db, &account_id, None).await?;

    let loh_chara_stats = sqlx::query_as::<_, LohCharaStatEntry>(
        r#"
        SELECT account_id, heroes_id, trained_chara_id, card_id, running_style,
               rank_count_1, rank_count_2, rank_count_3, rank_count_unplaced,
               race_history_json, trained_chara_json, updated_at
        FROM trainer_loh_chara_stats
        WHERE account_id = $1
        ORDER BY heroes_id DESC, trained_chara_id DESC
        "#,
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let cm_chara_stats = sqlx::query_as::<_, CmCharaStatEntry>(
        r#"
        SELECT account_id, cm_id, trained_chara_id, card_id,
               race_count, win_count, second_count, third_count, history_json, updated_at
        FROM trainer_cm_chara_stats
        WHERE account_id = $1
        ORDER BY cm_id DESC, trained_chara_id DESC
        "#,
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let event_records = sqlx::query_as::<_, TrainerEventRecord>(
        r#"
        SELECT account_id, event_type, event_id, score, rank,
               win_count, clear_count, details_json, updated_at
        FROM trainer_event_records
        WHERE account_id = $1
        ORDER BY event_type ASC, event_id DESC
        "#,
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let automation_attested = if let Ok(pepper) = attestation_pepper() {
        let hash = compute_account_hash(&pepper, &account_id);
        sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS(SELECT 1 FROM automation_attestations WHERE account_hash = $1)",
        )
        .bind(&hash)
        .fetch_one(&state.db)
        .await?
    } else {
        false
    };

    let raw_run_keys: Vec<String> = training_runs
        .iter()
        .filter_map(|r| {
            if r.r2_archived_key.is_none() {
                r.r2_log_key.clone().or_else(|| r.r2_key.clone())
            } else {
                None
            }
        })
        .collect();
    let archived_run_keys: Vec<String> = training_runs
        .iter()
        .filter_map(|r| r.r2_archived_key.clone())
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let (career_race_sets, career_waiting_keys) =
        career_races::export_sets_for_account(&state.db, &account_id).await?;

    let mut replay_keys: Vec<String> = race_replays
        .iter()
        .filter_map(|r| r.r2_key.clone())
        .collect();
    replay_keys.extend(career_waiting_keys);

    Ok(Json(CompanionExportBundle {
        account_id: account_id.clone(),
        exported_at: Utc::now(),
        prefs,
        support_roster,
        trainees,
        cm_results,
        cm_win_rates: cm_win_rates::outcomes(&state.db, &account_id, None, auth_user.user_id)
            .await?,
        achievements,
        gacha_pulls,
        training_runs,
        race_replays,
        analytics_rollup,
        loh_results,
        loh_chara_stats,
        cm_chara_stats,
        event_records,
        career_race_sets,
        automation_attested,
        r2_objects: CompanionR2Manifest {
            runs_prefix: format!("u/{account_id}/"),
            replays_prefix: format!("u/{account_id}/"),
            raw_run_keys,
            archived_run_keys,
            replay_keys,
        },
    }))
}

async fn export_training_runs_with_tables(
    state: &AppState,
    account_id: &str,
    use_new_tables: bool,
) -> Result<Vec<TrainingRunRow>, AppError> {
    if !use_new_tables {
        return Ok(sqlx::query_as::<_, TrainingRunRow>(
            r#"
            SELECT *
            FROM training_runs
            WHERE account_id = $1
            ORDER BY created_at DESC
            "#,
        )
        .bind(account_id)
        .fetch_all(&state.db)
        .await?);
    }

    let cols = career_reads::CAREER_ROW_SELECT_COLUMNS;
    let build_join = career_reads::CAREER_BUILD_JOIN;
    let sql = format!(
        r#"
        SELECT {cols}, build.talent_level, build.support_card_list, build.captured_supports
        FROM careers r
        {build_join} ON TRUE
        WHERE r.account_id = $1
        ORDER BY r.created_at DESC
        "#
    );
    let rows = sqlx::query_as::<_, training_logs::WithBuild<career_reads::CareerRow>>(&sql)
        .bind(account_id)
        .fetch_all(&state.db)
        .await?;

    let mut prepared: Vec<(usize, (TrainingRunRow, Option<String>))> = rows
        .into_iter()
        .enumerate()
        .map(|(idx, row)| {
            let talent = row.talent_level();
            let (mut run, prefix) = row.run.into_run_and_prefix();
            career_reads::apply_build_to_summary_metrics(
                &mut run.summary_metrics,
                &run.deck,
                &row.supports,
                talent,
                None,
                false,
            );
            (idx, (run, prefix))
        })
        .collect();

    let r2 = state.r2.as_deref();
    let work_dir = state.work_dir.as_deref();
    let mut loaded: Vec<(usize, TrainingRunRow)> = stream::iter(prepared.drain(..))
        .map(|(idx, (mut run, prefix))| async move {
            let storage_run = career_reads::storage_view_for_run(&run, prefix.as_deref());
            if let Some(run_doc) = fetch_run_document(r2, work_dir, &storage_run).await? {
                career_reads::apply_run_document(&mut run, &run_doc);
            }
            Ok::<_, AppError>((idx, run))
        })
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?;
    loaded.sort_by_key(|(idx, _)| *idx);
    Ok(loaded.into_iter().map(|(_, run)| run).collect())
}

async fn delete_companion_data(
    State(state): State<AppState>,
    Path(account_id): Path<String>,
    auth_user: AuthenticatedUser,
) -> Result<Json<CompanionDeleteSummary>, AppError> {
    require_owner(&state, &auth_user, &account_id).await?;

    let mut run_share_ids: BTreeSet<String> = sqlx::query_scalar::<_, String>(
        "SELECT share_id FROM training_runs WHERE account_id = $1 AND share_id IS NOT NULL",
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?
    .into_iter()
    .collect();

    if sqlx::query_scalar::<_, bool>("SELECT to_regclass('careers') IS NOT NULL")
        .fetch_one(&state.db)
        .await?
    {
        let career_share_ids: Vec<String> = sqlx::query_scalar(
            "SELECT share_id FROM careers WHERE account_id = $1 AND share_id IS NOT NULL",
        )
        .bind(&account_id)
        .fetch_all(&state.db)
        .await?;
        run_share_ids.extend(career_share_ids);
    }

    let mut replay_share_ids: Vec<String> = sqlx::query_scalar(
        "SELECT share_id FROM race_replays WHERE account_id = $1 AND share_id IS NOT NULL",
    )
    .bind(&account_id)
    .fetch_all(&state.db)
    .await?;

    let races_table_exists: bool = sqlx::query_scalar("SELECT to_regclass('races') IS NOT NULL")
        .fetch_one(&state.db)
        .await?;
    if races_table_exists {
        let extra_share_ids: Vec<String> = sqlx::query_scalar(
            "SELECT share_id FROM races WHERE account_id = $1 AND share_id IS NOT NULL",
        )
        .bind(&account_id)
        .fetch_all(&state.db)
        .await?;
        for share_id in extra_share_ids {
            if !replay_share_ids.contains(&share_id) {
                replay_share_ids.push(share_id);
            }
        }
    }

    let mut tx = state.db.begin().await?;
    let mut deleted_postgres_rows = 0u64;

    if sqlx::query_scalar::<_, bool>("SELECT to_regclass('career_checks') IS NOT NULL")
        .fetch_one(&mut *tx)
        .await?
    {
        let res = sqlx::query(
            "DELETE FROM career_checks
             WHERE run_id IN (SELECT run_id FROM training_runs WHERE account_id = $1)",
        )
        .bind(&account_id)
        .execute(&mut *tx)
        .await?;
        deleted_postgres_rows += res.rows_affected();

        if sqlx::query_scalar::<_, bool>("SELECT to_regclass('careers') IS NOT NULL")
            .fetch_one(&mut *tx)
            .await?
        {
            let res = sqlx::query(
                "DELETE FROM career_checks
                 WHERE run_id IN (SELECT run_id FROM careers WHERE account_id = $1)",
            )
            .bind(&account_id)
            .execute(&mut *tx)
            .await?;
            deleted_postgres_rows += res.rows_affected();
        }
    }

    let race_setups_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('race_setups') IS NOT NULL")
            .fetch_one(&mut *tx)
            .await?;
    if race_setups_exists {
        if races_table_exists {
            let res = sqlx::query(
                "DELETE FROM race_setups \
                 WHERE replay_id IN (SELECT replay_id FROM races WHERE account_id = $1)",
            )
            .bind(&account_id)
            .execute(&mut *tx)
            .await?;
            deleted_postgres_rows += res.rows_affected();
        }
        let res = sqlx::query(
            "DELETE FROM race_setups \
             WHERE replay_id IN (SELECT replay_id FROM race_replays WHERE account_id = $1)",
        )
        .bind(&account_id)
        .execute(&mut *tx)
        .await?;
        deleted_postgres_rows += res.rows_affected();
    }

    for sql in [
        "DELETE FROM companion_sync_prefs WHERE account_id = $1",
        "DELETE FROM trainer_support_roster WHERE account_id = $1",
        "DELETE FROM trainer_trainees WHERE account_id = $1",
        "DELETE FROM trainer_inventory_sync WHERE account_id = $1",
        "DELETE FROM trainer_cm_results WHERE account_id = $1",
        "DELETE FROM trainer_cm_win_rates WHERE account_id = $1",
        "DELETE FROM trainer_cm_chara_stats WHERE account_id = $1",
        "DELETE FROM trainer_achievements WHERE account_id = $1",
        "DELETE FROM trainer_gacha_pulls WHERE account_id = $1",
        "DELETE FROM trainer_play_rewards WHERE account_id = $1",
        "DELETE FROM training_runs WHERE account_id = $1",
        "DELETE FROM race_replays WHERE account_id = $1",
        "DELETE FROM trainer_loh_results WHERE account_id = $1",
        "DELETE FROM trainer_loh_chara_stats WHERE account_id = $1",
        "DELETE FROM trainer_event_records WHERE account_id = $1",
    ] {
        let res = sqlx::query(sql).bind(&account_id).execute(&mut *tx).await?;
        deleted_postgres_rows += res.rows_affected();
    }

    for optional_table in [
        "careers",
        "trainer_award_summary",
        "trainer_gacha_banner_summary",
        "trainer_cm_event_summary",
        "trainer_run_region_rollup",
        "training_run_derived",
        "trainer_economy_balances",
        "trainer_economy_daily",
        "trainer_economy_captures",
        "companion_award_rankings",
        "companion_public_best_runs",
        "races",
    ] {
        let exists = sqlx::query_scalar::<_, bool>("SELECT to_regclass($1) IS NOT NULL")
            .bind(optional_table)
            .fetch_one(&mut *tx)
            .await?;
        if exists {
            let sql = format!("DELETE FROM {optional_table} WHERE account_id = $1");
            let res = sqlx::query(&sql)
                .bind(&account_id)
                .execute(&mut *tx)
                .await?;
            deleted_postgres_rows += res.rows_affected();
        }
    }

    let (career_deleted, career_recording_keys) =
        career_races::delete_account_career_races(&mut tx, &account_id).await?;
    deleted_postgres_rows += career_deleted;

    if let Ok(pepper) = attestation_pepper() {
        let account_hash = compute_account_hash(&pepper, &account_id);
        let res = sqlx::query("DELETE FROM automation_attestations WHERE account_hash = $1")
            .bind(&account_hash)
            .execute(&mut *tx)
            .await?;
        deleted_postgres_rows += res.rows_affected();
    }

    tx.commit().await?;

    if let Some(wd) = state.work_dir.as_deref() {
        let _ = wd.delete_account_dirs(&account_id).await;
        for key in &career_recording_keys {
            let _ = wd.delete_replay_file(key).await;
        }
    }

    let mut deleted_r2_objects = 0usize;
    let r2_cleanup_performed = if let Some(r2) = state.r2.as_deref() {
        let user_prefix = format!("u/{account_id}/");
        deleted_r2_objects += r2
            .delete_prefix(&r2.config.runs_bucket, &user_prefix)
            .await
            .map_err(map_r2_err)?;
        deleted_r2_objects += r2
            .delete_prefix(&r2.config.replays_bucket, &user_prefix)
            .await
            .map_err(map_r2_err)?;

        for share_id in run_share_ids {
            r2.delete_object(
                &r2.config.shares_bucket,
                &format!("runs/{share_id}.json.gz"),
            )
            .await
            .map_err(map_r2_err)?;
            deleted_r2_objects += 1;
        }
        for share_id in replay_share_ids {
            r2.delete_object(
                &r2.config.shares_bucket,
                &format!("replays/{share_id}.json.gz"),
            )
            .await
            .map_err(map_r2_err)?;
            deleted_r2_objects += 1;
        }
        true
    } else {
        false
    };

    Ok(Json(CompanionDeleteSummary {
        account_id,
        deleted_postgres_rows,
        deleted_r2_objects,
        r2_cleanup_performed,
    }))
}

// ── Helpers ──────────────────────────────────────────────────────────────────

pub(crate) async fn require_owner(
    state: &AppState,
    auth_user: &AuthenticatedUser,
    account_id: &str,
) -> Result<(), AppError> {
    let exists = sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM linked_accounts \
         WHERE user_id = $1 AND account_id = $2 AND verification_status = 'verified')",
    )
    .bind(auth_user.user_id)
    .bind(account_id)
    .fetch_one(&state.db)
    .await?;

    if !exists {
        return Err(AppError::Forbidden(
            "You do not have verified ownership of this trainer account".into(),
        ));
    }
    Ok(())
}

async fn is_verified_owner(
    db: &sqlx::PgPool,
    auth_user: Option<&AuthenticatedUser>,
    account_id: &str,
) -> Result<bool, sqlx::Error> {
    let Some(user) = auth_user else {
        return Ok(false);
    };
    sqlx::query_scalar::<_, bool>(
        "SELECT EXISTS(SELECT 1 FROM linked_accounts \
         WHERE user_id = $1 AND account_id = $2 AND verification_status = 'verified')",
    )
    .bind(user.user_id)
    .bind(account_id)
    .fetch_one(db)
    .await
}

async fn enforce_section_visibility(
    state: &AppState,
    auth_user: Option<&AuthenticatedUser>,
    account_id: &str,
    section: &str,
) -> Result<(), AppError> {
    if is_verified_owner(&state.db, auth_user, account_id).await? {
        return Ok(());
    }

    let visibility = sqlx::query_as::<_, ProfileVisibility>(
        "SELECT profile_hidden, hidden_sections FROM user_privacy_settings WHERE account_id = $1",
    )
    .bind(account_id)
    .fetch_optional(&state.db)
    .await?
    .unwrap_or(ProfileVisibility {
        profile_hidden: false,
        hidden_sections: vec![],
    });

    if visibility.profile_hidden {
        return Err(AppError::Forbidden("This profile is hidden".into()));
    }
    if visibility.hidden_sections.iter().any(|s| s == section) {
        return Err(AppError::Forbidden(format!(
            "Section '{section}' is hidden on this profile"
        )));
    }
    Ok(())
}

async fn fetch_sync_prefs_or_default(
    db: &sqlx::PgPool,
    account_id: &str,
) -> Result<CompanionSyncPrefs, AppError> {
    let row = match sqlx::query_as::<_, CompanionSyncPrefs>(
        r#"
        SELECT account_id, sync_support_roster, sync_cm_results, sync_achievements,
               sync_gacha_pulls, sync_training_runs, sync_replays, sync_profile_live,
               sync_loh_results, sync_events, sync_trainees, sync_economy,
               allow_anon_aggregates, updated_at
        FROM companion_sync_prefs
        WHERE account_id = $1
        "#,
    )
    .bind(account_id)
    .fetch_optional(db)
    .await
    {
        Ok(row) => row,
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            sqlx::query_as::<_, CompanionSyncPrefs>(
                r#"
                SELECT account_id, sync_support_roster, sync_cm_results, sync_achievements,
                       sync_gacha_pulls, sync_training_runs, sync_replays, sync_profile_live,
                       sync_loh_results, sync_events, sync_trainees, allow_anon_aggregates, updated_at
                FROM companion_sync_prefs
                WHERE account_id = $1
                "#,
            )
            .bind(account_id)
            .fetch_optional(db)
            .await?
        }
        Err(err) => return Err(err.into()),
    };

    Ok(row.unwrap_or_else(|| CompanionSyncPrefs::default_for(account_id)))
}

fn normalize_region(raw: Option<&str>) -> Result<String, AppError> {
    let val = raw
        .map(|s| s.trim().to_ascii_lowercase())
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "global".to_string());
    match val.as_str() {
        "global" | "jp" => Ok(val),
        _ => Err(AppError::BadRequest(
            "region must be 'global' or 'jp'".into(),
        )),
    }
}

/// Computes estimated active players in a Team Trials class using the exact
/// `team_stadium_class` promotion and demotion ratios from `master.mdb` / `jp-master.mdb`.
#[allow(dead_code)]
pub fn estimate_tt_class_players(
    region: &str,
    team_class: i16,
    promotion_rank: i32,
    keep_rank: i32,
    demotion_rank: i32,
    observed_rank: Option<i32>,
) -> Option<i64> {
    let (up_pct, down_pct) = match (region, team_class) {
        (_, 1) => (100u32, 0u32),
        (_, 2) => (90, 0),
        (_, 3) => (80, 0),
        (_, 4) => (60, 15),
        ("jp", 5) => (28, 30),
        (_, 5) => (30, 30),
        ("jp", 6) => (0, 57),
        (_, 6) => (0, 60),
        _ => return None,
    };

    let mut estimates = Vec::new();
    if up_pct > 0 && promotion_rank > 0 {
        estimates.push(((promotion_rank as f64) / (up_pct as f64 / 100.0)).round() as i64);
    }
    if down_pct > 0 && keep_rank > 0 {
        let keep_pct = 100 - down_pct;
        if keep_pct > 0 {
            estimates.push(((keep_rank as f64) / (keep_pct as f64 / 100.0)).round() as i64);
        }
    }

    let floor = [
        observed_rank.unwrap_or(0),
        promotion_rank,
        keep_rank,
        demotion_rank,
    ]
    .into_iter()
    .max()
    .unwrap_or(0)
    .max(0) as i64;

    if estimates.is_empty() {
        (floor > 0).then_some(floor)
    } else {
        let avg = (estimates.iter().sum::<i64>() as f64 / estimates.len() as f64).round() as i64;
        Some(avg.max(floor))
    }
}

fn summary_from_tt_row(row: TtCutoffRow) -> TtClassCutoffSummary {
    let estimated_class_players = row.estimated_class_players.or_else(|| {
        estimate_tt_class_players(
            &row.region,
            row.team_class,
            row.promotion_rank,
            row.keep_rank,
            row.demotion_rank,
            Some(row.max_observed_rank),
        )
    });
    TtClassCutoffSummary {
        team_class: row.team_class,
        promotion_rank: row.promotion_rank,
        keep_rank: row.keep_rank,
        demotion_rank: row.demotion_rank,
        promotion_point: row.promotion_point,
        keep_point: row.keep_point,
        demotion_point: row.demotion_point,
        max_observed_rank: row.max_observed_rank,
        estimated_class_players,
        sample_count: row.sample_count,
        observed_at: row.observed_at,
    }
}

fn sum_class_player_estimates(classes: &[TtClassCutoffSummary]) -> Option<i64> {
    let vals: Vec<i64> = classes
        .iter()
        .filter_map(|c| c.estimated_class_players)
        .collect();
    (!vals.is_empty()).then(|| vals.into_iter().sum())
}

async fn fetch_owned_run(
    db: &sqlx::PgPool,
    account_id: &str,
    run_id: Uuid,
) -> Result<TrainingRunRow, AppError> {
    sqlx::query_as::<_, TrainingRunRow>(
        r#"
        SELECT *
        FROM training_runs
        WHERE account_id = $1 AND run_id = $2
        "#,
    )
    .bind(account_id)
    .bind(run_id)
    .fetch_optional(db)
    .await?
    .ok_or_else(|| AppError::NotFound("Training run not found".into()))
}

#[derive(sqlx::FromRow)]
struct OwnedReplayWithSetup {
    #[sqlx(flatten)]
    replay: RaceReplayRow,
    #[sqlx(default)]
    setup_json: Option<serde_json::Value>,
}

pub(super) async fn export_replays_with_tables(
    db: &sqlx::PgPool,
    account_id: &str,
    use_new_tables: bool,
) -> Result<Vec<RaceReplayRow>, AppError> {
    if use_new_tables {
        let sql = format!(
            "SELECT {} FROM races r WHERE r.account_id = $1 ORDER BY r.recorded_at DESC",
            race_storage::RACES_SELECT_COLUMNS
        );
        return Ok(sqlx::query_as::<_, race_storage::RaceFromRacesRow>(&sql)
            .bind(account_id)
            .fetch_all(db)
            .await?
            .into_iter()
            .map(race_storage::RaceFromRacesRow::into_export_race_replay_row)
            .collect());
    }
    Ok(sqlx::query_as::<_, RaceReplayRow>(
        r#"
        SELECT replay_id, account_id, race_kind, race_id, cm_id,
               r2_key, r2_size_bytes, summary, share_id, visibility,
               redact_trainer, recorded_at, created_at, updated_at
        FROM race_replays
        WHERE account_id = $1
        ORDER BY recorded_at DESC
        "#,
    )
    .bind(account_id)
    .fetch_all(db)
    .await?)
}

pub(super) async fn fetch_owned_replay_with_setup_tables(
    db: &sqlx::PgPool,
    account_id: &str,
    replay_id: Uuid,
    use_new_tables: bool,
) -> Result<(RaceReplayRow, Option<serde_json::Value>), AppError> {
    if use_new_tables {
        let sql = format!(
            "SELECT {} FROM races r WHERE r.account_id = $1 AND r.replay_id = $2",
            race_storage::RACES_SELECT_COLUMNS
        );
        let row = sqlx::query_as::<_, race_storage::RaceFromRacesRow>(&sql)
            .bind(account_id)
            .bind(replay_id)
            .fetch_optional(db)
            .await?
            .ok_or_else(|| AppError::NotFound("Race replay not found".into()))?;
        let replay = row.into_race_replay_row(false);
        let setup_json = race_storage::load_race_setup(db, replay_id)
            .await
            .map_err(|e| AppError::DatabaseError(format!("Corrupt race setup: {e}")))?;
        return Ok((replay, setup_json));
    }

    let entry = match sqlx::query_as::<_, OwnedReplayWithSetup>(
        r#"
        SELECT replay_id, account_id, race_kind, race_id, cm_id,
               round_no, race_num, room_id, course_id, random_seed,
               r2_key, r2_size_bytes, sim_status, signed, race_findings, race_confirmed,
               summary, share_id, visibility,
               redact_trainer, recorded_at, created_at, updated_at, setup_json
        FROM race_replays
        WHERE account_id = $1 AND replay_id = $2
        "#,
    )
    .bind(account_id)
    .bind(replay_id)
    .fetch_optional(db)
    .await
    {
        Ok(row) => row,
        Err(sqlx::Error::Database(err)) if err.code().as_deref() == Some("42703") => {
            let row = sqlx::query_as::<_, RaceReplayRow>(
                r#"
                SELECT replay_id, account_id, race_kind, race_id, cm_id,
                       r2_key, r2_size_bytes, summary, share_id, visibility,
                       redact_trainer, recorded_at, created_at, updated_at
                FROM race_replays
                WHERE account_id = $1 AND replay_id = $2
                "#,
            )
            .bind(account_id)
            .bind(replay_id)
            .fetch_optional(db)
            .await?;
            row.map(|replay| OwnedReplayWithSetup {
                replay,
                setup_json: None,
            })
        }
        Err(err) => return Err(err.into()),
    }
    .ok_or_else(|| AppError::NotFound("Race replay not found".into()))?;

    Ok((entry.replay, entry.setup_json))
}

async fn fetch_owned_replay_with_setup(
    db: &sqlx::PgPool,
    account_id: &str,
    replay_id: Uuid,
) -> Result<(RaceReplayRow, Option<serde_json::Value>), AppError> {
    fetch_owned_replay_with_setup_tables(
        db,
        account_id,
        replay_id,
        race_storage::read_new_race_tables(),
    )
    .await
}

async fn fetch_owned_replay(
    db: &sqlx::PgPool,
    account_id: &str,
    replay_id: Uuid,
) -> Result<RaceReplayRow, AppError> {
    Ok(fetch_owned_replay_with_setup(db, account_id, replay_id)
        .await?
        .0)
}

#[derive(serde::Deserialize)]
struct CompactLogRaw {
    v: Option<u32>,
    run_id: Option<serde_json::Value>,
    account_id: Option<serde_json::Value>,
    region: Option<serde_json::Value>,
    scenario_id: Option<serde_json::Value>,
    run_mode: Option<serde_json::Value>,
    turn_count: Option<serde_json::Value>,
    turns: Option<Box<serde_json::value::RawValue>>,
    #[serde(default)]
    #[allow(dead_code)]
    run: Option<Box<serde_json::value::RawValue>>,
}

#[derive(serde::Serialize)]
struct StrippedCompactLog<'a> {
    v: u32,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_id: Option<&'a serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    account_id: Option<&'a serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    region: Option<&'a serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scenario_id: Option<&'a serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_mode: Option<&'a serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    turn_count: Option<&'a serde_json::Value>,
    turns: &'a serde_json::value::RawValue,
}

#[derive(serde::Deserialize)]
struct CompactLogTurnsOnly {
    #[serde(default)]
    turns: Vec<serde_json::Value>,
}

#[derive(serde::Deserialize)]
struct CompactLogRunOnly {
    #[serde(default)]
    run: Option<serde_json::Value>,
}

fn compact_log_key(run: &TrainingRunRow) -> Option<&str> {
    run.r2_log_key.as_deref().or_else(|| {
        (run.run_mode == "independent")
            .then_some(run.r2_key.as_deref())
            .flatten()
            .filter(|k| k.ends_with(".zst"))
    })
}

fn turn_captured_at(doc: &serde_json::Value) -> Option<chrono::DateTime<Utc>> {
    doc.get("captured_at")
        .and_then(serde_json::Value::as_str)
        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
}

fn turn_number(doc: &serde_json::Value) -> Option<i64> {
    doc.get("turn")
        .and_then(serde_json::Value::as_i64)
        .or_else(|| {
            doc.get("payload")
                .and_then(|p| p.get("turn"))
                .and_then(serde_json::Value::as_i64)
        })
}

fn merge_turn_docs(sources: Vec<serde_json::Value>) -> Vec<serde_json::Value> {
    let mut keyed: BTreeMap<i64, (Option<chrono::DateTime<Utc>>, usize, serde_json::Value)> =
        BTreeMap::new();
    let mut untagged: Vec<serde_json::Value> = Vec::new();

    for (seq, doc) in sources.into_iter().enumerate() {
        let Some(turn) = turn_number(&doc) else {
            untagged.push(doc);
            continue;
        };
        let captured = turn_captured_at(&doc);
        match keyed.get(&turn) {
            Some((existing_ts, existing_seq, _)) => {
                let replace = match (captured, *existing_ts) {
                    (Some(cand), Some(prev)) => (cand, seq) >= (prev, *existing_seq),
                    (Some(_), None) => true,
                    (None, Some(_)) => false,
                    (None, None) => seq >= *existing_seq,
                };
                if replace {
                    keyed.insert(turn, (captured, seq, doc));
                }
            }
            None => {
                keyed.insert(turn, (captured, seq, doc));
            }
        }
    }

    let mut out: Vec<serde_json::Value> = keyed.into_values().map(|(_, _, doc)| doc).collect();
    out.extend(untagged);
    out
}

fn strip_compact_log_to_raw(raw: &[u8], zstd_source: bool) -> Result<TurnLogPayload, AppError> {
    let parsed: CompactLogRaw = serde_json::from_slice(raw)
        .map_err(|e| AppError::DatabaseError(format!("Corrupt compact turn log JSON: {e}")))?;
    if !zstd_source && parsed.run.is_none() && parsed.v != Some(3) {
        let text = String::from_utf8(raw.to_vec()).map_err(|e| {
            AppError::DatabaseError(format!("Invalid UTF-8 in compact turn log: {e}"))
        })?;
        let raw_val = serde_json::value::RawValue::from_string(text)
            .map_err(|e| AppError::DatabaseError(format!("Corrupt compact turn log JSON: {e}")))?;
        return Ok(TurnLogPayload::Raw(raw_val));
    }

    let empty_turns = serde_json::value::RawValue::from_string("[]".to_string())
        .map_err(|e| AppError::DatabaseError(format!("Corrupt turn log JSON: {e}")))?;
    let turns_ref = parsed.turns.as_deref().unwrap_or(empty_turns.as_ref());
    let stripped = StrippedCompactLog {
        v: 2,
        run_id: parsed.run_id.as_ref(),
        account_id: parsed.account_id.as_ref(),
        region: parsed.region.as_ref(),
        scenario_id: parsed.scenario_id.as_ref(),
        run_mode: parsed.run_mode.as_ref(),
        turn_count: parsed.turn_count.as_ref(),
        turns: turns_ref,
    };
    let raw_val = serde_json::value::to_raw_value(&stripped)
        .map_err(|e| AppError::DatabaseError(format!("Corrupt compact turn log JSON: {e}")))?;
    Ok(TurnLogPayload::Raw(raw_val))
}

fn strip_turn_log_value(mut val: serde_json::Value) -> serde_json::Value {
    if let Some(obj) = val.as_object_mut() {
        obj.remove("run");
        if obj.get("v").and_then(serde_json::Value::as_u64) == Some(3) {
            obj.insert("v".into(), serde_json::Value::from(2));
        }
    }
    val
}

fn build_turn_log_envelope(
    run: &TrainingRunRow,
    turns: Vec<serde_json::Value>,
) -> serde_json::Value {
    serde_json::json!({
        "v": 2,
        "run_id": run.run_id,
        "account_id": run.account_id,
        "region": run.region,
        "scenario_id": run.scenario_id,
        "run_mode": run.run_mode,
        "turn_count": turns.len(),
        "turns": turns,
    })
}

async fn fetch_r2_turns_from_prefix(
    r2: &R2Client,
    turns_prefix: &str,
) -> Result<Vec<serde_json::Value>, AppError> {
    let normalized = if turns_prefix.ends_with('/') {
        turns_prefix.to_string()
    } else {
        format!("{turns_prefix}/")
    };
    let mut keys: Vec<String> = r2
        .list_keys(&r2.config.runs_bucket, &normalized)
        .await
        .map_err(map_r2_err)?
        .into_iter()
        .filter(|k| k.ends_with(".json.gz") || k.ends_with(".json.zst"))
        .collect();
    keys.sort();
    if keys.is_empty() {
        return Ok(Vec::new());
    }

    let bucket = r2.config.runs_bucket.as_str();
    let mut indexed: Vec<(usize, serde_json::Value)> =
        stream::iter(keys.into_iter().enumerate().map(|(idx, key)| async move {
            let bytes = r2.get_object(bucket, &key).await.map_err(map_r2_err)?;
            let Some(bytes) = bytes else {
                return Ok::<Option<(usize, serde_json::Value)>, AppError>(None);
            };
            let raw = work_dir::decompress_recording_bytes(&bytes, work_dir::MAX_WORK_FILE_BYTES)
                .ok_or_else(|| {
                AppError::DatabaseError("Corrupt or oversized turn file".into())
            })?;
            let parsed: serde_json::Value = serde_json::from_slice(&raw)
                .map_err(|e| AppError::DatabaseError(format!("Corrupt turn JSON: {e}")))?;
            Ok(Some((idx, parsed)))
        }))
        .buffer_unordered(16)
        .collect::<Vec<_>>()
        .await
        .into_iter()
        .collect::<Result<Vec<_>, _>>()?
        .into_iter()
        .flatten()
        .collect();
    indexed.sort_by_key(|(idx, _)| *idx);
    Ok(indexed.into_iter().map(|(_, v)| v).collect())
}

async fn fetch_run_turn_log_from_r2(
    r2: Option<&R2Client>,
    work_dir: Option<&work_dir::WorkDir>,
    run: &TrainingRunRow,
) -> Result<Option<TurnLogPayload>, AppError> {
    let prefix = work_dir::run_folder_prefix(
        &run.account_id,
        run.r2_prefix.as_deref(),
        run.r2_log_key.as_deref(),
        run.r2_turns_prefix.as_deref(),
        run.r2_key.as_deref(),
    );
    let work_jsonl = match (work_dir, prefix.as_deref()) {
        (Some(wd), Some(p)) => wd.read_run_jsonl_files(p).await.ok().flatten(),
        _ => None,
    };

    if let Some(log_key) = compact_log_key(run) {
        if work_jsonl.is_none() {
            if let Some(client) = r2 {
                if let Some(bytes) = client
                    .get_object(&client.config.runs_bucket, log_key)
                    .await
                    .map_err(map_r2_err)?
                {
                    let zstd_source = work_dir::is_zstd(&bytes);
                    let raw =
                        work_dir::decompress_recording_bytes(&bytes, work_dir::MAX_WORK_FILE_BYTES)
                            .ok_or_else(|| {
                                AppError::DatabaseError("Corrupt compact turn log archive".into())
                            })?;
                    return strip_compact_log_to_raw(&raw, zstd_source).map(Some);
                }
            }
        } else {
            let mut combined_turns = Vec::new();
            if let Some(client) = r2 {
                if let Some(bytes) = client
                    .get_object(&client.config.runs_bucket, log_key)
                    .await
                    .map_err(map_r2_err)?
                {
                    let raw =
                        work_dir::decompress_recording_bytes(&bytes, work_dir::MAX_WORK_FILE_BYTES)
                            .ok_or_else(|| {
                                AppError::DatabaseError("Corrupt compact turn log archive".into())
                            })?;
                    let parsed: CompactLogTurnsOnly =
                        serde_json::from_slice(&raw).map_err(|e| {
                            AppError::DatabaseError(format!("Corrupt compact turn log JSON: {e}"))
                        })?;
                    combined_turns.extend(parsed.turns);
                }
            }
            if let Some(local) = work_jsonl {
                combined_turns.extend(local.turns);
            }
            let merged = merge_turn_docs(combined_turns);
            return Ok(Some(TurnLogPayload::Value(build_turn_log_envelope(
                run, merged,
            ))));
        }
    }

    if work_jsonl.as_ref().is_none_or(|w| w.turns.is_empty()) {
        if let (Some(archive_key), Some(client)) = (run.r2_archived_key.as_deref(), r2) {
            if let Some(bytes) = client
                .get_object(&client.config.runs_bucket, archive_key)
                .await
                .map_err(map_r2_err)?
            {
                let raw =
                    work_dir::decompress_recording_bytes(&bytes, work_dir::MAX_WORK_FILE_BYTES)
                        .ok_or_else(|| {
                            AppError::DatabaseError("Corrupt or oversized archive".into())
                        })?;
                let text = String::from_utf8(raw).map_err(|e| {
                    AppError::DatabaseError(format!("Invalid UTF-8 in archive: {e}"))
                })?;
                if let Some(found) = extract_run_from_archive_jsonl(&text, run.run_id) {
                    return Ok(Some(TurnLogPayload::Value(strip_turn_log_value(found))));
                }
            }
        }
    }

    let mut combined_turns = Vec::new();
    if let (Some(turns_prefix), Some(client)) = (run.r2_turns_prefix.as_deref(), r2) {
        combined_turns.extend(fetch_r2_turns_from_prefix(client, turns_prefix).await?);
    }
    if let Some(local) = work_jsonl {
        combined_turns.extend(local.turns);
    }
    if !combined_turns.is_empty() {
        let merged = merge_turn_docs(combined_turns);
        return Ok(Some(TurnLogPayload::Value(build_turn_log_envelope(
            run, merged,
        ))));
    }

    if let (Some(raw_key), Some(client)) = (run.r2_key.as_deref(), r2) {
        if let Some(bytes) = client
            .get_object(&client.config.runs_bucket, raw_key)
            .await
            .map_err(map_r2_err)?
        {
            let raw = work_dir::decompress_recording_bytes(&bytes, work_dir::MAX_WORK_FILE_BYTES)
                .ok_or_else(|| {
                AppError::DatabaseError("Corrupt or oversized turn log archive".into())
            })?;
            let parsed: serde_json::Value = serde_json::from_slice(&raw)
                .map_err(|e| AppError::DatabaseError(format!("Corrupt turn log JSON: {e}")))?;
            return Ok(Some(TurnLogPayload::Value(strip_turn_log_value(parsed))));
        }
    }

    Ok(None)
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) async fn fetch_run_document(
    r2: Option<&R2Client>,
    work_dir: Option<&work_dir::WorkDir>,
    run: &TrainingRunRow,
) -> Result<Option<serde_json::Value>, AppError> {
    if let (Some(log_key), Some(client)) = (compact_log_key(run), r2) {
        if let Some(bytes) = client
            .get_object(&client.config.runs_bucket, log_key)
            .await
            .map_err(map_r2_err)?
        {
            let raw = work_dir::decompress_recording_bytes(&bytes, work_dir::MAX_WORK_FILE_BYTES)
                .ok_or_else(|| {
                AppError::DatabaseError("Corrupt compact turn log archive".into())
            })?;
            let parsed: CompactLogRunOnly = serde_json::from_slice(&raw).map_err(|e| {
                AppError::DatabaseError(format!("Corrupt compact turn log JSON: {e}"))
            })?;
            if let Some(run_doc) = parsed.run {
                return Ok(Some(run_doc));
            }
        }
    }

    if let Some(wd) = work_dir {
        if let Some(prefix) = work_dir::run_folder_prefix(
            &run.account_id,
            run.r2_prefix.as_deref(),
            run.r2_log_key.as_deref(),
            run.r2_turns_prefix.as_deref(),
            run.r2_key.as_deref(),
        ) {
            if let Some(local) = wd.read_run_jsonl_files(&prefix).await.ok().flatten() {
                if let Some(run_doc) = local.last_run_doc {
                    return Ok(Some(run_doc));
                }
            }
        }
    }

    if let (Some(raw_key), Some(client)) = (run.r2_key.as_deref(), r2) {
        if !raw_key.ends_with(".zst") {
            if let Some(bytes) = client
                .get_object(&client.config.runs_bucket, raw_key)
                .await
                .map_err(map_r2_err)?
            {
                let raw =
                    work_dir::decompress_recording_bytes(&bytes, work_dir::MAX_WORK_FILE_BYTES)
                        .ok_or_else(|| {
                            AppError::DatabaseError("Corrupt or oversized run document".into())
                        })?;
                let mut parsed: serde_json::Value = serde_json::from_slice(&raw).map_err(|e| {
                    AppError::DatabaseError(format!("Corrupt run document JSON: {e}"))
                })?;
                if let Some(embedded) = parsed.get_mut("run").map(serde_json::Value::take) {
                    return Ok(Some(embedded));
                }
                return Ok(Some(parsed));
            }
        }
    }

    Ok(None)
}

pub fn extract_run_from_archive_jsonl(jsonl: &str, run_id: Uuid) -> Option<serde_json::Value> {
    let target = run_id.to_string();
    for line in jsonl.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(entry) = serde_json::from_str::<serde_json::Value>(trimmed) else {
            continue;
        };
        if entry.get("run_id").and_then(|v| v.as_str()) == Some(target.as_str()) {
            return entry.get("payload").cloned().or(Some(entry));
        }
    }
    None
}

pub fn validate_visibility(visibility: &str) -> Result<(), AppError> {
    match visibility {
        "private" | "unlisted" | "public" => Ok(()),
        _ => Err(AppError::BadRequest(
            "visibility must be one of: private, unlisted, public".into(),
        )),
    }
}

pub fn validate_run_share_request(
    run_mode: &str,
    visibility: &str,
    share_scope: &str,
) -> Result<(), AppError> {
    validate_visibility(visibility)?;
    match share_scope {
        "summary_only" | "full_replay" => {}
        _ => {
            return Err(AppError::BadRequest(
                "share_scope must be one of: summary_only, full_replay".into(),
            ));
        }
    }
    if run_mode == "independent" && share_scope == "full_replay" {
        return Err(AppError::BadRequest(
            "independent runs do not have turn logs and only support summary_only sharing".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
pub fn build_run_share_snapshot(
    run: &TrainingRunRow,
    turn_log: Option<&serde_json::Value>,
) -> serde_json::Value {
    let mut obj = serde_json::json!({
        "v": 1,
        "kind": "training_run",
        "share_id": run.share_id,
        "run_id": run.run_id,
        "trained_chara_id": run.trained_chara_id,
        "card_id": run.card_id,
        "scenario_id": run.scenario_id,
        "region": run.region,
        "run_mode": run.run_mode,
        "status": run.status,
        "turn_count": run.turn_count,
        "share_scope": run.share_scope,
        "redact_trainer": run.redact_trainer,
        "rank_score": run.rank_score,
        "luck_score": run.luck_score,
        "final_stats": run.final_stats,
        "deck": run.deck,
        "parents": run.parents,
        "sparks": run.sparks,
        "summary_metrics": run.summary_metrics,
        "completed_at": run.completed_at,
    });
    // Resolve run upgrades on each share request so later privacy changes apply.
    if let Some(metrics) = obj["summary_metrics"].as_object_mut() {
        metrics.remove("deck_limit_breaks");
        metrics.remove("talent_level");
        metrics.remove("final_skill_ids");
    }
    if run.share_scope == "full_replay" {
        if let Some(log) = turn_log {
            obj["turn_log"] = log.clone();
        }
    }
    if run.redact_trainer {
        run_privacy::redact_trainer(&mut obj);
    }

    obj["account_id"] = serde_json::json!((!run.redact_trainer).then_some(&run.account_id));
    obj
}

fn attestation_pepper() -> Result<String, AppError> {
    static WARNED_DEV_PEPPER: OnceLock<()> = OnceLock::new();

    if let Ok(pepper) = std::env::var("AUTOMATION_ATTESTATION_PEPPER") {
        let trimmed = pepper.trim();
        if !trimmed.is_empty() {
            return Ok(trimmed.to_string());
        }
    }

    let is_debug = std::env::var("DEBUG_MODE")
        .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
        .unwrap_or(false);
    if is_debug {
        WARNED_DEV_PEPPER.get_or_init(|| {
            tracing::warn!(
                "⚠️ AUTOMATION_ATTESTATION_PEPPER not set; using development fallback pepper"
            );
        });
        return Ok("dev-automation-attestation-pepper".to_string());
    }

    Err(AppError::ServiceUnavailable(
        "AUTOMATION_ATTESTATION_PEPPER is not configured".into(),
    ))
}

pub fn compute_account_hash(pepper: &str, account_id: &str) -> String {
    let mut hasher = Sha256::new();
    hasher.update(format!("{pepper}:{account_id}").as_bytes());
    hex::encode(hasher.finalize())
}

fn map_r2_err(err: R2Error) -> AppError {
    tracing::error!("R2 operation failed: {err:?}");
    AppError::ServiceUnavailable(format!("Object storage error: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::r2;

    pub(super) fn sample_run(run_mode: &str, redact_trainer: bool) -> TrainingRunRow {
        let now = Utc::now();
        let prefix =
            format!("u/123456789012/runs/{run_mode}/2026-12/00000000-0000-0000-0000-000000000000");
        TrainingRunRow {
            run_id: Uuid::nil(),
            auto_shared: false,
            account_id: "123456789012".to_string(),
            trained_chara_id: Some(42),
            card_id: Some(100101),
            scenario_id: 2,
            region: "global".to_string(),
            run_mode: run_mode.to_string(),
            status: "completed".to_string(),
            has_turn_log: run_mode == "manual",
            turn_count: if run_mode == "manual" { 78 } else { 0 },
            last_turn: (run_mode == "manual").then_some(78),
            r2_key: Some(format!("{prefix}/run.json.gz")),
            r2_prefix: Some(prefix.clone()),
            r2_turns_prefix: (run_mode == "manual").then(|| format!("{prefix}/turns/")),
            r2_log_key: None,
            r2_archived_key: None,
            r2_size_bytes: Some(2048),
            rank_score: Some(25_000),
            luck_score: Some(1.25),
            historical_log_score: None,
            historical_log_score_runs: None,
            current_log_score: None,
            log_score_locked_at: None,
            final_stats: serde_json::json!({"speed": 1200}),
            deck: serde_json::json!([1001, 1002]),
            parents: serde_json::json!([]),
            sparks: serde_json::json!({}),
            summary_metrics: serde_json::json!({"turns": 78}),
            share_id: Some("AbCdEfGh12345678".to_string()),
            visibility: "unlisted".to_string(),
            share_scope: "summary_only".to_string(),
            redact_trainer,
            bot_verification: None,
            started_at: Some(now),
            completed_at: Some(now),
            created_at: now,
            updated_at: now,
            signed: false,
            log_verdict: None,
            log_findings: None,
            received_at: None,
            verification: None,
            verification_reason: None,
            kept_until: None,
        }
    }

    #[test]
    fn account_hash_is_deterministic_hex_and_hides_account_id() {
        let h1 = compute_account_hash("secret-pepper", "987654321012");
        let h2 = compute_account_hash("secret-pepper", "987654321012");
        let h3 = compute_account_hash("other-pepper", "987654321012");

        assert_eq!(h1, h2);
        assert_ne!(h1, h3);
        assert_eq!(h1.len(), 64);
        assert!(!h1.contains("987654321012"));
    }

    #[test]
    fn independent_runs_reject_full_replay_share_scope() {
        assert!(validate_run_share_request("independent", "public", "full_replay").is_err());
        assert!(validate_run_share_request("independent", "unlisted", "summary_only").is_ok());
        assert!(validate_run_share_request("manual", "public", "full_replay").is_ok());
        assert!(validate_run_share_request("manual", "bad_vis", "summary_only").is_err());
    }

    #[test]
    fn run_share_snapshot_redacts_trainer_and_respects_scope() {
        let mut run = sample_run("manual", true);
        run.summary_metrics["talent_level"] = serde_json::json!(5);
        run.summary_metrics["final_skill_ids"] = serde_json::json!([123]);
        run.summary_metrics["deck_limit_breaks"] =
            serde_json::json!([{"support_card_id": 30001,"limit_break_count": 4}]);
        let turn_log = serde_json::json!({"turns": [{"t": 1}]});

        let summary = build_run_share_snapshot(&run, Some(&turn_log));
        assert!(summary["account_id"].is_null());
        assert_eq!(summary["region"], "global");
        assert_eq!(summary["status"], "completed");
        assert_eq!(summary["turn_count"], 78);
        assert!(summary.get("turn_log").is_none());
        assert_eq!(summary["summary_metrics"], serde_json::json!({"turns": 78}));

        run.share_scope = "full_replay".to_string();
        run.redact_trainer = false;
        let full = build_run_share_snapshot(&run, Some(&turn_log));
        assert_eq!(full["account_id"], "123456789012");
        assert_eq!(full["run_mode"], "manual");
        assert_eq!(full["turn_log"]["turns"][0]["t"], 1);
        assert!(full["summary_metrics"].get("talent_level").is_none());
        assert!(full["summary_metrics"].get("deck_limit_breaks").is_none());

        let ind = sample_run("independent", false);
        assert_eq!(ind.run_mode, "independent");
        assert!(ind.r2_turns_prefix.is_none());
        let ind_snap = build_run_share_snapshot(&ind, None);
        assert_eq!(ind_snap["run_mode"], "independent");
        assert_eq!(ind_snap["turn_count"], 0);
    }

    #[test]
    fn anonymous_snapshots_strip_identity_from_nested_fields_without_editing_owner_data() {
        let mut run = sample_run("manual", true);
        run.share_scope = "full_replay".into();
        run.summary_metrics = json!({"player_label": "Private", "turns": 2});
        run.parents = json!([{"viewer_id": 123, "card_id": 42}]);
        let log = json!({"account_id": "123", "turns": [{"trainer_name": "Private", "t": 1}]});

        let shared = build_run_share_snapshot(&run, Some(&log));

        assert!(shared["account_id"].is_null());
        assert_eq!(shared["summary_metrics"], json!({"turns": 2}));
        assert_eq!(shared["parents"], json!([{"card_id": 42}]));
        assert_eq!(shared["turn_log"], json!({"turns": [{"t": 1}]}));

        run.redact_trainer = false;
        let named = build_run_share_snapshot(&run, Some(&log));
        assert_eq!(named["summary_metrics"]["player_label"], "Private");
        assert_eq!(named["turn_log"], log);
    }

    #[test]
    fn extracts_run_payload_from_versioned_jsonl_archive() {
        let target_id = Uuid::new_v4();
        let other_id = Uuid::new_v4();
        let jsonl = format!(
            "{}\n{}\n",
            serde_json::json!({"v": 1, "run_id": other_id, "payload": {"turns": [1]}}),
            serde_json::json!({"v": 1, "run_id": target_id, "payload": {"turns": [9, 10]}}),
        );

        let extracted = extract_run_from_archive_jsonl(&jsonl, target_id).unwrap();
        assert_eq!(extracted["turns"], serde_json::json!([9, 10]));
        assert!(extract_run_from_archive_jsonl(&jsonl, Uuid::nil()).is_none());
    }

    #[test]
    fn tt_player_volume_uses_global_and_jp_class_ratios() {
        // Class 6 Global: 40% retention -> keep_rank 4000 implies 10000 players
        assert_eq!(
            estimate_tt_class_players("global", 6, 0, 4000, 4001, Some(3900)),
            Some(10_000)
        );
        // Class 6 JP: 43% retention -> keep_rank 4300 implies 10000 players
        assert_eq!(
            estimate_tt_class_players("jp", 6, 0, 4300, 4301, None),
            Some(10_000)
        );
        // Class 5 Global: avg(3000/0.30, 7000/0.70) = 10000
        assert_eq!(
            estimate_tt_class_players("global", 5, 3000, 7000, 7001, None),
            Some(10_000)
        );
        // Floors estimate by observed rank when observed rank exceeds ratio estimate
        assert_eq!(
            estimate_tt_class_players("global", 6, 0, 100, 101, Some(900)),
            Some(900)
        );
    }

    #[tokio::test]
    async fn companion_session_management_routes_require_website_jwt() {
        use crate::handlers::test_support::{send, session_of, state_with, unreachable_db};
        use axum::http::StatusCode;

        let build_app = || {
            Router::new()
                .nest("/api/v4/companion", protected_router())
                .with_state(state_with(unreachable_db()))
        };

        let session_id = Uuid::nil();
        let endpoints = [
            ("POST", "/api/v4/companion/sessions"),
            ("GET", "/api/v4/companion/sessions"),
            ("DELETE", "/api/v4/companion/sessions"),
        ];
        let delete_one = format!("/api/v4/companion/sessions/{session_id}");

        for (method, uri) in endpoints
            .iter()
            .copied()
            .chain(std::iter::once(("DELETE", delete_one.as_str())))
        {
            let unauth = send(build_app(), method, uri, None, None).await;
            assert_eq!(unauth.status, StatusCode::UNAUTHORIZED);

            let api_key = send(
                build_app(),
                method,
                uri,
                Some(("X-API-Key", "uma_k_0123456789abcdef0123456789abcdef".into())),
                None,
            )
            .await;
            assert_eq!(api_key.status, StatusCode::UNAUTHORIZED);

            let companion_tok = send(
                build_app(),
                method,
                uri,
                Some((
                    "Authorization",
                    format!("Bearer {}", generate_companion_token()),
                )),
                None,
            )
            .await;
            assert_eq!(companion_tok.status, StatusCode::UNAUTHORIZED);
        }

        // Valid website JWT passes SessionUser extractor and hits validation before DB
        let jwt = session_of(Uuid::new_v4());
        let too_long_name = "x".repeat(129);
        let bad_req = send(
            build_app(),
            "POST",
            "/api/v4/companion/sessions",
            jwt,
            Some(serde_json::json!({ "device_name": too_long_name })),
        )
        .await;
        assert_eq!(bad_req.status, StatusCode::BAD_REQUEST);
    }

    async fn spawn_mock_r2_runs_server(
        objects: std::collections::HashMap<String, Vec<u8>>,
        deletes: std::sync::Arc<std::sync::Mutex<Vec<String>>>,
    ) -> (R2Client, tokio::task::JoinHandle<()>) {
        use axum::{
            extract::{Path as AxumPath, Query as AxumQuery, State as AxumState},
            http::StatusCode,
            routing::get,
        };
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};

        #[derive(Clone)]
        struct MockState {
            objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            deletes: Arc<Mutex<Vec<String>>>,
        }

        async fn list_bucket(
            AxumState(state): AxumState<MockState>,
            AxumQuery(params): AxumQuery<HashMap<String, String>>,
        ) -> String {
            let prefix = params.get("prefix").map(String::as_str).unwrap_or("");
            let objs = state.objects.lock().unwrap();
            let mut xml = String::from(
                r#"<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><IsTruncated>false</IsTruncated>"#,
            );
            for key in objs.keys().filter(|k| k.starts_with(prefix)) {
                xml.push_str(&format!("<Contents><Key>{key}</Key></Contents>"));
            }
            xml.push_str("</ListBucketResult>");
            xml
        }

        async fn get_obj(
            AxumState(state): AxumState<MockState>,
            AxumPath((_bucket, key)): AxumPath<(String, String)>,
        ) -> Result<Vec<u8>, StatusCode> {
            state
                .objects
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .ok_or(StatusCode::NOT_FOUND)
        }

        async fn delete_obj(
            AxumState(state): AxumState<MockState>,
            AxumPath((_bucket, key)): AxumPath<(String, String)>,
        ) -> StatusCode {
            state.deletes.lock().unwrap().push(key.clone());
            state.objects.lock().unwrap().remove(&key);
            StatusCode::NO_CONTENT
        }

        let state = MockState {
            objects: Arc::new(Mutex::new(objects)),
            deletes,
        };
        let app = Router::new()
            .route("/:bucket", get(list_bucket))
            .route("/:bucket/*key", get(get_obj).delete(delete_obj))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let handle = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let r2 = R2Client::with_config(r2::R2Config {
            endpoint: format!("http://{addr}"),
            host: addr.to_string(),
            access_key_id: "test".into(),
            secret_access_key: "test".into(),
            runs_bucket: "runs".into(),
            replays_bucket: "replays".into(),
            shares_bucket: "shares".into(),
            data_bucket: "data".into(),
            shares_public_url: "https://share.uma.moe".into(),
            data_public_url: "https://data.uma.moe".into(),
        });
        (r2, handle)
    }

    #[tokio::test]
    async fn fetch_run_turn_log_merges_zst_and_work_dir_strips_run_and_redacts() {
        let mut run = sample_run("manual", true);
        let prefix = format!("u/{}/runs/manual/2026-12/{}", run.account_id, run.run_id);
        let log_key = format!("{prefix}/log.json.zst");
        run.r2_prefix = Some(prefix.clone());
        run.r2_log_key = Some(log_key.clone());
        run.r2_turns_prefix = Some(format!("{prefix}/turns/"));

        let zst_doc = serde_json::json!({
            "v": 3,
            "run_id": run.run_id,
            "account_id": run.account_id,
            "region": run.region,
            "scenario_id": run.scenario_id,
            "run_mode": run.run_mode,
            "turn_count": 2,
            "turns": [
                {"turn": 1, "captured_at": "2026-12-30T10:00:00Z", "trainer_name": "Secret", "hp": 10},
                {"turn": 2, "captured_at": "2026-12-30T10:01:00Z", "hp": 20}
            ],
            "run": {"private_secret": "must_never_leak", "final_stats": {"speed": 1200}}
        });
        let zst_bytes =
            zstd::stream::encode_all(serde_json::to_vec(&zst_doc).unwrap().as_slice(), 4).unwrap();

        let mut objects = std::collections::HashMap::new();
        objects.insert(log_key.clone(), zst_bytes);
        let deletes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (r2, server) = spawn_mock_r2_runs_server(objects, deletes).await;

        let raw_payload = fetch_run_turn_log_from_r2(Some(&r2), None, &run)
            .await
            .unwrap()
            .unwrap();
        let mut share_payload = raw_payload.clone();
        let unredacted = raw_payload.into_value().unwrap();
        assert_eq!(unredacted["v"], 2);
        assert!(unredacted.get("run").is_none());
        assert_eq!(unredacted["turns"].as_array().unwrap().len(), 2);
        assert_eq!(unredacted["turns"][0]["trainer_name"], "Secret");

        share_payload
            .redact_with(run_privacy::redact_trainer)
            .unwrap();
        let redacted = share_payload.into_value().unwrap();
        assert!(redacted.get("run").is_none());
        assert!(redacted.get("account_id").is_none());
        assert!(redacted["turns"][0].get("trainer_name").is_none());

        let base = std::env::temp_dir().join(format!("run_logs_merge_{}", Uuid::new_v4()));
        std::fs::create_dir_all(base.join("runs/u/123456789012/runs/manual/2026-12")).unwrap();
        std::fs::write(base.join(".umapyon-work-dir"), b"").unwrap();
        std::fs::write(
            base.join("runs").join(format!("{prefix}.packing.jsonl")),
            concat!(
                r#"{"turn_doc":{"turn":2,"captured_at":"2026-12-30T10:02:00Z","hp":25}}"#,
                "\n",
            ),
        )
        .unwrap();
        std::fs::write(
            base.join("runs").join(format!("{prefix}.jsonl")),
            concat!(
                r#"{"turn_doc":{"turn":1,"captured_at":"2026-12-30T09:59:00Z","hp":999}}"#,
                "\n",
                r#"{"turn_doc":{"turn":3,"captured_at":"2026-12-30T10:03:00Z","hp":30}}"#,
                "\n",
                r#"{"turn_doc":{"turn":4,"captured_at":"2026-12"#,
            ),
        )
        .unwrap();
        let wd = work_dir::WorkDir::new(base.clone());

        let merged = fetch_run_turn_log_from_r2(Some(&r2), Some(&wd), &run)
            .await
            .unwrap()
            .unwrap()
            .into_value()
            .unwrap();
        assert_eq!(merged["v"], 2);
        assert!(merged.get("run").is_none());
        assert_eq!(merged["turn_count"], 3);
        assert_eq!(merged["turns"][0]["hp"], 10);
        assert_eq!(merged["turns"][1]["hp"], 25);
        assert_eq!(merged["turns"][2]["hp"], 30);

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn fetch_run_turn_log_merges_r2_turns_and_work_dir_when_r2_log_key_absent() {
        let mut run = sample_run("manual", false);
        let prefix = format!("u/{}/runs/manual/2026-12/{}", run.account_id, run.run_id);
        run.r2_prefix = Some(prefix.clone());
        run.r2_turns_prefix = Some(format!("{prefix}/turns/"));
        run.r2_log_key = None;

        let r2_turn_1 =
            r2::gzip_bytes(br#"{"turn":1,"captured_at":"2026-12-30T10:00:00Z","hp":10}"#).unwrap();
        let r2_turn_2 =
            r2::gzip_bytes(br#"{"turn":2,"captured_at":"2026-12-30T10:01:00Z","hp":20}"#).unwrap();
        let mut objects = std::collections::HashMap::new();
        objects.insert(format!("{prefix}/turns/001.json.gz"), r2_turn_1);
        objects.insert(format!("{prefix}/turns/002.json.gz"), r2_turn_2);
        let deletes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (r2, server) = spawn_mock_r2_runs_server(objects, deletes).await;

        let base = std::env::temp_dir().join(format!("run_logs_r2_turns_{}", Uuid::new_v4()));
        std::fs::create_dir_all(base.join("runs/u/123456789012/runs/manual/2026-12")).unwrap();
        std::fs::write(base.join(".umapyon-work-dir"), b"").unwrap();
        std::fs::write(
            base.join("runs").join(format!("{prefix}.jsonl")),
            concat!(
                r#"{"turn_doc":{"turn":2,"captured_at":"2026-12-30T10:01:00Z","hp":22}}"#,
                "\n",
                r#"{"turn_doc":{"turn":3,"captured_at":"2026-12-30T10:02:00Z","hp":33}}"#,
                "\n",
            ),
        )
        .unwrap();
        let wd = work_dir::WorkDir::new(base.clone());

        let merged = fetch_run_turn_log_from_r2(Some(&r2), Some(&wd), &run)
            .await
            .unwrap()
            .unwrap()
            .into_value()
            .unwrap();
        assert_eq!(merged["v"], 2);
        assert_eq!(merged["turn_count"], 3);
        assert_eq!(merged["turns"][0]["hp"], 10);
        assert_eq!(merged["turns"][1]["hp"], 22);
        assert_eq!(merged["turns"][2]["hp"], 33);

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn fetch_run_document_prefers_zst_then_work_dir_then_run_json_gz_and_independent_zst() {
        let mut run = sample_run("independent", false);
        let prefix = format!(
            "u/{}/runs/independent/2026-12/{}",
            run.account_id, run.run_id
        );
        let ind_zst_key = format!("{prefix}/log.json.zst");
        let run_gz_key = format!("{prefix}/run.json.gz");
        run.r2_prefix = Some(prefix.clone());
        run.r2_key = Some(ind_zst_key.clone());

        let ind_zst_doc = serde_json::json!({
            "v": 3,
            "run_id": run.run_id,
            "turns": [],
            "run": {"source": "log.json.zst", "parents": [{"card_id": 1001}]}
        });
        let run_gz_doc = serde_json::json!({"source": "run.json.gz"});

        let mut objects = std::collections::HashMap::new();
        objects.insert(
            ind_zst_key.clone(),
            zstd::stream::encode_all(serde_json::to_vec(&ind_zst_doc).unwrap().as_slice(), 4)
                .unwrap(),
        );
        objects.insert(
            run_gz_key.clone(),
            r2::gzip_bytes(&serde_json::to_vec(&run_gz_doc).unwrap()).unwrap(),
        );
        let deletes = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let (r2, server) = spawn_mock_r2_runs_server(objects, deletes.clone()).await;

        let base = std::env::temp_dir().join(format!("run_doc_priority_{}", Uuid::new_v4()));
        std::fs::create_dir_all(base.join("runs/u/123456789012/runs/independent/2026-12")).unwrap();
        std::fs::write(base.join(".umapyon-work-dir"), b"").unwrap();
        let jsonl_path = base.join("runs").join(format!("{prefix}.jsonl"));
        std::fs::write(
            &jsonl_path,
            concat!(
                r#"{"run_doc":{"source":"work_dir_1"}}"#,
                "\n",
                r#"{"run_doc":{"source":"work_dir_2"}}"#,
                "\n",
            ),
        )
        .unwrap();
        let wd = work_dir::WorkDir::new(base.clone());

        let from_zst = fetch_run_document(Some(&r2), Some(&wd), &run)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(from_zst["source"], "log.json.zst");

        let stripped_ind = fetch_run_turn_log_from_r2(Some(&r2), None, &run)
            .await
            .unwrap()
            .unwrap()
            .into_value()
            .unwrap();
        assert_eq!(stripped_ind["v"], 2);
        assert!(stripped_ind.get("run").is_none());
        assert_eq!(stripped_ind["turns"], serde_json::json!([]));

        run.r2_key = Some(run_gz_key.clone());
        let from_wd = fetch_run_document(Some(&r2), Some(&wd), &run)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(from_wd["source"], "work_dir_2");

        std::fs::remove_file(&jsonl_path).unwrap();
        let from_gz = fetch_run_document(Some(&r2), Some(&wd), &run)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(from_gz["source"], "run.json.gz");

        std::fs::write(&jsonl_path, r#"{"run_doc":{"source":"to_delete"}}"#).unwrap();
        let packing_path = base.join("runs").join(format!("{prefix}.packing.jsonl"));
        std::fs::write(&packing_path, r#"{"turn_doc":{"turn":1}}"#).unwrap();
        run.r2_key = Some(ind_zst_key.clone());
        delete_run_storage_files(Some(&r2), Some(&wd), &run).await;
        assert!(!jsonl_path.exists());
        assert!(!packing_path.exists());
        let recorded_deletes = deletes.lock().unwrap().clone();
        assert!(recorded_deletes.contains(&ind_zst_key));

        server.abort();
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn region_rollup_and_trainer_fans_reads_work_end_to_end() -> anyhow::Result<()> {
        use crate::handlers::test_support::{
            insert_user, send, session_of, state_with, TestSchema,
        };
        use axum::http::StatusCode;

        let schema = TestSchema::create().await?;
        let db = &schema.db;

        for sql in [
            include_str!("../../migrations/20260617000000_add_borrow_interaction_tracking.sql"),
            include_str!("../../migrations/20260627000000_add_borrow_interaction_keys.sql"),
            include_str!("../../migrations/20261202000001_add_companion_tables.sql"),
            include_str!(
                "../../migrations/20261202000002_training_runs_turn_folders_and_mode_separation.sql"
            ),
            include_str!("../../migrations/20261207000000_add_trainer_trainees.sql"),
            include_str!("../../migrations/20261207030000_add_inventory_source.sql"),
            include_str!("../../migrations/20261207040000_add_roster_region.sql"),
            include_str!("../../migrations/20261223000000_cm_win_rates.sql"),
            include_str!("../../migrations/20261223000001_trainee_upgrades.sql"),
            include_str!("../../migrations/20261223000004_cm_result_regions.sql"),
            include_str!("../../migrations/20261223000005_cm_mood_draws.sql"),
            include_str!(
                "../../migrations/20261223010001_companion_normalized_columns_and_indexes.sql"
            ),
            include_str!(
                "../../migrations/20261223010002_companion_rollups_and_derived_tables.sql"
            ),
            include_str!("../../migrations/20261231040000_drop_trainer_run_analytics_rollup.sql"),
            include_str!("../../migrations/20261231040000_drop_trainer_run_analytics_rollup.sql"),
            r#"
            CREATE TABLE IF NOT EXISTS trainer (
                account_id TEXT PRIMARY KEY,
                name TEXT NOT NULL DEFAULT '',
                follower_num INT,
                fans BIGINT,
                best_team_class INT,
                team_class INT,
                team_evaluation_point BIGINT,
                leader_chara_dress_id INT,
                rank_score BIGINT,
                release_num_info JSONB,
                trophy_num_info JSONB,
                team_stadium_user JSONB,
                own_follow_num INT,
                enable_circle_scout INT,
                comment TEXT
            );
            CREATE TABLE IF NOT EXISTS viewer_suspicion_scores (
                viewer_id BIGINT PRIMARY KEY,
                suspicion_score DOUBLE PRECISION
            );
            CREATE TABLE IF NOT EXISTS inheritance (
                inheritance_id SERIAL PRIMARY KEY,
                account_id TEXT,
                main_parent_id INT,
                parent_left_id INT,
                parent_right_id INT,
                parent_rank INT,
                parent_rarity INT,
                blue_sparks INT[],
                pink_sparks INT[],
                green_sparks INT[],
                white_sparks INT[],
                win_count INT,
                white_count INT,
                main_blue_factors INT,
                main_pink_factors INT,
                main_green_factors INT,
                main_white_factors INT[],
                main_white_count INT,
                left_blue_factors INT,
                left_pink_factors INT,
                left_green_factors INT,
                left_white_factors INT[],
                left_white_count INT,
                right_blue_factors INT,
                right_pink_factors INT,
                right_green_factors INT,
                right_white_factors INT[],
                right_white_count INT,
                main_win_saddles INT[],
                left_win_saddles INT[],
                right_win_saddles INT[],
                race_results INT[],
                blue_stars_sum INT,
                pink_stars_sum INT,
                green_stars_sum INT,
                white_stars_sum INT,
                scenario_id INT,
                extended_factors INT[]
            );
            CREATE TABLE IF NOT EXISTS support_card (
                account_id TEXT,
                support_card_id INT,
                limit_break_count INT,
                experience INT
            );
            CREATE TABLE IF NOT EXISTS team_stadium (
                id INT,
                trainer_id TEXT,
                distance_type INT,
                member_id INT,
                trained_chara_id INT,
                running_style INT,
                card_id BIGINT,
                speed INT,
                power INT,
                stamina INT,
                wiz INT,
                guts INT,
                fans INT,
                rank_score BIGINT,
                skills INT[],
                creation_time TIMESTAMP,
                scenario_id INT,
                factors INT[],
                support_cards INT[],
                proper_ground_turf INT,
                proper_ground_dirt INT,
                proper_running_style_nige INT,
                proper_running_style_senko INT,
                proper_running_style_sashi INT,
                proper_running_style_oikomi INT,
                proper_distance_short INT,
                proper_distance_mile INT,
                proper_distance_middle INT,
                proper_distance_long INT,
                rarity INT,
                talent_level INT,
                team_rating INT
            );
            "#,
        ] {
            sqlx::raw_sql(sql).execute(db).await?;
        }

        let owner_user_id = insert_user(db, "owner").await?;
        let viewer_user_id = insert_user(db, "viewer").await?;
        let account = "999888777111";

        sqlx::query(
            "INSERT INTO companion_sessions (user_id, token_prefix, token_hash, scopes, last_used_at)
             VALUES ($1, 'umamoe_t', $2, ARRAY[$3], NOW())",
        )
        .bind(viewer_user_id)
        .bind("ab".repeat(32))
        .bind(crate::middleware::companion_session::SCOPE_INGEST)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO linked_accounts (user_id, account_id, verification_status)
             VALUES ($1, $2, 'verified')",
        )
        .bind(owner_user_id)
        .bind(account)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO user_privacy_settings (account_id, profile_hidden, hidden_sections)
             VALUES ($1, FALSE, ARRAY['circle', 'fan_history', 'veterans', 'cm_results', 'achievements', 'loh_results'])",
        )
        .bind(account)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO trainer (account_id, name, fans) VALUES ($1, 'RegionTester', 987654321)",
        )
        .bind(account)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO trainer_economy_balances (account_id, region, carats_free, monies, fans)
             VALUES ($1, 'global', 1500, 25000, 111)",
        )
        .bind(account)
        .execute(db)
        .await?;

        sqlx::query(
            "INSERT INTO trainer_run_region_rollup (
                account_id, region, scenario_id, run_mode,
                run_count, best_rank_score, rank_score_sum, total_sparks_3star,
                luck_score_sum, luck_score_count, last_run_at
             ) VALUES
             ($1, 'global', 1, 'manual', 2, 18000, 34000, 3, 1.5, 2, TIMESTAMPTZ '2026-12-20T10:00:00Z'),
             ($1, 'jp', 1, 'manual', 3, 21000, 57000, 4, 2.5, 2, TIMESTAMPTZ '2026-12-22T12:00:00Z'),
             ($1, 'jp', 2, 'independent', 4, 15000, 52000, 1, 0.0, 0, TIMESTAMPTZ '2026-12-23T14:00:00Z')",
        )
        .bind(account)
        .execute(db)
        .await?;

        let app = Router::new()
            .nest("/api/v4/companion", protected_router())
            .nest("/api/v4/user/profile", crate::handlers::profile::router())
            .with_state(state_with(db.clone()));

        let analytics = send(
            app.clone(),
            "GET",
            &format!("/api/v4/companion/analytics/{account}"),
            session_of(owner_user_id),
            None,
        )
        .await;
        assert_eq!(analytics.status, StatusCode::OK);
        assert_eq!(analytics.body["manual"][0]["scenario_id"], 1);
        assert_eq!(analytics.body["manual"][0]["run_count"], 5);
        assert_eq!(analytics.body["manual"][0]["best_rank_score"], 21000);
        assert_eq!(analytics.body["manual"][0]["total_sparks_3star"], 7);
        assert_eq!(analytics.body["manual"][0]["avg_luck_score"], 1.0);
        assert_eq!(analytics.body["independent"][0]["scenario_id"], 2);
        assert_eq!(analytics.body["independent"][0]["run_count"], 4);

        let economy = send(
            app.clone(),
            "GET",
            &format!("/api/v4/companion/economy/{account}?region=global"),
            session_of(owner_user_id),
            None,
        )
        .await;
        assert_eq!(economy.status, StatusCode::OK);
        assert_eq!(economy.body["balances"]["carats_free"], 1500);
        assert_eq!(economy.body["balances"]["fans"], 987654321);

        let exported = send(
            app.clone(),
            "GET",
            &format!("/api/v4/companion/export/{account}"),
            session_of(owner_user_id),
            None,
        )
        .await;
        assert_eq!(exported.status, StatusCode::OK);
        assert_eq!(
            exported.body["analytics_rollup"].as_array().unwrap().len(),
            2
        );
        assert_eq!(exported.body["analytics_rollup"][0]["run_count"], 5);
        assert_eq!(
            exported.body["analytics_rollup"][0]["total_sparks_3star"],
            7
        );

        let profile = send(
            app.clone(),
            "GET",
            &format!("/api/v4/user/profile/{account}"),
            session_of(viewer_user_id),
            None,
        )
        .await;
        assert_eq!(profile.status, StatusCode::OK);
        assert_eq!(profile.body["companion_summary"]["manual_runs"], 5);
        assert_eq!(profile.body["companion_summary"]["independent_runs"], 4);
        assert_eq!(
            profile.body["companion_summary"]["best_manual_rank_score"],
            21000
        );
        assert_eq!(profile.body["companion_summary"]["total_sparks_3star"], 8);

        let deleted = send(
            app,
            "DELETE",
            &format!("/api/v4/companion/data/{account}"),
            session_of(owner_user_id),
            None,
        )
        .await;
        assert_eq!(deleted.status, StatusCode::OK);

        schema.drop().await?;
        Ok(())
    }
}
