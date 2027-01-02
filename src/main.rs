use axum::{
    http::StatusCode,
    response::{IntoResponse, Json},
    routing::{get, post},
    Router,
};
use sqlx::{pool::PoolConnection, PgPool, Postgres};
use std::net::{IpAddr, SocketAddr};
use tower::ServiceBuilder;
use tower_http::{cors::CorsLayer, trace::TraceLayer};
use tracing::{error, info, warn, Level};
use tracing_subscriber::EnvFilter;

mod auth;
mod borrow_key;
mod cache;
mod cheat_analysis;
mod club_rank;
mod database;
mod database_maintenance;
mod errors;
mod extended_factors;
mod fan_readings;
mod handlers;
mod middleware;
mod models;
mod name_search;
mod notify;
pub mod r2;
mod recommendations;
mod redis_store;
mod shadow_data;
mod uma_archive;

use handlers::{
    affinity, auth as auth_handlers, borrow, carat_planner, career_plans, circles, companion, docs,
    partner, profile, race_schedules, rankings, recommendations as recommendations_handler, search,
    shame, sharing, stats, tasks, version,
};
use notify::TaskNotifier;

#[derive(Clone)]
pub struct AppState {
    pub db: PgPool,
    pub search_client: reqwest::Client,
    pub search_url: String,
    pub oauth_redirect_base: String,
    pub task_notifier: TaskNotifier,
    pub redis_store: Option<redis_store::RedisStore>,
    pub user_writes_disabled: bool,
    pub simulator: Option<std::sync::Arc<handlers::simulator::Simulator>>,
    pub r2: Option<std::sync::Arc<r2::R2Client>>,
    pub work_dir: Option<std::sync::Arc<handlers::companion::work_dir::WorkDir>>,
}

pub(crate) const HEAVY_DATABASE_MAINTENANCE_LOCK: &str = "database_heavy_maintenance";
const RANKING_ARCHIVE_LOCK: &str = "database_ranking_archive";

async fn log_database_write_state(pool: &PgPool, require_writable: bool) -> anyhow::Result<()> {
    let (in_recovery, transaction_read_only, current_user, current_database) =
        sqlx::query_as::<_, (bool, String, String, String)>(
            "SELECT pg_is_in_recovery(), current_setting('transaction_read_only'), current_user, current_database()",
        )
        .fetch_one(pool)
        .await?;

    let is_read_only = in_recovery || transaction_read_only.eq_ignore_ascii_case("on");
    if is_read_only {
        warn!(
            "Database connection is read-only: database={}, user={}, pg_is_in_recovery={}, transaction_read_only={}",
            current_database, current_user, in_recovery, transaction_read_only
        );
        if require_writable {
            anyhow::bail!("REQUIRE_WRITABLE_DATABASE=true but PostgreSQL connection is read-only");
        }
    } else {
        info!(
            "Database connection is writable: database={}, user={}, pg_is_in_recovery={}, transaction_read_only={}",
            current_database, current_user, in_recovery, transaction_read_only
        );
    }

    Ok(())
}

fn default_search_service_url() -> String {
    if std::path::Path::new("/.dockerenv").exists() {
        "http://umamoe-search:3202".to_string()
    } else {
        "http://127.0.0.1:3002".to_string()
    }
}

fn env_flag(name: &str) -> bool {
    std::env::var(name)
        .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
        .unwrap_or(false)
}

fn env_u64(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(default)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BackfillTarget {
    All,
    Races,
    Careers,
    Compaction,
    Verify,
}

#[derive(Debug, PartialEq, Eq)]
enum CliCommand {
    Serve,
    TrainRaceDictionary {
        sample_limit: Option<i64>,
    },
    BackfillCompanionHelp,
    BackfillCompanion {
        target: BackfillTarget,
        reset: bool,
        wait_compaction: bool,
        verify: bool,
        allow_missing_turns: bool,
        recover_zombie_tasks: bool,
        stale_task_hours: u64,
        poll_secs: u64,
        batch_size: Option<i64>,
    },
}

const BACKFILL_CLI_USAGE: &str = "\
Usage: umamoe-backend backfill-companion <all|races|careers|compaction|verify> [OPTIONS]

Targets:
  all                 Run races backfill, careers backfill, and career compaction
  races               Backfill races and race_setups (re-packs dictionary-less setups with --reset)
  careers             Backfill careers and career_checks from training_runs, and retry rows that failed before
  compaction          Queue legacy file_format = 0 careers for umamoe-ingest log.json.zst compaction
  verify              Run full parity verification across legacy and new companion tables

Options:
  --reset                  Reset storage_copy_state cursor (and compaction failures on compaction target)
  --wait-compaction        Pace compaction batches and poll until all eligible careers finish or fail
  --verify                 Run full parity verification after backfill (exits non-zero on mismatch)
  --allow-missing-turns    Treat career_compaction missing_turns failures as acknowledged during verify
  --recover-zombie-tasks   Mark stale processing tasks older than --stale-task-hours as failed (#62)
  --stale-task-hours <N>   Age threshold in hours for zombie task recovery (default: 24)
  --poll-secs <N>          Polling interval in seconds for --wait-compaction (default: 5)
  --batch-size <N>         Override batch size for backfill queries
  -h, --help               Show this help message";

fn parse_cli_command(args: &[String]) -> anyhow::Result<CliCommand> {
    match args.get(1).map(String::as_str) {
        Some("train-race-dictionary") => {
            let mut sample_limit = None;
            let mut idx = 2;
            while idx < args.len() {
                match args[idx].as_str() {
                    "--samples" => {
                        let raw = args.get(idx + 1).ok_or_else(|| {
                            anyhow::anyhow!("--samples requires a numeric argument")
                        })?;
                        let parsed = raw
                            .parse::<i64>()
                            .map_err(|_| anyhow::anyhow!("invalid --samples value: {raw}"))?;
                        sample_limit = Some(parsed);
                        idx += 2;
                    }
                    other => anyhow::bail!("unknown argument for train-race-dictionary: {other}"),
                }
            }
            Ok(CliCommand::TrainRaceDictionary { sample_limit })
        }
        Some("backfill-companion") => {
            let mut target: Option<BackfillTarget> = None;
            let mut reset = false;
            let mut wait_compaction = false;
            let mut verify = false;
            let mut allow_missing_turns = false;
            let mut recover_zombie_tasks = false;
            let mut stale_task_hours: u64 = 24;
            let mut poll_secs: u64 = 5;
            let mut batch_size: Option<i64> = None;

            let mut idx = 2;
            while idx < args.len() {
                match args[idx].as_str() {
                    "-h" | "--help" => return Ok(CliCommand::BackfillCompanionHelp),
                    "all" => {
                        if target.is_some() {
                            anyhow::bail!("duplicate target for backfill-companion: all");
                        }
                        target = Some(BackfillTarget::All);
                        idx += 1;
                    }
                    "races" => {
                        if target.is_some() {
                            anyhow::bail!("duplicate target for backfill-companion: races");
                        }
                        target = Some(BackfillTarget::Races);
                        idx += 1;
                    }
                    "careers" => {
                        if target.is_some() {
                            anyhow::bail!("duplicate target for backfill-companion: careers");
                        }
                        target = Some(BackfillTarget::Careers);
                        idx += 1;
                    }
                    "compaction" => {
                        if target.is_some() {
                            anyhow::bail!("duplicate target for backfill-companion: compaction");
                        }
                        target = Some(BackfillTarget::Compaction);
                        idx += 1;
                    }
                    "verify" => {
                        if target.is_some() {
                            anyhow::bail!("duplicate target for backfill-companion: verify");
                        }
                        target = Some(BackfillTarget::Verify);
                        idx += 1;
                    }
                    "--reset" => {
                        reset = true;
                        idx += 1;
                    }
                    "--wait-compaction" => {
                        wait_compaction = true;
                        idx += 1;
                    }
                    "--verify" => {
                        verify = true;
                        idx += 1;
                    }
                    "--allow-missing-turns" => {
                        allow_missing_turns = true;
                        idx += 1;
                    }
                    "--recover-zombie-tasks" => {
                        recover_zombie_tasks = true;
                        idx += 1;
                    }
                    "--stale-task-hours" => {
                        let raw = args.get(idx + 1).ok_or_else(|| {
                            anyhow::anyhow!("--stale-task-hours requires a numeric argument")
                        })?;
                        let parsed =
                            raw.parse::<u64>().ok().filter(|&v| v > 0).ok_or_else(|| {
                                anyhow::anyhow!("invalid --stale-task-hours value: {raw}")
                            })?;
                        stale_task_hours = parsed;
                        idx += 2;
                    }
                    "--poll-secs" => {
                        let raw = args.get(idx + 1).ok_or_else(|| {
                            anyhow::anyhow!("--poll-secs requires a numeric argument")
                        })?;
                        let parsed =
                            raw.parse::<u64>().ok().filter(|&v| v > 0).ok_or_else(|| {
                                anyhow::anyhow!("invalid --poll-secs value: {raw}")
                            })?;
                        poll_secs = parsed;
                        idx += 2;
                    }
                    "--batch-size" => {
                        let raw = args.get(idx + 1).ok_or_else(|| {
                            anyhow::anyhow!("--batch-size requires a numeric argument")
                        })?;
                        let parsed =
                            raw.parse::<i64>().ok().filter(|&v| v > 0).ok_or_else(|| {
                                anyhow::anyhow!("invalid --batch-size value: {raw}")
                            })?;
                        batch_size = Some(parsed);
                        idx += 2;
                    }
                    other => anyhow::bail!(
                        "unknown argument for backfill-companion: {other}\n\n{BACKFILL_CLI_USAGE}"
                    ),
                }
            }

            let target = target.ok_or_else(|| {
                anyhow::anyhow!("missing target for backfill-companion\n\n{BACKFILL_CLI_USAGE}")
            })?;

            Ok(CliCommand::BackfillCompanion {
                target,
                reset,
                wait_compaction,
                verify,
                allow_missing_turns,
                recover_zombie_tasks,
                stale_task_hours,
                poll_secs,
                batch_size,
            })
        }
        _ => Ok(CliCommand::Serve),
    }
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let cli_command = parse_cli_command(&args)?;

    // Initialize tracing - production uses WARN/ERROR only, development uses INFO
    let is_development = std::env::var("DEBUG_MODE").unwrap_or_default() == "true";

    if is_development {
        tracing_subscriber::fmt()
            .with_max_level(Level::INFO)
            .with_env_filter(EnvFilter::new(
                "honsemoe_backend_v2=info,honsemoe_backend=info,sqlx=info,info",
            ))
            .init();
        info!("🔧 Development mode: INFO logging enabled with SQL query logging");
    } else {
        tracing_subscriber::fmt()
            .with_max_level(Level::WARN)
            .with_env_filter(EnvFilter::new(
                "honsemoe_backend_v2=warn,honsemoe_backend=warn,sqlx=warn,warn",
            ))
            .init();
    }

    // Load environment variables
    dotenvy::dotenv().ok();

    match cli_command {
        CliCommand::BackfillCompanionHelp => {
            println!("{BACKFILL_CLI_USAGE}");
            return Ok(());
        }
        CliCommand::TrainRaceDictionary { sample_limit } => {
            let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
            let pool = database::create_pool(&database_url)
                .await
                .expect("Failed to connect to PostgreSQL");
            log_database_write_state(&pool, true).await?;
            match handlers::companion::race_storage::train_race_dictionary(&pool, sample_limit)
                .await?
            {
                Some((dictionary_id, samples, bytes)) => {
                    println!(
                        "Stored race_dictionaries dictionary_id={dictionary_id} from {samples} setups ({bytes} bytes)"
                    );
                }
                None => {
                    println!("No setup_json samples found in race_replays; dictionary not created");
                }
            }
            return Ok(());
        }
        CliCommand::BackfillCompanion {
            target,
            reset,
            wait_compaction,
            verify,
            allow_missing_turns,
            recover_zombie_tasks,
            stale_task_hours,
            poll_secs,
            batch_size,
        } => {
            let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");
            let pool = database::create_pool(&database_url)
                .await
                .expect("Failed to connect to PostgreSQL");
            let needs_write = target != BackfillTarget::Verify || recover_zombie_tasks;
            log_database_write_state(&pool, needs_write).await?;

            if recover_zombie_tasks {
                let recovered =
                    database_maintenance::recover_zombie_processing_tasks(&pool, stale_task_hours)
                        .await?;
                println!(
                    "zombie tasks recovery: marked {recovered} stale processing task(s) (>{stale_task_hours}h) as failed"
                );
            }

            let r2 = r2::R2Client::from_env();
            let work_dir = handlers::companion::work_dir::WorkDir::from_env();

            match target {
                BackfillTarget::All => {
                    companion::race_backfill::run_to_completion(
                        &pool,
                        r2.as_ref(),
                        work_dir.as_ref(),
                        batch_size,
                        reset,
                    )
                    .await?;
                    companion::career_backfill::run_copy_to_completion(&pool, batch_size, reset)
                        .await?;
                    companion::career_backfill::run_compaction_to_completion(
                        &pool,
                        batch_size,
                        reset,
                        wait_compaction,
                        std::time::Duration::from_secs(poll_secs),
                    )
                    .await?;
                }
                BackfillTarget::Races => {
                    companion::race_backfill::run_to_completion(
                        &pool,
                        r2.as_ref(),
                        work_dir.as_ref(),
                        batch_size,
                        reset,
                    )
                    .await?;
                }
                BackfillTarget::Careers => {
                    companion::career_backfill::run_copy_to_completion(&pool, batch_size, reset)
                        .await?;
                }
                BackfillTarget::Compaction => {
                    companion::career_backfill::run_compaction_to_completion(
                        &pool,
                        batch_size,
                        reset,
                        wait_compaction,
                        std::time::Duration::from_secs(poll_secs),
                    )
                    .await?;
                }
                BackfillTarget::Verify => {}
            }

            if verify || target == BackfillTarget::Verify {
                let report = companion::career_backfill::verify_companion_parity(&pool).await?;
                println!("{}", report.format_report(allow_missing_turns));
                if report.has_unexpected_mismatches(allow_missing_turns) {
                    anyhow::bail!("companion backfill parity verification failed");
                }
            }

            return Ok(());
        }
        CliCommand::Serve => {}
    }

    let simulator = Some(std::sync::Arc::new(
        handlers::simulator::Simulator::fromEnv()?,
    ));

    // Database connection
    let database_url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set");

    let pool = database::create_pool(&database_url)
        .await
        .expect("Failed to connect to PostgreSQL");
    let require_writable_database = std::env::var("REQUIRE_WRITABLE_DATABASE")
        .map(|v| v.to_lowercase() == "true" || v == "1")
        .unwrap_or(false);
    log_database_write_state(&pool, require_writable_database).await?;

    let user_writes_disabled = env_flag("USER_WRITES_DISABLED") || env_flag("BETA_READ_ONLY");
    if user_writes_disabled {
        warn!(
            "🔒 User writes are disabled: auth mutations, task creation, bookmarks, profile settings, daily stats, and request usage writes will be rejected or skipped"
        );
    }

    // Run migrations with better error handling (can be disabled via env var)
    let skip_migrations = std::env::var("SKIP_MIGRATIONS")
        .map(|v| v.to_lowercase() == "true" || v == "1")
        .unwrap_or(false);
    let ignore_migration_version_mismatch = std::env::var("IGNORE_MIGRATION_VERSION_MISMATCH")
        .map(|v| v.to_lowercase() == "true" || v == "1")
        .unwrap_or(false);
    if skip_migrations {
        warn!("⚠️ Skipping migrations due to SKIP_MIGRATIONS=true");
    } else {
        warn!("🔄 Running database migrations...");

        let migrator = sqlx::migrate!("./migrations");

        baseline_migrations_from_env(&pool, &migrator).await?;

        // Determine which migrations are already applied so we can log only the new ones.
        let applied: std::collections::HashSet<i64> =
            sqlx::query_scalar("SELECT version FROM _sqlx_migrations WHERE success = true")
                .fetch_all(&pool)
                .await
                .unwrap_or_default()
                .into_iter()
                .collect();

        let pending: Vec<_> = migrator
            .migrations
            .iter()
            .filter(|m| !applied.contains(&m.version))
            .collect();

        if pending.is_empty() {
            warn!("✅ All migrations already applied, nothing to do");
        } else {
            warn!("📋 {} migration(s) pending:", pending.len());
            for m in &pending {
                warn!("   ▶ {} — {}", m.version, m.description);
            }

            // Heartbeat task: polls _sqlx_migrations every few seconds so we
            // can log which migration just completed and how long the
            // currently-running one has been going. sqlx::Migrator::run
            // applies them sequentially in pending order, so we can derive
            // "currently running" as the first not-yet-applied pending one.
            let pending_for_watch: Vec<(i64, String)> = pending
                .iter()
                .map(|m| (m.version, m.description.to_string()))
                .collect();
            let pool_watch = pool.clone();
            let watch_handle = tokio::spawn(async move {
                let overall_start = std::time::Instant::now();
                let mut step_start = std::time::Instant::now();
                let mut current_idx: usize = 0;
                if let Some((v, d)) = pending_for_watch.first() {
                    warn!("   ▶ applying {} — {} ...", v, d);
                }
                let mut tick = tokio::time::interval(tokio::time::Duration::from_secs(5));
                tick.tick().await; // discard immediate first tick
                loop {
                    tick.tick().await;
                    let applied_now: std::collections::HashSet<i64> = sqlx::query_scalar(
                        "SELECT version FROM _sqlx_migrations WHERE success = true",
                    )
                    .fetch_all(&pool_watch)
                    .await
                    .unwrap_or_default()
                    .into_iter()
                    .collect();

                    // Advance past any completions we missed since last tick.
                    while current_idx < pending_for_watch.len()
                        && applied_now.contains(&pending_for_watch[current_idx].0)
                    {
                        let (v, d) = &pending_for_watch[current_idx];
                        warn!(
                            "   ✅ {} — {} done in {:.1}s",
                            v,
                            d,
                            step_start.elapsed().as_secs_f64()
                        );
                        current_idx += 1;
                        step_start = std::time::Instant::now();
                        if let Some((nv, nd)) = pending_for_watch.get(current_idx) {
                            warn!("   ▶ applying {} — {} ...", nv, nd);
                        }
                    }

                    if current_idx >= pending_for_watch.len() {
                        break;
                    }

                    let (v, d) = &pending_for_watch[current_idx];
                    warn!(
                        "   ⏳ {} — {} still running ({:.0}s, {:.0}s total)",
                        v,
                        d,
                        step_start.elapsed().as_secs_f64(),
                        overall_start.elapsed().as_secs_f64()
                    );
                }
            });

            let run_result = migrator.run(&pool).await;
            // Give the watcher one more tick to flush final completion lines,
            // then stop it regardless of outcome.
            tokio::time::sleep(tokio::time::Duration::from_millis(200)).await;
            watch_handle.abort();

            match run_result {
                Ok(_) => warn!("✅ Migrations completed successfully"),
                Err(sqlx::migrate::MigrateError::VersionMismatch(version)) => {
                    if ignore_migration_version_mismatch && pending.is_empty() {
                        warn!(
                            "⚠️  Ignoring migration version mismatch for version {}",
                            version
                        );
                        warn!(
                            "Database migration history differs from this checkout, but startup will continue"
                        );
                    } else if ignore_migration_version_mismatch {
                        error!(
                            "⚠️  Migration version mismatch for version {} prevented {} pending migration(s) from running",
                            version,
                            pending.len()
                        );
                        error!(
                            "Refusing to continue because the application expects schema from pending migrations"
                        );
                        error!(
                            "Fix the migration mismatch or explicitly baseline the already-applied migrations before restarting"
                        );
                        return Err(anyhow::anyhow!(
                            "Migration version mismatch blocked pending migrations"
                        ));
                    } else {
                        error!("⚠️  Migration version mismatch: {}", version);
                        error!("Database has different migration state than expected");
                        error!("Set IGNORE_MIGRATION_VERSION_MISMATCH=true to continue startup when this is intentional");
                        error!("Consider resetting migrations: DROP TABLE _sqlx_migrations;");
                        return Err(anyhow::anyhow!("Migration version mismatch"));
                    }
                }
                Err(e) => {
                    error!("❌ Failed to run migrations: {}", e);
                    error!("Migration error details: {:?}", e);
                    return Err(anyhow::anyhow!("Migration failed: {}", e));
                }
            }
        }
    }

    // Initialise JWT secret (optional — auth endpoints won't work without it)
    match std::env::var("JWT_SECRET") {
        Ok(secret) => {
            auth::init(secret);
            info!("🔑 JWT authentication configured");
        }
        Err(_) if is_development => {
            auth::init("dev-insecure-secret-change-me".to_string());
            warn!("⚠️ JWT_SECRET not set — using insecure default for development");
        }
        Err(_) => {
            warn!("⚠️ JWT_SECRET not set — auth endpoints will be unavailable");
        }
    }

    // Hash any remaining plaintext emails (one-time backfill, idempotent)
    if user_writes_disabled {
        warn!("🔒 Skipping email hash backfill because user writes are disabled");
    } else {
        backfill_email_hashes(&pool).await;
    }

    let search_url =
        std::env::var("SEARCH_SERVICE_URL").unwrap_or_else(|_| default_search_service_url());
    info!("Search service URL: {}", search_url);

    let search_client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(30))
        .build()
        .expect("failed to build reqwest client");

    let oauth_redirect_base = std::env::var("OAUTH_REDIRECT_BASE_URL")
        .unwrap_or_else(|_| "http://127.0.0.1:3001".to_string());
    info!("OAuth redirect base URL: {}", oauth_redirect_base);

    let redis_store = match redis_store::RedisStore::from_env() {
        Ok(Some(store)) => {
            info!("Redis token/cache store configured");
            Some(store)
        }
        Ok(None) => {
            warn!("REDIS_URL not set; browser proofs will use local JWT fallback only");
            None
        }
        Err(error) => {
            warn!("Redis token/cache store disabled: {}", error);
            None
        }
    };

    // Postgres LISTEN/NOTIFY dispatcher used by the partner-lookup SSE
    // endpoint. The trigger that emits these notifications is created in the
    // `add_partner_inheritance` migration.
    let task_notifier = TaskNotifier::new();
    notify::spawn_listener(database_url.clone(), task_notifier.clone());

    let r2 = match r2::R2Client::from_env() {
        Some(client) => {
            info!(
                "Cloudflare R2 storage configured (runs={}, replays={}, shares={})",
                client.config.runs_bucket,
                client.config.replays_bucket,
                client.config.shares_bucket
            );
            Some(std::sync::Arc::new(client))
        }
        None => {
            warn!("R2 credentials not configured; companion R2 endpoints will return 503");
            None
        }
    };

    let work_dir = handlers::companion::work_dir::WorkDir::from_env().map(std::sync::Arc::new);

    let state = AppState {
        db: pool.clone(),
        search_client,
        search_url,
        oauth_redirect_base,
        task_notifier,
        redis_store,
        user_writes_disabled,
        simulator,
        r2,
        work_dir,
    };

    companion::load_run_policy()?;
    let db_background_jobs_disabled = skip_migrations
        || env_flag("DISABLE_DB_BACKGROUND_JOBS")
        || env_flag("DISABLE_DB_MAINTENANCE_TASKS");
    let companion_workers_enabled = !user_writes_disabled
        && (!db_background_jobs_disabled || env_flag("ENABLE_COMPANION_BACKGROUND_WORKERS"));
    if companion_workers_enabled {
        tokio::spawn(companion::process_cm_uploads(state.clone()));
        tokio::spawn(companion::process_replay_overviews(state.clone()));
        tokio::spawn(companion::process_career_races(state.clone()));
        tokio::spawn(companion::check_runs(state.clone()));
        tokio::spawn(companion::abandon_stale_runs(pool.clone()));
        tokio::spawn(companion::backfill_races(state.clone()));
        tokio::spawn(companion::backfill_careers(state.clone()));
        tokio::spawn(companion::backfill_career_compaction(state.clone()));
    }
    if user_writes_disabled || db_background_jobs_disabled {
        warn!(
            "Skipping DB-writing background jobs (user_writes_disabled={}, skip_or_disabled={}, companion_workers={})",
            user_writes_disabled, db_background_jobs_disabled, companion_workers_enabled
        );
    } else {
        // Start background task to refresh materialized views every hour
        tokio::spawn(refresh_stats_task(pool.clone()));

        // Start background task to refresh circle live ranks every 5 minutes
        tokio::spawn(refresh_circle_ranks_task(pool.clone()));

        // Start background task to refresh user fan rankings every hour
        tokio::spawn(refresh_user_rankings_task(pool.clone()));

        // Start background task to ensure daily stats entries exist
        tokio::spawn(ensure_daily_stats_task(pool.clone()));

        // Start background task to clear stale live_points/live_rank every hour
        tokio::spawn(clear_stale_live_task(pool.clone()));

        // Keep high-volume operational history and processed fan snapshots bounded.
        tokio::spawn(database_maintenance::run_retention_task(pool.clone()));
    }

    // Start background task to clean up expired cache entries every 10 minutes
    tokio::spawn(cache_cleanup_task());

    if !user_writes_disabled {
        // Write queued API key usage counters in batches.
        tokio::spawn(middleware::api_key::run_usage_flush_task(pool.clone()));
    }

    if !(user_writes_disabled || db_background_jobs_disabled) {
        // Start background task to clean up short-lived borrow anti-spam buckets
        tokio::spawn(cleanup_borrow_interaction_buckets_v2_task(pool.clone()));

        // Run the hourly analysis away from the HTTP workers.
        spawn_cheat_analysis_worker(refresh_cheat_analysis_task(pool.clone()))?;
    }

    let bookmark_hash_backfill_disabled =
        skip_migrations || env_flag("DISABLE_BOOKMARK_HASH_BACKFILL");
    if bookmark_hash_backfill_disabled {
        warn!(
            "Skipping bookmark hash backfill (skip_migrations={}, disabled_by_env={})",
            skip_migrations,
            env_flag("DISABLE_BOOKMARK_HASH_BACKFILL")
        );
    } else {
        // This is a resumable schema-repair job, not a user write. It is safe to run on beta.
        tokio::spawn(backfill_bookmark_hashes_task(pool.clone()));
    }

    let internal_api_host = std::env::var("INTERNAL_API_HOST")
        .or_else(|_| std::env::var("BROWSER_PROOF_INTERNAL_HOST"))
        .unwrap_or_else(|_| "0.0.0.0".to_string());
    let internal_api_port = std::env::var("INTERNAL_API_PORT")
        .or_else(|_| std::env::var("BROWSER_PROOF_INTERNAL_PORT"))
        .unwrap_or_else(|_| "3201".to_string())
        .parse::<u16>()
        .expect("INTERNAL_API_PORT must be a valid number");
    spawn_internal_api_server(state.clone(), internal_api_host, internal_api_port).await?;

    // Configure CORS - more permissive for development, strict for production
    let is_development = std::env::var("DEBUG_MODE").unwrap_or_default() == "true";

    let cors = if is_development {
        info!("🔓 Development mode: Using permissive CORS with credentials");
        let dev_origins: Vec<_> = std::env::var("ALLOWED_ORIGINS")
            .unwrap_or_else(|_| "http://localhost:4200,http://localhost:3000".to_string())
            .split(',')
            .filter_map(|o| o.trim().parse().ok())
            .collect();
        CorsLayer::new()
            .allow_origin(dev_origins)
            .allow_credentials(true)
    } else {
        let allowed_origins = std::env::var("ALLOWED_ORIGINS")
            .unwrap_or_else(|_| "https://honse.moe,https://www.honse.moe,https://uma.moe,https://www.uma.moe,http://honse.moe,http://www.honse.moe,http://uma.moe,http://www.uma.moe".to_string());

        info!("🔍 Raw ALLOWED_ORIGINS: {}", allowed_origins);

        let origins: Result<Vec<_>, _> = allowed_origins
            .split(',')
            .map(|origin| {
                let trimmed = origin.trim();
                info!("  📍 Parsing origin: '{}'", trimmed);
                trimmed.parse()
            })
            .collect();

        match origins {
            Ok(parsed_origins) => {
                info!("🔒 Production mode: CORS configured for origins: {}", allowed_origins);
                for origin in &parsed_origins {
                    info!("  - Allowed origin: {:?}", origin);
                }
                CorsLayer::new()
                    .allow_origin(parsed_origins)
                    .allow_credentials(true)
            },
            Err(e) => {
                warn!("⚠️ Failed to parse ALLOWED_ORIGINS, using defaults: {}", e);
                let default_origins = vec![
                    "https://honse.moe".parse().unwrap(),
                    "https://www.honse.moe".parse().unwrap(),
                    "https://uma.moe".parse().unwrap(),
                    "https://www.uma.moe".parse().unwrap(),
                    "http://honse.moe".parse().unwrap(),
                    "http://www.honse.moe".parse().unwrap(),
                    "http://uma.moe".parse().unwrap(),
                    "http://www.uma.moe".parse().unwrap(),
                ];
                info!("🔒 Using fallback origins with {} entries", default_origins.len());
                for origin in &default_origins {
                    info!("  - Fallback origin: {:?}", origin);
                }
                CorsLayer::new()
                    .allow_origin(default_origins)
                    .allow_credentials(true)
            }
        }
    }
    .allow_methods([
        axum::http::Method::GET,
        axum::http::Method::POST,
        axum::http::Method::PUT,
        axum::http::Method::PATCH,
        axum::http::Method::DELETE,
        axum::http::Method::OPTIONS,
    ])
    .allow_headers([
        axum::http::header::CONTENT_TYPE,
        axum::http::header::AUTHORIZATION,
        axum::http::header::ACCEPT,
        axum::http::header::USER_AGENT,
        axum::http::header::REFERER,
        axum::http::header::ORIGIN,
        "CF-Turnstile-Token".parse().unwrap(),
        "X-Turnstile-Token".parse().unwrap(),
        "X-Browser-Proof".parse().unwrap(),
        "X-Browser-Proof-Source".parse().unwrap(),
        "X-API-Key".parse().unwrap(),
        "X-Companion-Token".parse().unwrap(),
    ])
    .expose_headers([
        "X-Browser-Proof".parse().unwrap(),
        "X-Browser-Proof-TTL".parse().unwrap(),
        "X-Browser-Proof-Source".parse().unwrap(),
    ]);

    // Build the application with proper routing and middleware
    // Public-read endpoints still require an API key or browser proof to prevent scraping.
    let public_routes = public_read_api_routes()
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(axum::middleware::from_fn_with_state(
                    state.clone(),
                    middleware::user_writes::user_write_guard_middleware,
                ))
                .layer(axum::middleware::from_fn_with_state(
                    state.clone(),
                    middleware::api_key::api_key_tracking_middleware,
                ))
                .layer(axum::middleware::from_fn_with_state(
                    state.clone(),
                    middleware::turnstile::api_protection_middleware,
                ))
                .layer(cors.clone()),
        )
        .with_state(state.clone());

    // Open endpoints: no API key / browser proof required.
    // Keep the user-write guard so read-only deployments still block daily counter writes.
    let open_routes = open_api_routes()
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(axum::middleware::from_fn_with_state(
                    state.clone(),
                    middleware::user_writes::user_write_guard_middleware,
                ))
                .layer(cors.clone()),
        )
        .with_state(state.clone());

    // Protected endpoints (Turnstile + restricted CORS)
    let protected_routes = protected_api_routes()
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(axum::middleware::from_fn_with_state(
                    state.clone(),
                    middleware::user_writes::user_write_guard_middleware,
                ))
                .layer(axum::middleware::from_fn_with_state(
                    state.clone(),
                    middleware::api_key::api_key_tracking_middleware,
                ))
                .layer(axum::middleware::from_fn_with_state(
                    state.clone(),
                    middleware::turnstile::api_protection_middleware,
                ))
                .layer(cors.clone()),
        )
        .with_state(state.clone());

    // Simulator routes take Turnstile-verified browsers, or API keys whose grants they check and
    // whose usage they record themselves, exactly once. The Skill Explorer's files are public.
    let simulator_routes = handlers::simulator::routes()
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            middleware::turnstile::api_protection_middleware,
        ))
        .merge(handlers::simulator::explorerRoutes())
        .layer(cors.clone())
        .with_state(state.clone());

    // Authenticated CM player-to-team lookup: simulator-granted API keys may query any viewer_id;
    // website users must pass Turnstile and have a signed-in JWT, and only see their own verified
    // linked accounts. Kept off the internal unprotected listener.
    let cm_teams_routes = handlers::cm_teams::router(&state)
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            middleware::turnstile::api_protection_middleware,
        ))
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(cors.clone()),
        )
        .with_state(state.clone());

    // Suggestions forward to a private Discord channel; the webhook URL stays on the server.
    let suggestion_routes = handlers::suggestions::routes()
        .route_layer(axum::middleware::from_fn_with_state(
            state.clone(),
            middleware::turnstile::api_protection_middleware,
        ))
        .layer(cors.clone())
        .with_state(state.clone());

    // Bulk circle reads: only API keys granted in the circles-bulk allow-list file.
    // The route authenticates, rate-limits and records usage itself.
    let circles_bulk_routes = circles::bulk_router(state.clone())
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(cors.clone()),
        )
        .with_state(state.clone());

    let version_routes = version_api_routes()
        .layer(
            ServiceBuilder::new()
                .layer(TraceLayer::new_for_http())
                .layer(cors),
        )
        .with_state(state);

    // Merge public and protected routes
    let app = version_routes
        .merge(simulator_routes)
        .merge(cm_teams_routes)
        .merge(suggestion_routes)
        .merge(circles_bulk_routes)
        .merge(open_routes)
        .merge(public_routes)
        .merge(protected_routes);

    // Server configuration
    let host = std::env::var("HOST").unwrap_or_else(|_| "127.0.0.1".to_string());
    let port = std::env::var("PORT")
        .unwrap_or_else(|_| "3001".to_string())
        .parse::<u16>()
        .expect("PORT must be a valid number");

    info!("🚀 Server starting on http://{}:{}", host, port);

    // Start the server using Axum 0.7 syntax
    let listener = tokio::net::TcpListener::bind((host.as_str(), port)).await?;
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    // Without this, Nagle can hold back the tail of a response for a delayed ACK.
    .tcp_nodelay(true)
    .await?;

    Ok(())
}

fn public_read_api_routes() -> Router<AppState> {
    Router::new()
        .nest("/api/v4/circles", circles::router())
        .nest("/api/v4/rankings", rankings::router())
        .nest("/api/v4/user/profile", profile::router())
        .nest("/api/v4/companion", companion::public_router())
        .nest("/api/v4/shame", shame::router())
        .nest("/api/carat-planner", carat_planner::public_router())
}

fn open_api_routes() -> Router<AppState> {
    Router::new().nest("/api/stats", stats::public_router())
}

fn protected_api_routes() -> Router<AppState> {
    Router::new()
        .nest("/api/docs", docs::router())
        .nest("/api/borrow", borrow::router())
        .nest("/api/v3/borrow", borrow::router())
        .nest("/api/stats", stats::protected_router())
        .nest("/api/tasks", tasks::router())
        .nest("/api/v3/tasks", tasks::router())
        .nest("/api/v4/partner", partner::router())
        .nest("/api/v4/companion", companion::protected_router())
        .nest("/api/v4/recommendations", recommendations_handler::router())
        .nest("/api/v4/career-plans", career_plans::router())
        .nest("/api/v4/race-schedules", race_schedules::router())
        .nest("/api/v3", search::router())
        .nest("/api/v4/affinity", affinity::router())
        .nest("/api/auth", auth_handlers::public_router())
        .nest("/api/auth", auth_handlers::authenticated_router())
        .nest("/api/carat-planner", carat_planner::authenticated_router())
        .nest("/", sharing::router())
}

fn version_api_routes() -> Router<AppState> {
    Router::new()
        .route("/api/health", get(health_check))
        .route("/api/ver", get(version::get_version))
        .route("/api/ver/history", get(version::get_version_history))
}

async fn baseline_migrations_from_env(
    pool: &PgPool,
    migrator: &sqlx::migrate::Migrator,
) -> anyhow::Result<()> {
    let baseline_all = std::env::var("BASELINE_MIGRATIONS")
        .map(|v| v.eq_ignore_ascii_case("true") || v == "1")
        .unwrap_or(false);
    let baseline_before = std::env::var("BASELINE_MIGRATIONS_BEFORE")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(|v| v.parse::<i64>())
        .transpose()?;
    let baseline_up_to = std::env::var("BASELINE_MIGRATIONS_UP_TO")
        .ok()
        .filter(|v| !v.trim().is_empty())
        .map(|v| v.parse::<i64>())
        .transpose()?;

    if !baseline_all && baseline_before.is_none() && baseline_up_to.is_none() {
        return Ok(());
    }

    sqlx::query(
        r#"
        CREATE TABLE IF NOT EXISTS _sqlx_migrations (
            version BIGINT PRIMARY KEY,
            description TEXT NOT NULL,
            installed_on TIMESTAMPTZ NOT NULL DEFAULT now(),
            success BOOLEAN NOT NULL,
            checksum BYTEA NOT NULL,
            execution_time BIGINT NOT NULL
        )
        "#,
    )
    .execute(pool)
    .await?;

    // BASELINE_MIGRATIONS is a one-time adoption mechanism. Once a database
    // already has migration history, never let that broad flag silently mark
    // newly shipped migrations as applied without executing them.
    let existing_baseline_max = if baseline_all {
        sqlx::query_scalar::<_, Option<i64>>(
            "SELECT MAX(version) FROM _sqlx_migrations WHERE success = true",
        )
        .fetch_one(pool)
        .await?
    } else {
        None
    };
    if let Some(version) = existing_baseline_max {
        warn!(
            "BASELINE_MIGRATIONS is already initialized through {}; newer migrations will execute normally",
            version
        );
    }

    let selected: Vec<_> = migrator
        .migrations
        .iter()
        .filter(|migration| {
            (baseline_all
                && existing_baseline_max
                    .map(|version| migration.version <= version)
                    .unwrap_or(true))
                || baseline_before.is_some_and(|version| migration.version < version)
                || baseline_up_to.is_some_and(|version| migration.version <= version)
        })
        .collect();

    if selected.is_empty() {
        warn!("⚠️ Migration baseline requested, but no migrations matched the configured range");
        return Ok(());
    }

    warn!(
        "⚠️ Baselining {} migration(s) into _sqlx_migrations without executing them",
        selected.len()
    );
    warn!("⚠️ Use this only when the database schema/data already has those migrations applied");

    for migration in selected {
        sqlx::query(
            r#"
            INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
            VALUES ($1, $2, TRUE, $3, 0)
            ON CONFLICT (version) DO UPDATE SET
                description = EXCLUDED.description,
                success = TRUE,
                checksum = EXCLUDED.checksum,
                execution_time = EXCLUDED.execution_time
            "#,
        )
        .bind(migration.version)
        .bind(&*migration.description)
        .bind(&*migration.checksum)
        .execute(pool)
        .await?;
    }

    Ok(())
}

async fn health_check() -> Result<Json<serde_json::Value>, StatusCode> {
    Ok(Json(serde_json::json!({
        "status": "healthy",
        "service": "honsemoe-backend",
        "timestamp": chrono::Utc::now(),
        "version": "1.0.0",
        "endpoints": {
            "search": "/api/v3/search",
            "stats": "/api/stats",
            "tasks": "/api/tasks",
            "circles": "/api/v4/circles",
            "rankings": "/api/v4/rankings",
            "health": "/api/health"
        }
    })))
}

async fn spawn_internal_api_server(state: AppState, host: String, port: u16) -> anyhow::Result<()> {
    let data_routes = Router::new()
        .merge(open_api_routes())
        .merge(public_read_api_routes())
        .merge(protected_api_routes())
        .layer(
            ServiceBuilder::new().layer(axum::middleware::from_fn_with_state(
                state.clone(),
                middleware::user_writes::user_write_guard_middleware,
            )),
        )
        .with_state(state.clone());

    let version_routes = version_api_routes().with_state(state.clone());

    let internal_auth_routes = Router::new()
        .route(
            "/api/auth/browser-proof/internal",
            post(middleware::turnstile::issue_internal_browser_proof),
        )
        .route(
            "/api/auth/verify/internal",
            post(middleware::turnstile::verify_internal_credential),
        )
        .with_state(state);

    let app = version_routes
        .merge(data_routes)
        .merge(internal_auth_routes)
        .layer(axum::middleware::from_fn(internal_network_only_middleware))
        .layer(TraceLayer::new_for_http());

    let listener = tokio::net::TcpListener::bind((host.as_str(), port)).await?;
    info!("🔒 Internal API listening on http://{}:{}", host, port);

    tokio::spawn(async move {
        if let Err(error) = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .tcp_nodelay(true)
        .await
        {
            error!("Internal API stopped: {}", error);
        }
    });

    Ok(())
}

async fn internal_network_only_middleware(
    connect_info: Option<axum::extract::ConnectInfo<SocketAddr>>,
    request: axum::extract::Request,
    next: axum::middleware::Next,
) -> axum::response::Response {
    let Some(addr) = connect_info.map(|ci| ci.0) else {
        return internal_forbidden("missing_connect_info");
    };

    if !is_internal_client_ip(addr.ip()) {
        warn!(
            "Rejected internal API request from non-private address {}",
            addr.ip()
        );
        return internal_forbidden("internal_network_required");
    }

    next.run(request).await
}

fn internal_forbidden(error: &'static str) -> axum::response::Response {
    (
        StatusCode::FORBIDDEN,
        Json(serde_json::json!({
            "valid": false,
            "error": error,
            "status": StatusCode::FORBIDDEN.as_u16()
        })),
    )
        .into_response()
}

fn is_internal_client_ip(ip: IpAddr) -> bool {
    match ip {
        IpAddr::V4(ip) => {
            let octets = ip.octets();
            ip.is_loopback() || ip.is_private() || (octets[0] == 169 && octets[1] == 254)
        }
        IpAddr::V6(ip) => {
            let first_segment = ip.segments()[0];
            ip.is_loopback()
                || (first_segment & 0xfe00) == 0xfc00
                || (first_segment & 0xffc0) == 0xfe80
        }
    }
}

/// One-time startup backfill: hash any plaintext emails still in the database.
/// Detection is simple — plaintext emails contain '@', hashes never do.
/// Runs at every startup but is effectively a no-op once all rows are hashed.
async fn backfill_email_hashes(pool: &PgPool) {
    #[derive(sqlx::FromRow)]
    struct EmailRow {
        id: uuid::Uuid,
        email: String,
    }
    #[derive(sqlx::FromRow)]
    struct IdentityEmailRow {
        id: i32,
        email: String,
    }

    // Hash users.email
    let users: Vec<EmailRow> = match sqlx::query_as(
        "SELECT id, email FROM users WHERE email IS NOT NULL AND email LIKE '%@%'",
    )
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows,
        Err(e) => {
            warn!("⚠️  backfill_email_hashes: could not query users: {}", e);
            return;
        }
    };

    for row in &users {
        let hashed = crate::auth::hash_email(&row.email);
        if let Err(e) = sqlx::query("UPDATE users SET email = $1 WHERE id = $2")
            .bind(&hashed)
            .bind(row.id)
            .execute(pool)
            .await
        {
            warn!(
                "⚠️  backfill_email_hashes: failed to update user {}: {}",
                row.id, e
            );
        }
    }

    // Hash user_identities.email
    let identities: Vec<IdentityEmailRow> = match sqlx::query_as(
        "SELECT id, email FROM user_identities WHERE email IS NOT NULL AND email LIKE '%@%'",
    )
    .fetch_all(pool)
    .await
    {
        Ok(rows) => rows,
        Err(e) => {
            warn!(
                "⚠️  backfill_email_hashes: could not query user_identities: {}",
                e
            );
            return;
        }
    };

    for row in &identities {
        let hashed = crate::auth::hash_email(&row.email);
        if let Err(e) = sqlx::query("UPDATE user_identities SET email = $1 WHERE id = $2")
            .bind(&hashed)
            .bind(row.id)
            .execute(pool)
            .await
        {
            warn!(
                "⚠️  backfill_email_hashes: failed to update identity {}: {}",
                row.id, e
            );
        }
    }

    let total = users.len() + identities.len();
    if total > 0 {
        warn!(
            "✅ backfill_email_hashes: hashed {} plaintext email(s)",
            total
        );
    }
}

// Background task to refresh materialized views periodically
// Background task that nulls out stale live_points / live_rank for circles.
async fn acquire_maintenance_connection(
    pool: &PgPool,
    lock_name: &str,
) -> Option<PoolConnection<Postgres>> {
    let mut conn = match pool.acquire().await {
        Ok(conn) => conn,
        Err(error) => {
            warn!(
                "Skipping maintenance job {} because no DB connection was available: {}",
                lock_name, error
            );
            return None;
        }
    };

    match sqlx::query_scalar::<_, bool>("SELECT pg_try_advisory_lock(hashtext($1)::bigint)")
        .bind(lock_name)
        .fetch_one(&mut *conn)
        .await
    {
        Ok(true) => Some(conn),
        Ok(false) => {
            info!(
                "Skipping maintenance job {} because another backend owns the lock",
                lock_name
            );
            None
        }
        Err(error) => {
            warn!(
                "Skipping maintenance job {} because the advisory lock failed: {}",
                lock_name, error
            );
            None
        }
    }
}

async fn release_maintenance_lock(conn: &mut PoolConnection<Postgres>, lock_name: &str) {
    if let Err(error) = sqlx::query("SELECT pg_advisory_unlock(hashtext($1)::bigint)")
        .bind(lock_name)
        .execute(&mut **conn)
        .await
    {
        warn!(
            "Failed to release maintenance lock {}: {}",
            lock_name, error
        );
    }
}

async fn current_timeout_settings(
    conn: &mut PoolConnection<Postgres>,
) -> Result<(String, String), sqlx::Error> {
    sqlx::query_as("SELECT current_setting('statement_timeout'), current_setting('lock_timeout')")
        .fetch_one(&mut **conn)
        .await
}

async fn set_maintenance_timeouts(
    conn: &mut PoolConnection<Postgres>,
    statement_timeout_seconds: u64,
    lock_timeout_seconds: u64,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "SELECT set_config('statement_timeout', $1, false), set_config('lock_timeout', $2, false)",
    )
    .bind(format!("{}s", statement_timeout_seconds))
    .bind(format!("{}s", lock_timeout_seconds))
    .execute(&mut **conn)
    .await?;
    Ok(())
}

async fn restore_timeout_settings(
    conn: &mut PoolConnection<Postgres>,
    previous_statement_timeout: &str,
    previous_lock_timeout: &str,
) {
    if let Err(error) = sqlx::query(
        "SELECT set_config('statement_timeout', $1, false), set_config('lock_timeout', $2, false)",
    )
    .bind(previous_statement_timeout)
    .bind(previous_lock_timeout)
    .execute(&mut **conn)
    .await
    {
        warn!("Failed to restore maintenance DB timeouts: {}", error);
    }
}

fn safe_materialized_view_name(view_name: &str) -> Option<&'static str> {
    match view_name {
        "stats_counts" => Some("stats_counts"),
        "circle_live_ranks" => Some("circle_live_ranks"),
        "user_fan_rankings_monthly_current" => Some("user_fan_rankings_monthly_current"),
        "user_fan_rankings_alltime" => Some("user_fan_rankings_alltime"),
        "user_fan_rankings_gains" => Some("user_fan_rankings_gains"),
        _ => None,
    }
}

async fn clear_stale_live_task(pool: PgPool) {
    let stale_after_minutes =
        env_u64("CIRCLE_LIVE_STALE_AFTER_MINUTES", 90).clamp(15, 24 * 60) as i32;

    info!("🔄 Starting stale live-data cleanup task (runs every hour)");
    info!(
        "Circle live-data stale threshold: {} minutes",
        stale_after_minutes
    );
    tokio::time::sleep(tokio::time::Duration::from_secs(45)).await;
    loop {
        match sqlx::query(
                        r#"
                        UPDATE circles
                        SET live_points = NULL, live_rank = NULL
                        WHERE (live_points IS NOT NULL OR live_rank IS NOT NULL)
                            AND (
                                last_live_update IS NULL
                                OR last_live_update < (CURRENT_TIMESTAMP AT TIME ZONE 'UTC') - ($1::int * interval '1 minute')
                                OR (
                                    last_updated IS NOT NULL
                                    AND last_updated > last_live_update + ($1::int * interval '1 minute')
                                )
                            )
                        "#,
        )
        .bind(stale_after_minutes)
        .execute(&pool)
        .await
        {
            Ok(res) => {
                if res.rows_affected() > 0 {
                    info!("🧹 Cleared stale live data from {} circles", res.rows_affected());
                }
            }
            Err(e) => error!("Failed to clear stale live data: {}", e),
        }
        tokio::time::sleep(tokio::time::Duration::from_secs(3600)).await;
    }
}

async fn refresh_stats_task(pool: PgPool) {
    info!("🔄 Starting stats refresh background task (runs every hour)");

    // Wait before first run to let the server start
    tokio::time::sleep(tokio::time::Duration::from_secs(30)).await;

    loop {
        refresh_mat_view(&pool, "stats_counts").await;
        if let Err(error) = stats::refresh_cache(&pool).await {
            warn!(
                "Failed to refresh the hourly stats response cache: {}",
                error
            );
        }
        tokio::time::sleep(tokio::time::Duration::from_secs(3600)).await;
    }
}

fn spawn_cheat_analysis_worker(
    task: impl std::future::Future<Output = ()> + Send + 'static,
) -> std::io::Result<std::thread::JoinHandle<()>> {
    let runtime = tokio::runtime::Handle::current();
    // Poll the analysis on its own thread so its CPU work cannot stall HTTP workers.
    std::thread::Builder::new()
        .name("cheat-analysis".to_string())
        .spawn(move || runtime.block_on(task))
}

#[cfg(test)]
mod analysis_worker_tests {
    use super::*;
    use std::time::Duration;
    use tower::ServiceExt;

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn health_remains_responsive_while_analysis_is_blocked() {
        let app = Router::new().route("/api/health", get(health_check));

        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let worker = spawn_cheat_analysis_worker(async move {
            tokio::time::sleep(Duration::from_millis(1)).await;
            started_tx.send(()).unwrap();
            // Stand in for a CPU-heavy section that does not yield to Tokio.
            let _ = release_rx.recv_timeout(Duration::from_secs(5));
        })
        .unwrap();
        tokio::time::timeout(Duration::from_secs(2), started_rx)
            .await
            .unwrap()
            .unwrap();

        let request_started = std::time::Instant::now();
        let response = tokio::time::timeout(
            Duration::from_secs(1),
            tokio::spawn(async move {
                app.oneshot(
                    axum::http::Request::builder()
                        .uri("/api/health")
                        .body(axum::body::Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
            }),
        )
        .await;
        let elapsed = request_started.elapsed();

        let _ = release_tx.send(());
        tokio::task::spawn_blocking(move || worker.join())
            .await
            .unwrap()
            .unwrap();
        assert!(elapsed < Duration::from_secs(1));
        let response = response.unwrap().unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(json["status"], "healthy");
    }

    #[test]
    fn cli_command_parses_dictionary_subcommand() {
        assert_eq!(
            parse_cli_command(&["umamoe-backend".into()]).unwrap(),
            CliCommand::Serve
        );
        assert_eq!(
            parse_cli_command(&["umamoe-backend".into(), "train-race-dictionary".into()]).unwrap(),
            CliCommand::TrainRaceDictionary { sample_limit: None }
        );
        assert_eq!(
            parse_cli_command(&[
                "umamoe-backend".into(),
                "train-race-dictionary".into(),
                "--samples".into(),
                "3000".into(),
            ])
            .unwrap(),
            CliCommand::TrainRaceDictionary {
                sample_limit: Some(3000)
            }
        );
        assert!(parse_cli_command(&[
            "umamoe-backend".into(),
            "train-race-dictionary".into(),
            "--unknown".into(),
        ])
        .is_err());

        assert_eq!(
            parse_cli_command(&[
                "umamoe-backend".into(),
                "backfill-companion".into(),
                "--help".into(),
            ])
            .unwrap(),
            CliCommand::BackfillCompanionHelp
        );
        assert_eq!(
            parse_cli_command(&[
                "umamoe-backend".into(),
                "backfill-companion".into(),
                "all".into(),
                "--reset".into(),
                "--wait-compaction".into(),
                "--verify".into(),
                "--recover-zombie-tasks".into(),
                "--stale-task-hours".into(),
                "12".into(),
                "--poll-secs".into(),
                "10".into(),
                "--batch-size".into(),
                "500".into(),
            ])
            .unwrap(),
            CliCommand::BackfillCompanion {
                target: BackfillTarget::All,
                reset: true,
                wait_compaction: true,
                verify: true,
                allow_missing_turns: false,
                recover_zombie_tasks: true,
                stale_task_hours: 12,
                poll_secs: 10,
                batch_size: Some(500),
            }
        );
        assert_eq!(
            parse_cli_command(&[
                "umamoe-backend".into(),
                "backfill-companion".into(),
                "verify".into(),
                "--allow-missing-turns".into(),
            ])
            .unwrap(),
            CliCommand::BackfillCompanion {
                target: BackfillTarget::Verify,
                reset: false,
                wait_compaction: false,
                verify: false,
                allow_missing_turns: true,
                recover_zombie_tasks: false,
                stale_task_hours: 24,
                poll_secs: 5,
                batch_size: None,
            }
        );
        assert!(
            parse_cli_command(&["umamoe-backend".into(), "backfill-companion".into(),]).is_err()
        );
        assert!(parse_cli_command(&[
            "umamoe-backend".into(),
            "backfill-companion".into(),
            "races".into(),
            "careers".into(),
        ])
        .is_err());
        assert!(parse_cli_command(&[
            "umamoe-backend".into(),
            "backfill-companion".into(),
            "races".into(),
            "--batch-size".into(),
            "0".into(),
        ])
        .is_err());
    }
}

// Background task that rebuilds the suspicious-activity analysis aggregates by
// streaming `circle_member_fan_snapshots` through the in-process Rust
// pipeline (see `cheat_analysis::run_full_rebuild`). The DB only stores
// the final aggregate tables; all sessionization / scoring happens here.
// Runs every hour.
async fn refresh_cheat_analysis_task(pool: PgPool) {
    info!("🔄 Starting suspicious-activity analysis refresh background task (runs every hour)");

    // Preload the in-memory /shame snapshot from the currently published
    // aggregate tables so requests are fast immediately after startup.
    match handlers::shame::rebuild_snapshot(&pool).await {
        Ok(()) => info!("✅ initial shame snapshot loaded from aggregate tables"),
        Err(e) => warn!("⚠️ Failed to preload shame snapshot: {}", e),
    }

    // Delay first run a bit so startup migrations / other initial work finish first.
    tokio::time::sleep(tokio::time::Duration::from_secs(90)).await;

    loop {
        let Some(mut maintenance_lock) =
            acquire_maintenance_connection(&pool, HEAVY_DATABASE_MAINTENANCE_LOCK).await
        else {
            warn!("Skipping suspicious-activity rebuild because heavy database maintenance is already running");
            tokio::time::sleep(tokio::time::Duration::from_secs(3600)).await;
            continue;
        };

        let start = std::time::Instant::now();
        info!("▶ suspicious-activity analysis rebuild starting");
        match cheat_analysis::run_full_rebuild(&pool).await {
            Ok(stats) => {
                info!(
                    "✅ suspicious-activity analysis refreshed: {} snapshots, {} viewers scored, last_snapshot_id={} in {} ms (wall {:.1}s)",
                    stats.snapshots_processed,
                    stats.viewers_scored,
                    stats.last_snapshot_id,
                    stats.duration_ms,
                    start.elapsed().as_secs_f64()
                );
            }
            Err(e) => warn!("⚠️ Failed to refresh suspicious-activity analysis: {}", e),
        }
        release_maintenance_lock(&mut maintenance_lock, HEAVY_DATABASE_MAINTENANCE_LOCK).await;

        tokio::time::sleep(tokio::time::Duration::from_secs(3600)).await;
    }
}

// Background task to refresh circle live ranks materialized view
async fn refresh_circle_ranks_task(pool: PgPool) {
    info!("🔄 Starting circle ranks refresh background task (runs every 5 minutes)");

    // Wait before first run to let the server start
    tokio::time::sleep(tokio::time::Duration::from_secs(10)).await;

    loop {
        refresh_mat_view(&pool, "circle_live_ranks").await;
        cache::invalidate_prefix("circle:");
        tokio::time::sleep(tokio::time::Duration::from_secs(300)).await;
    }
}

// Background task to refresh user fan ranking materialized views
// Architecture: archive table for past months + current mat view for last 2 months
// - Hourly: archive completed months, refresh current + alltime
// - Daily: refresh gains (expensive, reads raw data)
async fn refresh_user_rankings_task(pool: PgPool) {
    use sqlx::Row;

    // Wait for startup
    tokio::time::sleep(tokio::time::Duration::from_secs(60)).await;

    // Avoid rebuilding the expensive daily gains view during every deployment.
    let mut gains_tick: u32 = if env_flag("REFRESH_GAINS_ON_STARTUP") {
        23
    } else {
        0
    };

    info!("🔄 Starting user fan rankings refresh task (current+alltime: hourly, gains: daily)");
    info!("🔄 Recalculating current and all-time ranking materialized views");

    loop {
        gains_tick += 1;

        // Every backend checks archive status hourly. Serialize this work across
        // replicas so the same expensive scan cannot run concurrently.
        if let Some(mut archive_lock) =
            acquire_maintenance_connection(&pool, RANKING_ARCHIVE_LOCK).await
        {
            // Keep a bad plan or an unexpectedly large backfill from holding a
            // backend forever. Restore the pool connection's original settings
            // before returning it to the pool.
            let previous_archive_timeouts = current_timeout_settings(&mut archive_lock).await.ok();
            if let Err(error) = set_maintenance_timeouts(
                &mut archive_lock,
                env_u64("RANKING_ARCHIVE_STATEMENT_TIMEOUT_SECONDS", 300).clamp(30, 600),
                3,
            )
            .await
            {
                warn!("Failed to set ranking archive DB timeouts: {}", error);
            }

            // Step 1: Archive any completed months not yet in the archive table.
            // Generate the small calendar range and probe each month through the
            // (year, month) index instead of DISTINCT-scanning the full history.
            match sqlx::query(
                "WITH cutoff AS ( \
                     SELECT date_trunc('month', \
                                (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo')::date \
                                - interval '1 month')::date AS month_start \
                 ), source_start AS ( \
                     SELECT make_date(year, month, 1) AS month_start \
                     FROM circle_member_fans_monthly \
                     ORDER BY year, month \
                     LIMIT 1 \
                 ), candidate_months AS ( \
                     SELECT extract(year FROM months.month_start)::int AS year, \
                            extract(month FROM months.month_start)::int AS month \
                     FROM source_start \
                     CROSS JOIN cutoff \
                     CROSS JOIN LATERAL generate_series( \
                         source_start.month_start, \
                         cutoff.month_start - interval '1 month', \
                         interval '1 month' \
                     ) AS months(month_start) \
                 ) \
                 SELECT candidate_months.year, candidate_months.month \
                 FROM candidate_months \
                 WHERE NOT EXISTS ( \
                     SELECT 1 FROM user_fan_rankings_monthly_archive a \
                     WHERE a.year = candidate_months.year \
                       AND a.month = candidate_months.month \
                 ) \
                   AND EXISTS ( \
                       SELECT 1 FROM circle_member_fans_monthly cm \
                       WHERE cm.year = candidate_months.year \
                         AND cm.month = candidate_months.month \
                   ) \
                 ORDER BY candidate_months.year, candidate_months.month",
            )
            .fetch_all(&mut *archive_lock)
            .await
            {
                Ok(rows) => {
                    for row in &rows {
                        let year: i32 = row.get("year");
                        let month: i32 = row.get("month");
                        info!("📦 Archiving fan rankings for {}-{:02}", year, month);
                        match sqlx::query("SELECT archive_fan_rankings_month($1, $2)")
                            .bind(year)
                            .bind(month)
                            .fetch_optional(&mut *archive_lock)
                            .await
                        {
                            Ok(_) => info!("✅ Archived fan rankings for {}-{:02}", year, month),
                            Err(e) => warn!("⚠️ Failed to archive {}-{:02}: {}", year, month, e),
                        }
                    }
                }
                Err(e) => warn!("⚠️ Failed to check archive status: {}", e),
            }

            // Step 1b: Archive circle ranks for completed months. This uses the same
            // bounded calendar/index-probe strategy as the fan archive check.
            match sqlx::query(
                "WITH cutoff AS ( \
                     SELECT date_trunc('month', \
                                (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo')::date \
                                - interval '1 day')::date AS month_start, \
                            (CURRENT_TIMESTAMP AT TIME ZONE 'Asia/Tokyo')::date AS today \
                 ), source_start AS ( \
                     SELECT make_date(year, month, 1) AS month_start \
                     FROM circle_member_fans_monthly \
                     ORDER BY year, month \
                     LIMIT 1 \
                 ), candidate_months AS ( \
                     SELECT extract(year FROM months.month_start)::int AS year, \
                            extract(month FROM months.month_start)::int AS month \
                     FROM source_start \
                     CROSS JOIN cutoff \
                     CROSS JOIN LATERAL generate_series( \
                         source_start.month_start, \
                         cutoff.month_start - interval '1 month', \
                         interval '1 month' \
                     ) AS months(month_start) \
                 ) \
                 SELECT candidate_months.year, candidate_months.month \
                 FROM candidate_months \
                 CROSS JOIN cutoff \
                 WHERE ( \
                     NOT EXISTS ( \
                         SELECT 1 FROM circle_ranks_monthly_archive a \
                         WHERE a.year = candidate_months.year \
                           AND a.month = candidate_months.month \
                     ) \
                     OR ( \
                         candidate_months.year = extract(year FROM cutoff.month_start - interval '1 month')::int \
                         AND candidate_months.month = extract(month FROM cutoff.month_start - interval '1 month')::int \
                         AND extract(day FROM cutoff.today) <= 3 \
                     ) \
                 ) \
                   AND EXISTS ( \
                       SELECT 1 FROM circle_member_fans_monthly cmf \
                       WHERE cmf.year = candidate_months.year \
                         AND cmf.month = candidate_months.month \
                   ) \
                 ORDER BY candidate_months.year, candidate_months.month",
            )
            .fetch_all(&mut *archive_lock)
            .await
            {
                Ok(rows) => {
                    for row in &rows {
                        let year: i32 = row.get("year");
                        let month: i32 = row.get("month");
                        info!("📦 Archiving circle ranks for {}-{:02}", year, month);
                        match sqlx::query("SELECT archive_circle_rankings_month($1, $2)")
                            .bind(year)
                            .bind(month)
                            .fetch_optional(&mut *archive_lock)
                            .await
                        {
                            Ok(_) => info!("✅ Archived circle ranks for {}-{:02}", year, month),
                            Err(e) => warn!(
                                "⚠️ Failed to archive circle ranks {}-{:02}: {}",
                                year, month, e
                            ),
                        }
                    }
                }
                Err(e) => warn!("⚠️ Failed to check circle rank archive status: {}", e),
            }

            if let Some((statement_timeout, lock_timeout)) = previous_archive_timeouts {
                restore_timeout_settings(&mut archive_lock, &statement_timeout, &lock_timeout)
                    .await;
            }
            release_maintenance_lock(&mut archive_lock, RANKING_ARCHIVE_LOCK).await;
        }

        // Step 2: Refresh current-month rankings.
        refresh_mat_view(&pool, "user_fan_rankings_monthly_current").await;

        // Step 3: Refresh alltime (reads from pre-aggregated monthly data — fast)
        refresh_mat_view(&pool, "user_fan_rankings_alltime").await;

        // Step 4: Refresh gains once per day (expensive — reads raw daily_fans arrays)
        if gains_tick >= 24 {
            gains_tick = 0;
            refresh_mat_view(&pool, "user_fan_rankings_gains").await;
        }

        cache::invalidate_prefix("rank:");

        // Wait 1 hour AFTER completion, not from start
        tokio::time::sleep(tokio::time::Duration::from_secs(3600)).await;
    }
}

/// Refresh a materialized view without letting every backend container run it at once.
async fn refresh_mat_view(pool: &PgPool, view_name: &str) {
    let Some(view_name) = safe_materialized_view_name(view_name) else {
        warn!(
            "Refusing to refresh unknown materialized view {}",
            view_name
        );
        return;
    };

    let lock_name = HEAVY_DATABASE_MAINTENANCE_LOCK.to_string();
    let Some(mut conn) = acquire_maintenance_connection(pool, &lock_name).await else {
        return;
    };

    let start = std::time::Instant::now();
    let sql_concurrent = format!("REFRESH MATERIALIZED VIEW CONCURRENTLY {}", view_name);
    let sql_full = format!("REFRESH MATERIALIZED VIEW {}", view_name);
    let previous_timeouts = current_timeout_settings(&mut conn).await.ok();
    if let Err(error) = set_maintenance_timeouts(
        &mut conn,
        env_u64("MATVIEW_REFRESH_STATEMENT_TIMEOUT_SECONDS", 300).max(30),
        env_u64("MATVIEW_REFRESH_LOCK_TIMEOUT_SECONDS", 3).max(1),
    )
    .await
    {
        warn!(
            "Failed to set maintenance DB timeouts before refreshing {}: {}",
            view_name, error
        );
        release_maintenance_lock(&mut conn, &lock_name).await;
        return;
    }

    match sqlx::query(&sql_concurrent).execute(&mut *conn).await {
        Ok(_) => info!(
            "✅ {} refreshed in {:.1}s",
            view_name,
            start.elapsed().as_secs_f64()
        ),
        Err(error) if env_flag("MATVIEW_REFRESH_ALLOW_NONCONCURRENT") => {
            warn!(
                "Concurrent refresh failed for {}, trying non-concurrent refresh: {}",
                view_name, error
            );
            match sqlx::query(&sql_full).execute(&mut *conn).await {
                Ok(_) => info!(
                    "✅ {} refreshed (non-concurrent) in {:.1}s",
                    view_name,
                    start.elapsed().as_secs_f64()
                ),
                Err(e) => warn!("⚠️ Failed to refresh {}: {}", view_name, e),
            }
        }
        Err(error) => warn!("Failed to refresh {}: {}", view_name, error),
    }

    if let Some((statement_timeout, lock_timeout)) = previous_timeouts {
        restore_timeout_settings(&mut conn, &statement_timeout, &lock_timeout).await;
    }
    release_maintenance_lock(&mut conn, &lock_name).await;
}

#[derive(Debug, Default)]
struct BookmarkHashBackfillStats {
    queued_accounts: i64,
    pending_queued_accounts: i64,
    processed_accounts: i64,
    updated_inheritances: i64,
    updated_bookmarks: i64,
}

async fn backfill_bookmark_hashes_task(pool: PgPool) {
    if env_flag("DISABLE_BOOKMARK_HASH_BACKFILL") {
        warn!("Bookmark content-hash backfill task disabled by env");
        return;
    }

    let start_delay_seconds = env_u64("BOOKMARK_HASH_BACKFILL_START_DELAY_SECONDS", 300);
    let interval_seconds = env_u64("BOOKMARK_HASH_BACKFILL_INTERVAL_SECONDS", 5).max(1);
    let idle_interval_seconds =
        env_u64("BOOKMARK_HASH_BACKFILL_IDLE_INTERVAL_SECONDS", 3600).max(60);
    let queue_batch_size =
        env_u64("BOOKMARK_HASH_BACKFILL_QUEUE_BATCH_SIZE", 5000).clamp(100, 50_000) as i64;
    let process_batch_size =
        env_u64("BOOKMARK_HASH_BACKFILL_BATCH_SIZE", 100).clamp(1, 1000) as i64;

    warn!(
        "Starting bookmark hash backfill task (queue_batch={}, process_batch={}, interval={}s)",
        queue_batch_size, process_batch_size, interval_seconds
    );

    tokio::time::sleep(tokio::time::Duration::from_secs(start_delay_seconds)).await;

    loop {
        match run_bookmark_hash_backfill_batch(&pool, queue_batch_size, process_batch_size).await {
            Ok(stats) => {
                if stats.queued_accounts > 0
                    || stats.processed_accounts > 0
                    || stats.updated_inheritances > 0
                    || stats.updated_bookmarks > 0
                {
                    warn!(
                        "Bookmark hash backfill batch: queued={}, pending_queued={}, processed_accounts={}, updated_inheritances={}, updated_bookmarks={}",
                        stats.queued_accounts,
                        stats.pending_queued_accounts,
                        stats.processed_accounts,
                        stats.updated_inheritances,
                        stats.updated_bookmarks
                    );
                    tokio::time::sleep(tokio::time::Duration::from_secs(interval_seconds)).await;
                } else {
                    tokio::time::sleep(tokio::time::Duration::from_secs(idle_interval_seconds))
                        .await;
                }
            }
            Err(error) => {
                warn!("Bookmark hash backfill batch failed: {}", error);
                tokio::time::sleep(tokio::time::Duration::from_secs(60)).await;
            }
        }
    }
}

async fn run_bookmark_hash_backfill_batch(
    pool: &PgPool,
    queue_batch_size: i64,
    process_batch_size: i64,
) -> anyhow::Result<BookmarkHashBackfillStats> {
    use sqlx::Row;

    let lock_name = "bookmark_content_hash_backfill";
    let Some(mut conn) = acquire_maintenance_connection(pool, lock_name).await else {
        return Ok(BookmarkHashBackfillStats::default());
    };

    let previous_timeouts = current_timeout_settings(&mut conn).await.ok();
    let result = async {
        set_maintenance_timeouts(
            &mut conn,
            env_u64("BOOKMARK_HASH_BACKFILL_STATEMENT_TIMEOUT_SECONDS", 30).max(5),
            env_u64("BOOKMARK_HASH_BACKFILL_LOCK_TIMEOUT_SECONDS", 2).max(1),
        )
        .await?;

        let queued_accounts: i64 = sqlx::query_scalar(
            r#"
            WITH queued AS (
                INSERT INTO bookmark_content_hash_backfill_queue (account_id)
                SELECT account_id
                FROM (
                    SELECT DISTINCT ub.account_id
                    FROM user_bookmarks ub
                    LEFT JOIN bookmark_content_hash_backfill_queue q
                        ON q.account_id = ub.account_id
                    WHERE ub.account_id IS NOT NULL
                      AND q.account_id IS NULL
                    ORDER BY ub.account_id
                    LIMIT $1
                ) pending
                ON CONFLICT (account_id) DO NOTHING
                RETURNING 1
            )
            SELECT COUNT(*)::bigint FROM queued
            "#,
        )
        .bind(queue_batch_size)
        .fetch_one(&mut *conn)
        .await?;

        let row = sqlx::query(
            r#"
            WITH batch AS MATERIALIZED (
                SELECT account_id
                FROM bookmark_content_hash_backfill_queue
                WHERE processed_at IS NULL
                ORDER BY queued_at, account_id
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            ),
            old_matches AS MATERIALIZED (
                SELECT ub.id, ub.account_id
                FROM user_bookmarks ub
                JOIN inheritance i ON i.account_id = ub.account_id
                JOIN batch b ON b.account_id = ub.account_id
                WHERE ub.bookmarked_hash IS NOT DISTINCT FROM i.content_hash
            ),
            updated_inheritance AS (
                UPDATE inheritance i
                SET content_hash = i.content_hash
                FROM batch b
                WHERE i.account_id = b.account_id
                RETURNING i.account_id, i.content_hash
            ),
            updated_bookmarks AS (
                UPDATE user_bookmarks ub
                SET bookmarked_hash = ui.content_hash
                FROM updated_inheritance ui
                JOIN old_matches m ON m.account_id = ui.account_id
                WHERE ub.id = m.id
                RETURNING ub.id
            ),
            marked AS (
                UPDATE bookmark_content_hash_backfill_queue q
                SET
                    processed_at = NOW(),
                    attempts = attempts + 1,
                    last_error = NULL,
                    updated_at = NOW()
                FROM batch b
                WHERE q.account_id = b.account_id
                RETURNING q.account_id
            )
            SELECT
                (SELECT COUNT(*)::bigint FROM marked) AS processed_accounts,
                (SELECT COUNT(*)::bigint FROM updated_inheritance) AS updated_inheritances,
                (SELECT COUNT(*)::bigint FROM updated_bookmarks) AS updated_bookmarks
            "#,
        )
        .bind(process_batch_size)
        .fetch_one(&mut *conn)
        .await?;

        let pending_queued_accounts: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::bigint
            FROM bookmark_content_hash_backfill_queue
            WHERE processed_at IS NULL
            "#,
        )
        .fetch_one(&mut *conn)
        .await?;

        Ok(BookmarkHashBackfillStats {
            queued_accounts,
            pending_queued_accounts,
            processed_accounts: row.get("processed_accounts"),
            updated_inheritances: row.get("updated_inheritances"),
            updated_bookmarks: row.get("updated_bookmarks"),
        })
    }
    .await;

    if let Some((statement_timeout, lock_timeout)) = previous_timeouts {
        restore_timeout_settings(&mut conn, &statement_timeout, &lock_timeout).await;
    }
    release_maintenance_lock(&mut conn, lock_name).await;
    result
}

// Background task to clean up expired cache entries
async fn cache_cleanup_task() {
    info!("🧹 Starting cache cleanup background task (runs every 10 minutes)");

    // Wait before first run
    tokio::time::sleep(tokio::time::Duration::from_secs(120)).await;

    loop {
        // Clean up expired entries
        cache::cleanup_expired();

        // Log cache stats
        let stats = cache::stats();
        info!(
            "📊 Cache stats: {} entries, {:.2} MB total, {} expired",
            stats.entry_count,
            stats.total_size_bytes as f64 / 1_048_576.0,
            stats.expired_count
        );

        tokio::time::sleep(tokio::time::Duration::from_secs(600)).await;
    }
}

async fn cleanup_borrow_interaction_buckets_v2_task(pool: PgPool) {
    let retention_seconds =
        env_u64("BORROW_INTERACTION_BUCKET_RETENTION_SECONDS", 24 * 60 * 60).max(600);
    let interval_seconds = env_u64(
        "BORROW_INTERACTION_BUCKET_CLEANUP_INTERVAL_SECONDS",
        60 * 60,
    )
    .max(300);
    let trend_retention_days = env_u64("BORROW_INTERACTION_TREND_RETENTION_DAYS", 14).max(7);

    info!(
        "Starting borrow interaction cleanup task (bucket_retention={}s, trend_retention={}d, interval={}s)",
        retention_seconds, trend_retention_days, interval_seconds
    );

    tokio::time::sleep(tokio::time::Duration::from_secs(180)).await;

    loop {
        let result = sqlx::query(
            r#"
            DELETE FROM borrow_interaction_buckets_v2
            WHERE bucket_start < NOW() - ($1::bigint * interval '1 second')
            "#,
        )
        .bind(retention_seconds as i64)
        .execute(&pool)
        .await;

        match result {
            Ok(result) => {
                if result.rows_affected() > 0 {
                    info!(
                        "Cleaned up {} expired borrow interaction bucket rows",
                        result.rows_affected()
                    );
                }
            }
            Err(error) => warn!(
                "Failed to clean up expired borrow interaction buckets: {}",
                error
            ),
        }

        let trend_result = sqlx::query(
            r#"
            DELETE FROM borrow_interaction_trends
            WHERE trend_date < CURRENT_DATE - ($1::integer)
            "#,
        )
        .bind(trend_retention_days as i32)
        .execute(&pool)
        .await;

        match trend_result {
            Ok(result) => {
                if result.rows_affected() > 0 {
                    info!(
                        "Cleaned up {} expired borrow trend rows",
                        result.rows_affected()
                    );
                }
            }
            Err(error) => warn!("Failed to clean up expired borrow trend rows: {}", error),
        }

        tokio::time::sleep(tokio::time::Duration::from_secs(interval_seconds)).await;
    }
}

// Background task to ensure daily_stats entries exist for each day
// This prevents gaps in the daily stats data
async fn ensure_daily_stats_task(pool: PgPool) {
    // Wait before first run
    tokio::time::sleep(tokio::time::Duration::from_secs(30)).await;

    info!("📅 Starting daily stats ensure background task (runs every hour)");

    loop {
        // Ensure today's entry exists (insert with 0 if not present)
        let result = sqlx::query(
            r#"
            INSERT INTO daily_stats (date, total_visitors, unique_visitors, visitor_count, created_at, updated_at)
            VALUES (CURRENT_DATE, 0, 0, 0, NOW(), NOW())
            ON CONFLICT (date) DO NOTHING
            "#,
        )
        .execute(&pool)
        .await;

        match result {
            Ok(r) => {
                if r.rows_affected() > 0 {
                    info!("📅 Created daily_stats entry for today");
                }
            }
            Err(e) => warn!("⚠️ Failed to ensure daily_stats entry: {}", e),
        }

        // Also backfill any missing days in the last 7 days
        let backfill_result = sqlx::query(
            r#"
            INSERT INTO daily_stats (date, total_visitors, unique_visitors, visitor_count, created_at, updated_at)
            SELECT 
                d::date,
                0,
                0, 
                0,
                NOW(),
                NOW()
            FROM generate_series(
                CURRENT_DATE - INTERVAL '7 days', 
                CURRENT_DATE, 
                '1 day'::interval
            ) AS d
            WHERE NOT EXISTS (
                SELECT 1 FROM daily_stats WHERE date = d::date
            )
            ON CONFLICT (date) DO NOTHING
            "#,
        )
        .execute(&pool)
        .await;

        match backfill_result {
            Ok(r) => {
                if r.rows_affected() > 0 {
                    info!(
                        "📅 Backfilled {} missing daily_stats entries",
                        r.rows_affected()
                    );
                }
            }
            Err(e) => warn!("⚠️ Failed to backfill daily_stats: {}", e),
        }

        tokio::time::sleep(tokio::time::Duration::from_secs(3600)).await;
    }
}
