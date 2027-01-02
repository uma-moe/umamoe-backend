use sqlx::{pool::PoolConnection, PgPool, Postgres};
use tracing::{info, warn};

#[derive(Clone, Copy, Debug)]
pub(crate) struct RetentionConfig {
    pub(crate) completed_task_minutes: u64,
    pub(crate) tasks_completed_hourly_days: u64,
    pub(crate) failed_task_days: u64,
    pub(crate) stale_processing_task_hours: u64,
    pub(crate) task_attempt_hours: u64,
    pub(crate) client_usage_days: u64,
    pub(crate) shadow_event_days: u64,
    pub(crate) worker_instance_stale_days: u64,
    pub(crate) batch_size: i64,
    pub(crate) max_batches_per_table: u64,
    pub(crate) batch_delay_ms: u64,
    pub(crate) interval_seconds: u64,
    pub(crate) start_delay_seconds: u64,
    pub(crate) statement_timeout_seconds: u64,
    pub(crate) lock_timeout_seconds: u64,
}

impl RetentionConfig {
    fn from_env() -> Self {
        Self::from_lookup(|name| std::env::var(name).ok())
    }

    fn from_lookup<F>(lookup: F) -> Self
    where
        F: Fn(&str) -> Option<String>,
    {
        Self {
            completed_task_minutes: lookup_u64(&lookup, "COMPLETED_TASK_RETENTION_MINUTES", 20)
                .clamp(5, 24 * 60 * 30),
            tasks_completed_hourly_days: lookup_u64(
                &lookup,
                "TASKS_COMPLETED_HOURLY_RETENTION_DAYS",
                30,
            )
            .clamp(7, 365),
            failed_task_days: lookup_u64(&lookup, "FAILED_TASK_RETENTION_DAYS", 14).clamp(1, 365),
            stale_processing_task_hours: lookup_u64(&lookup, "STALE_PROCESSING_TASK_HOURS", 24)
                .clamp(1, 24 * 30),
            task_attempt_hours: lookup_u64(&lookup, "TASK_ATTEMPT_RETENTION_HOURS", 48)
                .clamp(24, 24 * 30),
            client_usage_days: lookup_u64(&lookup, "API_KEY_CLIENT_USAGE_RETENTION_DAYS", 90)
                .clamp(7, 365),
            shadow_event_days: lookup_u64(&lookup, "API_KEY_SHADOW_EVENTS_RETENTION_DAYS", 90)
                .clamp(7, 365),
            worker_instance_stale_days: lookup_u64(&lookup, "WORKER_INSTANCE_RETENTION_DAYS", 7)
                .clamp(1, 90),
            batch_size: lookup_u64(&lookup, "DATABASE_RETENTION_BATCH_SIZE", 5_000)
                .clamp(1_000, 10_000) as i64,
            max_batches_per_table: lookup_u64(&lookup, "DATABASE_RETENTION_MAX_BATCHES", 5)
                .clamp(1, 20),
            batch_delay_ms: lookup_u64(
                &lookup,
                "DATABASE_RETENTION_BATCH_DELAY_MILLISECONDS",
                1_000,
            )
            .clamp(100, 30_000),
            interval_seconds: lookup_u64(&lookup, "DATABASE_RETENTION_INTERVAL_SECONDS", 3 * 60)
                .clamp(30, 24 * 60 * 60),
            start_delay_seconds: lookup_u64(
                &lookup,
                "DATABASE_RETENTION_START_DELAY_SECONDS",
                5 * 60,
            )
            .clamp(5, 24 * 60 * 60),
            statement_timeout_seconds: lookup_u64(
                &lookup,
                "DATABASE_RETENTION_STATEMENT_TIMEOUT_SECONDS",
                30,
            )
            .clamp(5, 15 * 60),
            lock_timeout_seconds: lookup_u64(&lookup, "DATABASE_RETENTION_LOCK_TIMEOUT_SECONDS", 2)
                .clamp(1, 60),
        }
    }
}

#[derive(Default, Debug)]
struct RetentionStats {
    completed_tasks: u64,
    tasks_completed_hourly_rows: u64,
    failed_tasks: u64,
    stale_processing_tasks: u64,
    task_attempts: u64,
    expired_shadowed_ips: u64,
    client_usage_rows: u64,
    shadow_events: u64,
    stale_worker_instances: u64,
    baselines_updated: u64,
}

impl RetentionStats {
    fn total(&self) -> u64 {
        self.completed_tasks
            + self.tasks_completed_hourly_rows
            + self.failed_tasks
            + self.task_attempts
            + self.expired_shadowed_ips
            + self.client_usage_rows
            + self.shadow_events
            + self.stale_worker_instances
    }
}

fn lookup_u64<F>(lookup: &F, name: &str, default: u64) -> u64
where
    F: Fn(&str) -> Option<String>,
{
    lookup(name)
        .and_then(|value| value.parse::<u64>().ok())
        .unwrap_or(default)
}

pub(crate) async fn run_retention_task(pool: PgPool) {
    let config = RetentionConfig::from_env();
    info!(
        "Starting database retention (completed_tasks={}m, tasks_completed_hourly={}d, failed_tasks={}d, task_attempts={}h, batch={}, max_batches={}, batch_delay={}ms, interval={}s)",
        config.completed_task_minutes,
        config.tasks_completed_hourly_days,
        config.failed_task_days,
        config.task_attempt_hours,
        config.batch_size,
        config.max_batches_per_table,
        config.batch_delay_ms,
        config.interval_seconds,
    );

    tokio::time::sleep(tokio::time::Duration::from_secs(config.start_delay_seconds)).await;

    loop {
        match run_retention_cycle(&pool, config).await {
            Ok(stats)
                if stats.total() > 0
                    || stats.stale_processing_tasks > 0
                    || stats.baselines_updated > 0 =>
            {
                info!(
                    "Database retention deleted {} rows (completed_tasks={}, tasks_completed_hourly={}, failed_tasks={}, task_attempts={}, shadowed_ips={}, client_usage={}, shadow_events={}, stale_worker_instances={}), recovered {} stale processing tasks, updated {} api_key baselines",
                    stats.total(),
                    stats.completed_tasks,
                    stats.tasks_completed_hourly_rows,
                    stats.failed_tasks,
                    stats.task_attempts,
                    stats.expired_shadowed_ips,
                    stats.client_usage_rows,
                    stats.shadow_events,
                    stats.stale_worker_instances,
                    stats.stale_processing_tasks,
                    stats.baselines_updated,
                )
            }
            Ok(_) => info!("Database retention found no expired rows"),
            Err(error) => warn!("Database retention cycle failed: {}", error),
        }

        tokio::time::sleep(tokio::time::Duration::from_secs(config.interval_seconds)).await;
    }
}

async fn run_retention_cycle(
    pool: &PgPool,
    config: RetentionConfig,
) -> Result<RetentionStats, sqlx::Error> {
    let lock_name = super::HEAVY_DATABASE_MAINTENANCE_LOCK;
    let Some(mut conn) = super::acquire_maintenance_connection(pool, lock_name).await else {
        return Ok(RetentionStats::default());
    };

    let previous_timeouts = super::current_timeout_settings(&mut conn).await.ok();
    let result = async {
        super::set_maintenance_timeouts(
            &mut conn,
            config.statement_timeout_seconds,
            config.lock_timeout_seconds,
        )
        .await?;

        Ok(RetentionStats {
            completed_tasks: delete_completed_tasks(&mut conn, config).await?,
            tasks_completed_hourly_rows: delete_old_tasks_completed_hourly(&mut conn, config)
                .await?,
            failed_tasks: delete_failed_tasks(&mut conn, config).await?,
            stale_processing_tasks: recover_stale_processing_tasks(&mut conn, config).await?,
            task_attempts: delete_task_attempts(&mut conn, config).await?,
            expired_shadowed_ips: delete_expired_shadowed_ips(&mut conn, config).await?,
            client_usage_rows: delete_old_client_usage(&mut conn, config).await?,
            shadow_events: delete_old_shadow_events(&mut conn, config).await?,
            stale_worker_instances: delete_stale_worker_instances(&mut conn, config).await?,
            baselines_updated: refresh_api_key_baselines(&mut conn).await?,
        })
    }
    .await;

    if let Some((statement_timeout, lock_timeout)) = previous_timeouts {
        super::restore_timeout_settings(&mut conn, &statement_timeout, &lock_timeout).await;
    }
    super::release_maintenance_lock(&mut conn, lock_name).await;
    result
}

async fn delete_completed_tasks(
    conn: &mut PoolConnection<Postgres>,
    config: RetentionConfig,
) -> Result<u64, sqlx::Error> {
    delete_in_batches(conn, config, |conn, batch_size| {
        Box::pin(async move {
            sqlx::query(
                r#"
                WITH doomed AS (
                    SELECT id
                    FROM tasks
                    WHERE status = 'completed'
                      AND updated_at < CURRENT_TIMESTAMP
                          - ($1::bigint * interval '1 minute')
                    ORDER BY updated_at, id
                    LIMIT $2
                    FOR UPDATE SKIP LOCKED
                )
                DELETE FROM tasks AS task
                USING doomed
                WHERE task.id = doomed.id
                "#,
            )
            .bind(config.completed_task_minutes as i64)
            .bind(batch_size)
            .execute(&mut **conn)
            .await
            .map(|result| result.rows_affected())
        })
    })
    .await
}

pub(crate) async fn delete_old_tasks_completed_hourly(
    conn: &mut PoolConnection<Postgres>,
    config: RetentionConfig,
) -> Result<u64, sqlx::Error> {
    if !table_exists(conn, "tasks_completed_hourly").await? {
        return Ok(0);
    }

    sqlx::query(
        r#"
        DELETE FROM tasks_completed_hourly
        WHERE hour < date_trunc('hour', NOW() - ($1::bigint * interval '1 day'), 'UTC')
        "#,
    )
    .bind(config.tasks_completed_hourly_days as i64)
    .execute(&mut **conn)
    .await
    .map(|result| result.rows_affected())
}

async fn delete_failed_tasks(
    conn: &mut PoolConnection<Postgres>,
    config: RetentionConfig,
) -> Result<u64, sqlx::Error> {
    delete_in_batches(conn, config, |conn, batch_size| {
        Box::pin(async move {
            sqlx::query(
                r#"
                WITH doomed AS (
                    SELECT id
                    FROM tasks
                    WHERE status = 'failed'
                      AND COALESCE(updated_at, created_at) < CURRENT_TIMESTAMP
                          - ($1::bigint * interval '1 day')
                    ORDER BY COALESCE(updated_at, created_at), id
                    LIMIT $2
                    FOR UPDATE SKIP LOCKED
                )
                DELETE FROM tasks AS task
                USING doomed
                WHERE task.id = doomed.id
                "#,
            )
            .bind(config.failed_task_days as i64)
            .bind(batch_size)
            .execute(&mut **conn)
            .await
            .map(|result| result.rows_affected())
        })
    })
    .await
}

async fn recover_stale_processing_batch(
    conn: &mut sqlx::PgConnection,
    stale_hours: i64,
    batch_size: i64,
) -> Result<u64, sqlx::Error> {
    sqlx::query(
        r#"
        WITH doomed AS (
            SELECT id
            FROM tasks
            WHERE status = 'processing'
              AND COALESCE(updated_at, created_at) < CURRENT_TIMESTAMP
                  - ($1::bigint * interval '1 hour')
            ORDER BY COALESCE(updated_at, created_at), id
            LIMIT $2
            FOR UPDATE SKIP LOCKED
        )
        UPDATE tasks AS task
        SET status = 'failed',
            error_message = COALESCE(
                NULLIF(task.error_message, ''),
                'recovered stale processing task'
            ),
            updated_at = CURRENT_TIMESTAMP
        FROM doomed
        WHERE task.id = doomed.id
        "#,
    )
    .bind(stale_hours)
    .bind(batch_size)
    .execute(conn)
    .await
    .map(|result| result.rows_affected())
}

pub(crate) async fn recover_stale_processing_tasks(
    conn: &mut PoolConnection<Postgres>,
    config: RetentionConfig,
) -> Result<u64, sqlx::Error> {
    if !table_exists(conn, "tasks").await? {
        return Ok(0);
    }

    let stale_hours = config.stale_processing_task_hours as i64;
    delete_in_batches(conn, config, |conn, batch_size| {
        Box::pin(async move { recover_stale_processing_batch(conn, stale_hours, batch_size).await })
    })
    .await
}

#[allow(dead_code)]
pub(crate) async fn count_stale_processing_tasks(
    pool: &PgPool,
    stale_hours: u64,
) -> Result<i64, sqlx::Error> {
    let exists: bool = sqlx::query_scalar("SELECT to_regclass('tasks') IS NOT NULL")
        .fetch_one(pool)
        .await?;
    if !exists {
        return Ok(0);
    }

    sqlx::query_scalar(
        r#"
        SELECT COUNT(*)::bigint
        FROM tasks
        WHERE status = 'processing'
          AND COALESCE(updated_at, created_at) < CURRENT_TIMESTAMP
              - ($1::bigint * interval '1 hour')
        "#,
    )
    .bind(stale_hours.clamp(1, 24 * 30) as i64)
    .fetch_one(pool)
    .await
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) async fn recover_zombie_processing_tasks(
    pool: &PgPool,
    stale_hours: u64,
) -> Result<u64, sqlx::Error> {
    let exists: bool = sqlx::query_scalar("SELECT to_regclass('tasks') IS NOT NULL")
        .fetch_one(pool)
        .await?;
    if !exists {
        return Ok(0);
    }

    let clamped_hours = stale_hours.clamp(1, 24 * 30) as i64;
    let batch_size = 1_000_i64;
    let mut total = 0_u64;
    loop {
        let mut conn = pool.acquire().await?;
        let recovered =
            recover_stale_processing_batch(&mut conn, clamped_hours, batch_size).await?;
        total += recovered;
        if recovered < batch_size as u64 {
            break;
        }
    }
    Ok(total)
}

async fn delete_task_attempts(
    conn: &mut PoolConnection<Postgres>,
    config: RetentionConfig,
) -> Result<u64, sqlx::Error> {
    let table_exists: bool =
        sqlx::query_scalar("SELECT to_regclass('public.task_attempts') IS NOT NULL")
            .fetch_one(&mut **conn)
            .await?;
    if !table_exists {
        return Ok(0);
    }

    // Keep selection and deletion as two bounded statements. On large attempt
    // tables PostgreSQL otherwise prefers a hash join that sequentially scans
    // the entire table for every small DELETE batch. The first statement uses
    // idx_task_attempts_created_at; the second uses the primary key.
    let mut total = 0;
    for batch_index in 0..config.max_batches_per_table {
        let ids: Vec<i64> = sqlx::query_scalar(
            r#"
            SELECT id
            FROM task_attempts
            WHERE created_at < CURRENT_TIMESTAMP
                - ($1::bigint * interval '1 hour')
            ORDER BY created_at, id
            LIMIT $2
            "#,
        )
        .bind(config.task_attempt_hours as i64)
        .bind(config.batch_size)
        .fetch_all(&mut **conn)
        .await?;

        if ids.is_empty() {
            break;
        }

        let selected = ids.len() as u64;
        let deleted = sqlx::query("DELETE FROM task_attempts WHERE id = ANY($1::bigint[])")
            .bind(&ids)
            .execute(&mut **conn)
            .await?
            .rows_affected();
        total += deleted;

        if selected < config.batch_size as u64 {
            break;
        }
        if batch_index + 1 < config.max_batches_per_table {
            tokio::time::sleep(tokio::time::Duration::from_millis(config.batch_delay_ms)).await;
        }
    }
    Ok(total)
}

async fn delete_in_batches<F>(
    conn: &mut PoolConnection<Postgres>,
    config: RetentionConfig,
    mut delete_batch: F,
) -> Result<u64, sqlx::Error>
where
    F: for<'a> FnMut(
        &'a mut PoolConnection<Postgres>,
        i64,
    ) -> std::pin::Pin<
        Box<dyn std::future::Future<Output = Result<u64, sqlx::Error>> + Send + 'a>,
    >,
{
    let mut total = 0;
    for batch_index in 0..config.max_batches_per_table {
        let deleted = delete_batch(conn, config.batch_size).await?;
        total += deleted;
        if deleted < config.batch_size as u64 {
            break;
        }
        if batch_index + 1 < config.max_batches_per_table {
            tokio::time::sleep(tokio::time::Duration::from_millis(config.batch_delay_ms)).await;
        }
    }
    Ok(total)
}

async fn table_exists(
    conn: &mut PoolConnection<Postgres>,
    table_name: &str,
) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(table_name)
        .fetch_one(&mut **conn)
        .await
}

pub(crate) async fn delete_expired_shadowed_ips(
    conn: &mut PoolConnection<Postgres>,
    config: RetentionConfig,
) -> Result<u64, sqlx::Error> {
    if !table_exists(conn, "shadowed_ips").await? {
        return Ok(0);
    }

    delete_in_batches(conn, config, |conn, batch_size| {
        Box::pin(async move {
            sqlx::query(
                r#"
                WITH doomed AS (
                    SELECT client_ip
                    FROM shadowed_ips
                    WHERE expires_at < NOW()
                    ORDER BY expires_at
                    LIMIT $1
                    FOR UPDATE SKIP LOCKED
                )
                DELETE FROM shadowed_ips s
                USING doomed
                WHERE s.client_ip = doomed.client_ip
                "#,
            )
            .bind(batch_size)
            .execute(&mut **conn)
            .await
            .map(|result| result.rows_affected())
        })
    })
    .await
}

pub(crate) async fn delete_old_client_usage(
    conn: &mut PoolConnection<Postgres>,
    config: RetentionConfig,
) -> Result<u64, sqlx::Error> {
    if !table_exists(conn, "api_key_client_usage").await? {
        return Ok(0);
    }

    let retention_days = config.client_usage_days as i32;
    delete_in_batches(conn, config, |conn, batch_size| {
        Box::pin(async move {
            sqlx::query(
                r#"
                WITH doomed AS (
                    SELECT api_key_id, date, client_ip, user_agent
                    FROM api_key_client_usage
                    WHERE date < CURRENT_DATE - $1::integer
                    ORDER BY date
                    LIMIT $2
                    FOR UPDATE SKIP LOCKED
                )
                DELETE FROM api_key_client_usage u
                USING doomed
                WHERE u.api_key_id = doomed.api_key_id
                  AND u.date = doomed.date
                  AND u.client_ip = doomed.client_ip
                  AND u.user_agent = doomed.user_agent
                "#,
            )
            .bind(retention_days)
            .bind(batch_size)
            .execute(&mut **conn)
            .await
            .map(|result| result.rows_affected())
        })
    })
    .await
}

pub(crate) async fn delete_old_shadow_events(
    conn: &mut PoolConnection<Postgres>,
    config: RetentionConfig,
) -> Result<u64, sqlx::Error> {
    if !table_exists(conn, "api_key_shadow_events").await? {
        return Ok(0);
    }

    let retention_days = config.shadow_event_days as i64;
    delete_in_batches(conn, config, |conn, batch_size| {
        Box::pin(async move {
            sqlx::query(
                r#"
                WITH doomed AS (
                    SELECT id
                    FROM api_key_shadow_events
                    WHERE created_at < NOW() - ($1::bigint * interval '1 day')
                    ORDER BY created_at, id
                    LIMIT $2
                    FOR UPDATE SKIP LOCKED
                )
                DELETE FROM api_key_shadow_events e
                USING doomed
                WHERE e.id = doomed.id
                "#,
            )
            .bind(retention_days)
            .bind(batch_size)
            .execute(&mut **conn)
            .await
            .map(|result| result.rows_affected())
        })
    })
    .await
}

pub(crate) async fn delete_stale_worker_instances(
    conn: &mut PoolConnection<Postgres>,
    config: RetentionConfig,
) -> Result<u64, sqlx::Error> {
    if !table_exists(conn, "worker_instances").await? {
        return Ok(0);
    }

    let retention_days = config.worker_instance_stale_days as i64;
    delete_in_batches(conn, config, |conn, batch_size| {
        Box::pin(async move {
            sqlx::query(
                r#"
                WITH doomed AS (
                    SELECT instance_id
                    FROM worker_instances
                    WHERE last_heartbeat_at < CURRENT_TIMESTAMP - ($1::bigint * interval '1 day')
                    ORDER BY last_heartbeat_at, instance_id
                    LIMIT $2
                    FOR UPDATE SKIP LOCKED
                )
                DELETE FROM worker_instances w
                USING doomed
                WHERE w.instance_id = doomed.instance_id
                "#,
            )
            .bind(retention_days)
            .bind(batch_size)
            .execute(&mut **conn)
            .await
            .map(|result| result.rows_affected())
        })
    })
    .await
}

/// Refresh `api_keys.baseline_daily_requests` from the trailing 14-active-day
/// median of clean (non-shadow) scrape-surface requests per user, skipping
/// `CURRENT_DATE` and any day where `shadow_requests > 0` so a spike never
/// inflates its own baseline.
pub(crate) async fn refresh_api_key_baselines(
    conn: &mut PoolConnection<Postgres>,
) -> Result<u64, sqlx::Error> {
    let has_columns: bool = sqlx::query_scalar(
        r#"
        SELECT EXISTS (
            SELECT 1
            FROM pg_attribute
            WHERE attrelid = to_regclass('api_keys')
              AND attname = 'baseline_daily_requests'
              AND NOT attisdropped
        ) AND EXISTS (
            SELECT 1
            FROM pg_attribute
            WHERE attrelid = to_regclass('api_key_usage')
              AND attname = 'shadow_requests'
              AND NOT attisdropped
        )
        "#,
    )
    .fetch_one(&mut **conn)
    .await?;
    if !has_columns {
        return Ok(0);
    }

    let updated = sqlx::query(
        r#"
        WITH daily_user_scrape AS (
            SELECT
                k.user_id,
                u.date,
                SUM(u.requests)::BIGINT AS daily_reqs,
                ROW_NUMBER() OVER (PARTITION BY k.user_id ORDER BY u.date DESC) AS rn
            FROM api_key_usage u
            JOIN api_keys k ON k.id = u.api_key_id
            WHERE u.date < CURRENT_DATE
              AND (
                  (u.endpoint LIKE 'GET /api/v4/circles%' AND u.endpoint <> 'GET /api/v4/circles/rank-thresholds')
                  OR u.endpoint LIKE 'GET /api/v4/rankings/%'
                  OR u.endpoint LIKE 'GET /api/v4/user/profile%'
                  OR u.endpoint LIKE 'GET /api/v3/search%'
                  OR u.endpoint LIKE 'GET /api/v4/shame%'
              )
            GROUP BY k.user_id, u.date
            HAVING SUM(u.shadow_requests) = 0
        ),
        user_medians AS (
            SELECT
                user_id,
                PERCENTILE_CONT(0.5) WITHIN GROUP (ORDER BY daily_reqs)::BIGINT AS median_daily
            FROM daily_user_scrape
            WHERE rn <= 14
            GROUP BY user_id
            HAVING COUNT(*) >= 7
        )
        UPDATE api_keys k
        SET baseline_daily_requests = m.median_daily
        FROM user_medians m
        WHERE k.user_id = m.user_id
          AND k.baseline_daily_requests IS DISTINCT FROM m.median_daily
        "#,
    )
    .execute(&mut **conn)
    .await?
    .rows_affected();

    Ok(updated)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retention_defaults_preserve_the_rolling_day_metric() {
        let config = RetentionConfig::from_lookup(|_| None);

        assert_eq!(config.completed_task_minutes, 20);
        assert_eq!(config.tasks_completed_hourly_days, 30);
        assert!(config.tasks_completed_hourly_days >= 7);
        assert!(config.batch_size <= 10_000);
        assert!(config.max_batches_per_table <= 20);
        assert_eq!(config.client_usage_days, 90);
        assert_eq!(config.shadow_event_days, 90);
        assert_eq!(config.worker_instance_stale_days, 7);

        let rows_per_cycle = (config.batch_size as u64) * config.max_batches_per_table;
        let cycles_per_day = (24 * 60 * 60) / config.interval_seconds;
        let daily_capacity = rows_per_cycle * cycles_per_day;
        assert!(
            daily_capacity >= 1_500_000,
            "default retention capacity ({daily_capacity}/day) must outpace task churn"
        );
    }

    #[test]
    fn completed_task_retention_minutes_parses_and_clamps() {
        let custom = RetentionConfig::from_lookup(|name| match name {
            "COMPLETED_TASK_RETENTION_MINUTES" => Some("15".to_string()),
            "TASKS_COMPLETED_HOURLY_RETENTION_DAYS" => Some("45".to_string()),
            _ => None,
        });
        assert_eq!(custom.completed_task_minutes, 15);
        assert_eq!(custom.tasks_completed_hourly_days, 45);

        let clamped_low = RetentionConfig::from_lookup(|name| match name {
            "COMPLETED_TASK_RETENTION_MINUTES" => Some("0".to_string()),
            "TASKS_COMPLETED_HOURLY_RETENTION_DAYS" => Some("1".to_string()),
            _ => None,
        });
        assert_eq!(clamped_low.completed_task_minutes, 5);
        assert_eq!(clamped_low.tasks_completed_hourly_days, 7);

        let clamped_high = RetentionConfig::from_lookup(|name| match name {
            "COMPLETED_TASK_RETENTION_MINUTES" => Some("999999".to_string()),
            "TASKS_COMPLETED_HOURLY_RETENTION_DAYS" => Some("9999".to_string()),
            _ => None,
        });
        assert_eq!(clamped_high.completed_task_minutes, 24 * 60 * 30);
        assert_eq!(clamped_high.tasks_completed_hourly_days, 365);

        let legacy_hours_ignored = RetentionConfig::from_lookup(|name| match name {
            "COMPLETED_TASK_RETENTION_HOURS" => Some("36".to_string()),
            _ => None,
        });
        assert_eq!(legacy_hours_ignored.completed_task_minutes, 20);
        assert_eq!(legacy_hours_ignored.stale_processing_task_hours, 24);

        let stale_custom = RetentionConfig::from_lookup(|name| match name {
            "STALE_PROCESSING_TASK_HOURS" => Some("12".to_string()),
            _ => None,
        });
        assert_eq!(stale_custom.stale_processing_task_hours, 12);

        let stale_clamped_low = RetentionConfig::from_lookup(|name| match name {
            "STALE_PROCESSING_TASK_HOURS" => Some("0".to_string()),
            _ => None,
        });
        assert_eq!(stale_clamped_low.stale_processing_task_hours, 1);

        let stale_clamped_high = RetentionConfig::from_lookup(|name| match name {
            "STALE_PROCESSING_TASK_HOURS" => Some("99999".to_string()),
            _ => None,
        });
        assert_eq!(stale_clamped_high.stale_processing_task_hours, 24 * 30);
    }

    #[tokio::test]
    #[ignore = "requires ACCOUNT_TEST_DATABASE_URL"]
    async fn recover_zombie_processing_tasks_marks_only_stale_rows_failed() -> anyhow::Result<()> {
        let schema = crate::handlers::test_support::TestSchema::create().await?;
        let db = &schema.db;

        sqlx::raw_sql(
            r#"
            CREATE TABLE tasks (
                id SERIAL PRIMARY KEY,
                task_type TEXT NOT NULL,
                task_data JSONB NOT NULL,
                priority INT NOT NULL DEFAULT 0,
                status TEXT NOT NULL,
                created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
                updated_at TIMESTAMP,
                worker_id TEXT,
                error_message TEXT,
                account_id TEXT
            );
            CREATE UNIQUE INDEX idx_tasks_active_unique
                ON tasks (task_type, task_data)
                WHERE status IN ('pending', 'processing');
            "#,
        )
        .execute(db)
        .await?;

        sqlx::query(
            r#"
            INSERT INTO tasks (task_type, task_data, status, created_at, updated_at)
            VALUES
                ('friend/search', '{"id":"1"}'::jsonb, 'processing', CURRENT_TIMESTAMP - interval '48 hours', CURRENT_TIMESTAMP - interval '30 hours'),
                ('friend/search', '{"id":"2"}'::jsonb, 'processing', CURRENT_TIMESTAMP - interval '48 hours', NULL),
                ('friend/search', '{"id":"3"}'::jsonb, 'processing', CURRENT_TIMESTAMP - interval '2 hours', CURRENT_TIMESTAMP - interval '1 hour'),
                ('friend/search', '{"id":"4"}'::jsonb, 'pending', CURRENT_TIMESTAMP - interval '48 hours', CURRENT_TIMESTAMP - interval '48 hours')
            "#,
        )
        .execute(db)
        .await?;

        assert_eq!(count_stale_processing_tasks(db, 24).await?, 2);
        let recovered = recover_zombie_processing_tasks(db, 24).await?;
        assert_eq!(recovered, 2);
        assert_eq!(count_stale_processing_tasks(db, 24).await?, 0);

        let statuses: Vec<(String, String, Option<String>)> =
            sqlx::query_as("SELECT task_data->>'id', status, error_message FROM tasks ORDER BY id")
                .fetch_all(db)
                .await?;
        assert_eq!(
            statuses,
            vec![
                (
                    "1".to_string(),
                    "failed".to_string(),
                    Some("recovered stale processing task".to_string()),
                ),
                (
                    "2".to_string(),
                    "failed".to_string(),
                    Some("recovered stale processing task".to_string()),
                ),
                ("3".to_string(), "processing".to_string(), None),
                ("4".to_string(), "pending".to_string(), None),
            ]
        );

        schema.drop().await?;
        Ok(())
    }
}
