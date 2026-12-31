CREATE TABLE IF NOT EXISTS tasks_completed_hourly (
    hour TIMESTAMPTZ(0) PRIMARY KEY,
    completed_count BIGINT NOT NULL DEFAULT 0
);

INSERT INTO tasks_completed_hourly (hour, completed_count)
SELECT
    date_trunc('hour', (updated_at AT TIME ZONE 'UTC'), 'UTC')::timestamptz(0) AS hour,
    COUNT(*)::bigint AS completed_count
FROM tasks
WHERE status = 'completed'
  AND updated_at >= date_trunc('hour', NOW() AT TIME ZONE 'UTC') - INTERVAL '24 hours'
  AND updated_at < date_trunc('hour', NOW() AT TIME ZONE 'UTC')
GROUP BY 1
ON CONFLICT (hour) DO NOTHING;

DROP MATERIALIZED VIEW IF EXISTS stats_counts;

CREATE MATERIALIZED VIEW stats_counts AS
WITH totals AS (
  SELECT
    (SELECT COUNT(*) FROM trainer) AS trainer_count,
    (SELECT COUNT(*) FROM team_stadium) AS umas_tracked
)
SELECT
  1::smallint AS singleton_key,
  (SELECT COALESCE(SUM(completed_count), 0)::bigint
   FROM tasks_completed_hourly
   WHERE hour >= date_trunc('hour', NOW() - INTERVAL '24 hours', 'UTC')
  ) AS tasks_24h,
  (SELECT COUNT(*) FROM trainer
   WHERE last_updated >= NOW() - INTERVAL '24 hours'
  ) AS accounts_24h,
  totals.trainer_count,
  totals.trainer_count AS accounts_7d,
  totals.umas_tracked,
  NOW() AS last_refreshed
FROM totals;

CREATE UNIQUE INDEX idx_stats_counts_singleton ON stats_counts (singleton_key);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'honsemoe') THEN
        GRANT SELECT ON tasks_completed_hourly, stats_counts TO honsemoe;
    END IF;
    IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'umamoe_analytics') THEN
        GRANT SELECT ON tasks_completed_hourly, stats_counts TO umamoe_analytics;
    END IF;
END
$$;
