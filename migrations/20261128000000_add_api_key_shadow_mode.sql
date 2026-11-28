-- Shadow-mode state, trust-tier tracking & latest client metadata on api_keys
ALTER TABLE api_keys
    ADD COLUMN IF NOT EXISTS shadow_mode BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN IF NOT EXISTS shadow_reason TEXT,
    ADD COLUMN IF NOT EXISTS shadowed_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS active_days INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_active_date DATE,
    ADD COLUMN IF NOT EXISTS baseline_daily_requests BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS created_ip TEXT,
    ADD COLUMN IF NOT EXISTS last_ip TEXT,
    ADD COLUMN IF NOT EXISTS last_user_agent TEXT,
    ADD COLUMN IF NOT EXISTS last_country VARCHAR(8);

CREATE INDEX IF NOT EXISTS idx_api_keys_shadow_mode ON api_keys (id) WHERE shadow_mode = TRUE;
CREATE INDEX IF NOT EXISTS idx_api_keys_user_shadow ON api_keys (user_id) WHERE shadow_mode = TRUE;

-- Backfill active_days and trailing 14-active-day median scrape-surface baseline from api_key_usage
-- so long-standing legit bots immediately start Established with their real usual volume
UPDATE api_keys k
SET active_days = sub.days,
    last_active_date = sub.max_date
FROM (
    SELECT api_key_id, COUNT(DISTINCT date)::INT AS days, MAX(date) AS max_date
    FROM api_key_usage
    GROUP BY api_key_id
) sub
WHERE k.id = sub.api_key_id AND k.active_days = 0;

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
WHERE k.user_id = m.user_id;

-- Persistent tainted-IP table (survives Redis restarts; links burner keys/accounts created from a scraper's IP)
CREATE TABLE IF NOT EXISTS shadowed_ips (
    client_ip      TEXT PRIMARY KEY,
    reason         TEXT NOT NULL,
    source_user_id UUID,
    hit_count      BIGINT NOT NULL DEFAULT 1,
    first_seen_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at   TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at     TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_shadowed_ips_expires_at ON shadowed_ips (expires_at);

-- Enrich existing daily per-endpoint api_key_usage rollup (all new columns have defaults so existing inserts/tests stay compatible)
ALTER TABLE api_key_usage
    ADD COLUMN IF NOT EXISTS shadow_requests BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS archive_requests BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS status_4xx BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS status_5xx BIGINT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS distinct_targets INT NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS first_seen_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_seen_at TIMESTAMPTZ;

-- Compact daily per-(key, IP, User-Agent) rollup:
-- 1 row per unique (api_key_id, date, client_ip, user_agent) even at 200k req/day.
-- Surfaces key sharing, rotating IPs, multi-key abuse from one IP, and User-Agent changes without per-request row bloat.
CREATE TABLE IF NOT EXISTS api_key_client_usage (
    api_key_id       UUID NOT NULL REFERENCES api_keys(id) ON DELETE CASCADE,
    date             DATE NOT NULL DEFAULT CURRENT_DATE,
    client_ip        TEXT NOT NULL,
    user_agent       VARCHAR(160) NOT NULL DEFAULT '',
    country          VARCHAR(8) NOT NULL DEFAULT '',
    asn              INTEGER,
    requests         BIGINT NOT NULL DEFAULT 0,
    shadow_requests  BIGINT NOT NULL DEFAULT 0,
    archive_requests BIGINT NOT NULL DEFAULT 0,
    status_4xx       BIGINT NOT NULL DEFAULT 0,
    status_5xx       BIGINT NOT NULL DEFAULT 0,
    first_seen_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_seen_at     TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (api_key_id, date, client_ip, user_agent)
);

CREATE INDEX IF NOT EXISTS idx_api_key_client_usage_date ON api_key_client_usage (date);
CREATE INDEX IF NOT EXISTS idx_api_key_client_usage_ip_date ON api_key_client_usage (client_ip, date);

-- Bounded audit log of shadow-mode activations/alerts (never stores raw API keys)
CREATE TABLE IF NOT EXISTS api_key_shadow_events (
    id           BIGSERIAL PRIMARY KEY,
    api_key_id   UUID REFERENCES api_keys(id) ON DELETE SET NULL,
    client_ip    TEXT NOT NULL,
    user_agent   VARCHAR(160) NOT NULL DEFAULT '',
    reason       TEXT NOT NULL,
    metrics_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_api_key_shadow_events_created_at ON api_key_shadow_events (created_at);
CREATE INDEX IF NOT EXISTS idx_api_key_shadow_events_api_key_id ON api_key_shadow_events (api_key_id) WHERE api_key_id IS NOT NULL;
