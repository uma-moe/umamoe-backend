SET LOCAL lock_timeout = '5s';

CREATE TABLE IF NOT EXISTS storage_copy_state (
    name TEXT PRIMARY KEY,
    position UUID,
    done BIGINT NOT NULL DEFAULT 0,
    finished_at TIMESTAMPTZ(0)
);

CREATE TABLE IF NOT EXISTS storage_copy_failures (
    name TEXT NOT NULL,
    id UUID NOT NULL,
    reason TEXT NOT NULL,
    tried_at TIMESTAMPTZ(0) NOT NULL DEFAULT NOW(),
    PRIMARY KEY (name, id)
);
