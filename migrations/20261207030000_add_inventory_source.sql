CREATE TABLE IF NOT EXISTS trainer_inventory_sync (
    account_id VARCHAR(255) NOT NULL,
    region VARCHAR(16) NOT NULL DEFAULT 'global' CHECK (region IN ('global', 'jp')),
    roster_source TEXT CHECK (roster_source IN ('memory', 'login')),
    roster_synced_at TIMESTAMPTZ,
    trainees_source TEXT CHECK (trainees_source IN ('memory', 'login')),
    trainees_synced_at TIMESTAMPTZ,
    PRIMARY KEY (account_id, region)
);
