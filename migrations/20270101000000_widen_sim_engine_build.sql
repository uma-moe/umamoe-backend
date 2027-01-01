-- The simulator's engineBuild ("rust-v<version>+resources.<sha256>") is 88 characters. VARCHAR(64) rejected every
-- verification result, so the races stayed pending and were sent to the simulator again every 30 minutes.
-- VARCHAR to TEXT changes only the catalog; no table is rewritten.
SET LOCAL lock_timeout = '5s';

ALTER TABLE IF EXISTS race_replays ALTER COLUMN sim_engine_build TYPE TEXT;
ALTER TABLE IF EXISTS races ALTER COLUMN sim_engine_build TYPE TEXT;
ALTER TABLE IF EXISTS career_races_waiting ALTER COLUMN sim_engine_build TYPE TEXT;
