-- One-time private alpha rollout. Run only on the alpha database, after 20261223020004.
-- Keep existing links and their owner-selected scopes. A retry never resets an override.
BEGIN;

ALTER TABLE training_runs ENABLE TRIGGER training_run_sharing_default;
ALTER TABLE race_replays ENABLE TRIGGER race_replay_sharing_default;

-- Decide private records too, so changing the default cannot publish them on a retry.
WITH defaults AS MATERIALIZED (
    SELECT account_id, companion_default_visibility(account_id) AS setting
    FROM linked_accounts WHERE verification_status = 'verified'
), backfill_runs AS (
    UPDATE training_runs AS target
    SET sharing_decided = TRUE, visibility = defaults.setting, auto_shared = defaults.setting <> 'private',
        redact_trainer = CASE WHEN defaults.setting = 'private' THEN target.redact_trainer
            ELSE defaults.setting = 'unlisted' END,
        share_id = CASE WHEN defaults.setting <> 'private' THEN replace(gen_random_uuid()::text, '-', '') END,
        share_scope = CASE
            WHEN defaults.setting = 'private' THEN target.share_scope
            WHEN run_mode = 'manual' AND has_turn_log AND turn_count > 0 THEN 'full_replay'
            ELSE 'summary_only' END
    FROM defaults
    WHERE defaults.account_id = target.account_id AND NOT sharing_decided AND status = 'completed'
      AND visibility = 'private' AND share_id IS NULL
)
UPDATE race_replays AS target
SET sharing_decided = TRUE, visibility = defaults.setting, auto_shared = defaults.setting <> 'private',
    redact_trainer = CASE WHEN defaults.setting = 'private' THEN target.redact_trainer
        ELSE defaults.setting = 'unlisted' END,
    share_id = CASE WHEN defaults.setting <> 'private' THEN replace(gen_random_uuid()::text, '-', '') END
FROM defaults
WHERE defaults.account_id = target.account_id AND NOT sharing_decided AND visibility = 'private' AND share_id IS NULL;

COMMIT;
