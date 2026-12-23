CREATE OR REPLACE FUNCTION companion_default_visibility(trainer_id text)
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT CASE
        WHEN NOT EXISTS (
            SELECT 1
            FROM linked_accounts l
            WHERE l.account_id = trainer_id
              AND l.verification_status = 'verified'
        ) THEN 'private'
        WHEN EXISTS (
            SELECT 1
            FROM user_privacy_settings p
            WHERE p.account_id = trainer_id
              AND (
                  p.profile_hidden
                  OR p.hidden_sections && ARRAY['private_new_uploads', 'private_new_runs', 'private_new_replays']
              )
        ) THEN 'private'
        WHEN EXISTS (
            SELECT 1
            FROM user_privacy_settings p
            WHERE p.account_id = trainer_id
              AND p.hidden_sections && ARRAY['unlisted_new_uploads', 'unlisted_new_runs', 'unlisted_new_replays']
        ) THEN 'unlisted'
        ELSE 'public'
    END
$$;

CREATE OR REPLACE FUNCTION set_run_sharing_default() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.sharing_decided THEN
        RETURN NEW;
    END IF;
    IF NEW.share_id IS NOT NULL OR NEW.visibility <> 'private' THEN
        NEW.sharing_decided := TRUE;
        RETURN NEW;
    END IF;
    IF NEW.status IS DISTINCT FROM 'completed' THEN
        RETURN NEW;
    END IF;

    IF TG_OP = 'UPDATE' AND OLD.status = 'completed' THEN
        RETURN NEW;
    END IF;

    NEW.sharing_decided := TRUE;
    NEW.visibility := companion_default_visibility(NEW.account_id);
    IF NEW.visibility <> 'private' THEN
        NEW.auto_shared := FALSE;
        NEW.redact_trainer := NEW.visibility = 'unlisted';
        NEW.share_id := NULL;
        NEW.share_scope := CASE WHEN NEW.run_mode = 'manual' AND NEW.has_turn_log AND NEW.turn_count > 0
            THEN 'full_replay' ELSE 'summary_only' END;
    END IF;
    RETURN NEW;
END
$$;

CREATE OR REPLACE FUNCTION set_replay_sharing_default() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.sharing_decided THEN
        RETURN NEW;
    END IF;

    NEW.sharing_decided := TRUE;
    IF NEW.visibility <> 'private' OR NEW.share_id IS NOT NULL THEN
        RETURN NEW;
    END IF;

    NEW.visibility := companion_default_visibility(NEW.account_id);
    IF NEW.visibility <> 'private' THEN
        NEW.auto_shared := FALSE;
        NEW.redact_trainer := NEW.visibility = 'unlisted';
        NEW.share_id := NULL;
    END IF;
    RETURN NEW;
END
$$;

ALTER TABLE training_runs ENABLE TRIGGER training_run_sharing_default;
ALTER TABLE race_replays ENABLE TRIGGER race_replay_sharing_default;

WITH defaults AS MATERIALIZED (
    SELECT DISTINCT account_id, companion_default_visibility(account_id) AS setting
    FROM linked_accounts
    WHERE verification_status = 'verified'
), backfill_runs AS (
    UPDATE training_runs AS target
    SET sharing_decided = TRUE,
        visibility = defaults.setting,
        auto_shared = FALSE,
        redact_trainer = CASE
            WHEN defaults.setting = 'private' THEN target.redact_trainer
            ELSE defaults.setting = 'unlisted'
        END,
        share_scope = CASE
            WHEN defaults.setting = 'private' THEN target.share_scope
            WHEN run_mode = 'manual' AND has_turn_log AND turn_count > 0 THEN 'full_replay'
            ELSE 'summary_only'
        END
    FROM defaults
    WHERE defaults.account_id = target.account_id
      AND NOT sharing_decided
      AND status = 'completed'
      AND visibility = 'private'
      AND share_id IS NULL
)
UPDATE race_replays AS target
SET sharing_decided = TRUE,
    visibility = defaults.setting,
    auto_shared = FALSE,
    redact_trainer = CASE
        WHEN defaults.setting = 'private' THEN target.redact_trainer
        ELSE defaults.setting = 'unlisted'
    END
FROM defaults
WHERE defaults.account_id = target.account_id
  AND NOT sharing_decided
  AND visibility = 'private'
  AND share_id IS NULL;
