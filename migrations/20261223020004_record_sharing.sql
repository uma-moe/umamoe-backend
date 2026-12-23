-- Automatic links use the authenticated records reader. Explicit links use their saved snapshot.
ALTER TABLE training_runs
    ADD COLUMN auto_shared BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN sharing_decided BOOLEAN NOT NULL DEFAULT FALSE;
ALTER TABLE race_replays
    ADD COLUMN auto_shared BOOLEAN NOT NULL DEFAULT FALSE,
    ADD COLUMN sharing_decided BOOLEAN NOT NULL DEFAULT FALSE;

CREATE FUNCTION companion_default_visibility(trainer_id text)
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT COALESCE((
        SELECT CASE
            -- Older clients stored separate choices. The more restrictive one applies to both.
            WHEN p.hidden_sections && ARRAY['private_new_uploads', 'private_new_runs', 'private_new_replays']
                THEN 'private'
            WHEN p.hidden_sections && ARRAY['unlisted_new_uploads', 'unlisted_new_runs', 'unlisted_new_replays']
                THEN 'unlisted'
            ELSE 'public'
        END
        FROM linked_accounts l
        LEFT JOIN user_privacy_settings p ON p.account_id = l.account_id
        WHERE l.account_id = trainer_id AND l.verification_status = 'verified'
          AND NOT COALESCE(p.profile_hidden, FALSE)
    ), 'private')
$$;

CREATE FUNCTION set_run_sharing_default() RETURNS trigger LANGUAGE plpgsql AS $$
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

    -- Apply once, including when a live run finishes through ON CONFLICT DO UPDATE.
    NEW.sharing_decided := TRUE;
    NEW.visibility := companion_default_visibility(NEW.account_id);
    IF NEW.visibility <> 'private' THEN
        NEW.auto_shared := TRUE;
        NEW.redact_trainer := NEW.visibility = 'unlisted';
        NEW.share_id := replace(gen_random_uuid()::text, '-', '');
        NEW.share_scope := CASE WHEN NEW.run_mode = 'manual' AND NEW.has_turn_log AND NEW.turn_count > 0
            THEN 'full_replay' ELSE 'summary_only' END;
    END IF;
    RETURN NEW;
END
$$;

CREATE FUNCTION set_replay_sharing_default() RETURNS trigger LANGUAGE plpgsql AS $$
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
        NEW.auto_shared := TRUE;
        NEW.redact_trainer := NEW.visibility = 'unlisted';
        NEW.share_id := replace(gen_random_uuid()::text, '-', '');
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER training_run_sharing_default
    BEFORE INSERT OR UPDATE OF status ON training_runs
    FOR EACH ROW EXECUTE FUNCTION set_run_sharing_default();

CREATE TRIGGER race_replay_sharing_default
    BEFORE INSERT ON race_replays
    FOR EACH ROW EXECUTE FUNCTION set_replay_sharing_default();

-- Only the private alpha rollout opts in to automatic sharing.
ALTER TABLE training_runs DISABLE TRIGGER training_run_sharing_default;
ALTER TABLE race_replays DISABLE TRIGGER race_replay_sharing_default;
