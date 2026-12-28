-- Marks each Companion run with what our own bots saw on the official server.
-- The Companion runs on the player's PC, so nothing it sends is proof on its own.
-- Expand-only, safe on the shared beta/prod DB. Nothing is hidden from public pages here.

SET LOCAL lock_timeout = '5s';

-- verified: the bots read the same veteran with the same values.
-- mismatch: the bots read the same veteran with other values.
-- unseen:   the bots have not read this veteran, or the run is missing values to compare.
ALTER TABLE training_runs
    ADD COLUMN bot_verification VARCHAR(16) NOT NULL DEFAULT 'unseen'
        CHECK (bot_verification IN ('verified', 'mismatch', 'unseen')),
    ADD COLUMN bot_checked_at TIMESTAMPTZ;

-- Uploaders whose runs disagree with the bots. Kept when runs are deleted, so deleting
-- the evidence does not reset the count.
CREATE TABLE companion_uploader_reviews (
    account_id VARCHAR(255) PRIMARY KEY,
    mismatch_count INT NOT NULL CHECK (mismatch_count > 0),
    needs_review BOOLEAN NOT NULL GENERATED ALWAYS AS (mismatch_count >= 3) STORED,
    last_mismatch_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Compares a run with one veteran read by a bot. `seen` uses the game's own field names,
-- which team_stadium columns, Roombot captures and team_stadium/user_detail all share.
-- Values are compared as text so odd bot data can never make an upload fail.
CREATE FUNCTION compare_run_with_bot(run training_runs, seen jsonb)
RETURNS text LANGUAGE sql STABLE AS $$
    SELECT CASE
        WHEN run.status <> 'completed' THEN 'unseen'
        -- Bots only read the Global server. The same IDs belong to other players on JP.
        WHEN run.region <> 'global' THEN 'unseen'
        WHEN bool_or(uploaded <> official) THEN 'mismatch'
        WHEN bool_and(COALESCE(uploaded = official, FALSE)) THEN 'verified'
        ELSE 'unseen'
    END
    FROM (
        -- Workers store 0 when the server leaves a field out.
        SELECT uploaded, NULLIF(stored, '0') AS official
        FROM (VALUES
            (run.card_id::text, seen->>'card_id'),
            (run.scenario_id::text, seen->>'scenario_id'),
            (run.speed::text, seen->>'speed'),
            (run.stamina::text, seen->>'stamina'),
            (run.power::text, seen->>'power'),
            (run.guts::text, seen->>'guts'),
            (run.wit::text, seen->>'wiz'),
            (run.rank_score::text, seen->>'rank_score')
        ) AS raw(uploaded, stored)
    ) AS fields
$$;

-- Looks a run up in the bot data we already store.
CREATE FUNCTION check_run_against_bots(run training_runs)
RETURNS text LANGUAGE plpgsql STABLE AS $$
DECLARE
    seen jsonb;
    result text := 'unseen';
BEGIN
    IF run.status <> 'completed' OR run.region <> 'global' OR run.trained_chara_id IS NULL
       OR run.account_id !~ '^[0-9]{1,18}$' THEN
        RETURN 'unseen';
    END IF;

    FOR seen IN
        SELECT to_jsonb(t) FROM team_stadium t
        WHERE t.trainer_id = run.account_id AND t.trained_chara_id = run.trained_chara_id
    LOOP
        result := compare_run_with_bot(run, seen);
        IF result = 'verified' THEN
            RETURN result;
        END IF;
    END LOOP;

    -- The worker creates this table, so a fresh local database may not have it.
    IF to_regclass('roombot_lobby_trained_charas') IS NOT NULL THEN
        SELECT c.trained_chara INTO seen FROM roombot_lobby_trained_charas c
        WHERE c.viewer_id = run.account_id::bigint AND c.trained_chara_id = run.trained_chara_id;
        IF FOUND AND compare_run_with_bot(run, seen) <> 'unseen' THEN
            result := compare_run_with_bot(run, seen);
        END IF;
    END IF;

    RETURN result;
EXCEPTION WHEN insufficient_privilege THEN
    -- Losing the check is better than losing the player's upload.
    RAISE WARNING 'Bot data is not readable, run % stays unseen', run.run_id;
    RETURN 'unseen';
END
$$;

-- Runs on every upload, whichever service writes it. It works with the rights of the owner, so an
-- upload does not depend on what the role of that service may read or write.
CREATE FUNCTION set_run_bot_verification() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
    -- Bot tables only hold the current team, so sending the same run again keeps its result.
    -- Changing a compared value drops it, or a verified run could be swapped for a fake one.
    IF TG_OP = 'UPDATE' AND OLD.bot_verification <> 'unseen'
       AND (NEW.status, NEW.region, NEW.trained_chara_id, NEW.card_id, NEW.scenario_id,
            NEW.speed, NEW.stamina, NEW.power, NEW.guts, NEW.wit, NEW.rank_score)
           IS NOT DISTINCT FROM
           (OLD.status, OLD.region, OLD.trained_chara_id, OLD.card_id, OLD.scenario_id,
            OLD.speed, OLD.stamina, OLD.power, OLD.guts, OLD.wit, OLD.rank_score) THEN
        RETURN NEW;
    END IF;

    NEW.bot_verification := check_run_against_bots(NEW);
    NEW.bot_checked_at := CASE WHEN NEW.bot_verification <> 'unseen' THEN NOW() END;
    RETURN NEW;
END
$$;

CREATE TRIGGER training_run_bot_verification
    BEFORE INSERT OR UPDATE OF status, region, trained_chara_id, card_id, scenario_id,
        speed, stamina, power, guts, wit, rank_score ON training_runs
    FOR EACH ROW EXECUTE FUNCTION set_run_bot_verification();

-- Checks waiting runs against veterans a bot just read. `seen` is an array of
-- {viewer_id, trained_chara_id, card_id, scenario_id, speed, stamina, power, guts, wiz, rank_score}.
-- Workers call this with every official response, including teams too weak to be stored.
-- A Verify button only needs to queue a bot read of the player's team: the result lands here.
-- It never touches visibility or sharing, so verifying a run cannot publish it.
CREATE FUNCTION record_bot_veterans(seen jsonb)
RETURNS bigint LANGUAGE sql AS $$
    WITH checked AS (
        -- Comparing inside the UPDATE rereads the row if an upload changed it meanwhile.
        UPDATE training_runs r
        SET bot_verification = compare_run_with_bot(r, v.veteran), bot_checked_at = NOW()
        FROM jsonb_array_elements(seen) AS v(veteran)
        WHERE r.bot_verification = 'unseen'
          AND r.account_id = v.veteran->>'viewer_id'
          AND r.trained_chara_id = (v.veteran->>'trained_chara_id')::bigint
          AND compare_run_with_bot(r, v.veteran) <> 'unseen'
        RETURNING 1
    )
    SELECT COUNT(*) FROM checked
$$;

CREATE FUNCTION count_run_mismatch() RETURNS trigger LANGUAGE plpgsql
SECURITY DEFINER SET search_path FROM CURRENT AS $$
BEGIN
    INSERT INTO companion_uploader_reviews AS review (account_id, mismatch_count)
    VALUES (NEW.account_id, 1)
    ON CONFLICT (account_id) DO UPDATE
        SET mismatch_count = review.mismatch_count + 1, last_mismatch_at = NOW();
    RETURN NULL;
END
$$;
