-- Checks existing runs once. Kept apart from the column change so its table lock stays short.

SET LOCAL lock_timeout = '5s';

UPDATE training_runs r
SET bot_verification = check_run_against_bots(r), bot_checked_at = NOW()
WHERE r.status = 'completed'
  AND r.region = 'global'
  AND r.trained_chara_id IS NOT NULL
  AND r.bot_verification = 'unseen'
  AND check_run_against_bots(r) <> 'unseen';

-- Counting starts after the backfill: older Companion versions could link a run to the
-- wrong veteran, and those uploaders should not start with strikes.
CREATE TRIGGER training_run_new_mismatch
    AFTER INSERT ON training_runs
    FOR EACH ROW WHEN (NEW.bot_verification = 'mismatch')
    EXECUTE FUNCTION count_run_mismatch();

-- Counts a run when it becomes a mismatch, not every time it is sent again.
CREATE TRIGGER training_run_became_mismatch
    AFTER UPDATE ON training_runs
    FOR EACH ROW WHEN (NEW.bot_verification = 'mismatch' AND OLD.bot_verification <> 'mismatch')
    EXECUTE FUNCTION count_run_mismatch();
