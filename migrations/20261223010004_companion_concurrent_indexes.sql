-- no-transaction
-- Build all new indexes on live production tables concurrently so writes from live umamoe-ingest
-- and reads from live umamoe-backend are never blocked on the shared beta/prod database.

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_public_deck_gin
    ON training_runs USING GIN (deck_card_ids)
    WHERE status = 'completed' AND visibility = 'public' AND share_id IS NOT NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_public_best
    ON training_runs (region, run_mode, scenario_id, rank_score DESC, completed_at ASC)
    WHERE status = 'completed' AND visibility = 'public' AND share_id IS NOT NULL AND rank_score > 0;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_public_recent
    ON training_runs (region, run_mode, completed_at DESC, run_id)
    WHERE status = 'completed' AND visibility = 'public' AND share_id IS NOT NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_public_card
    ON training_runs (region, run_mode, card_id, scenario_id, rank_score DESC)
    WHERE status = 'completed' AND visibility = 'public' AND share_id IS NOT NULL AND card_id > 0;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_fast_compaction
    ON training_runs (compaction_due, completed_at, run_id)
    WHERE run_mode = 'manual' AND status = 'completed' AND has_turn_log = TRUE AND compaction_due IS NOT NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_account_completed
    ON training_runs (account_id, region, completed_at DESC)
    WHERE status = 'completed';

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_log_score_candidates
    ON training_runs (scenario_id, rank_score)
    WHERE status = 'completed' AND rank_score > 0 AND scenario_id > 0;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_training_runs_log_score_unlocked
    ON training_runs (scenario_id, run_id)
    WHERE status = 'completed' AND rank_score > 0 AND scenario_id > 0 AND log_score_locked_at IS NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_cm_results_account_cm
    ON trainer_cm_results (account_id, cm_id DESC, round_no ASC);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_cm_chara_stats_top_cards
    ON trainer_cm_chara_stats (account_id, cm_id, win_count DESC, trained_chara_id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_loh_results_region_event_updated
    ON trainer_loh_results (region, heroes_id, updated_at DESC, account_id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_loh_results_region_updated
    ON trainer_loh_results (region, updated_at DESC, heroes_id DESC, account_id);

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_achievements_kind_item_account
    ON trainer_achievements (kind, item_id, account_id)
    WHERE item_id > 0;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_trainer_achievements_mission
    ON trainer_achievements (item_id, account_id)
    WHERE kind = 'achievement' AND meta_json->>'category' = 'mission' AND item_id > 0;

CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_race_replays_cm_pending
    ON race_replays (updated_at, account_id, replay_id)
    WHERE race_kind IN ('cm', 'champions_meeting');
