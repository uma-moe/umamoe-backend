-- Hard JSONB byte ceilings and anti-bloat storage settings for companion tables.
-- Limits include 1.5x headroom over compact JSON caps enforced in umamoe-ingest because
-- PostgreSQL jsonb::text inserts a space after each colon and comma.
-- Constraints use NOT VALID so deployment acquires only a brief metadata lock without
-- scanning existing rows while enforcing every future INSERT and UPDATE immediately.

DO $$
BEGIN
    SET LOCAL lock_timeout = '5s';

    IF to_regclass('public.trainer_achievements') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_trainer_achievements_meta_json_size'
              AND conrelid = 'public.trainer_achievements'::regclass
        ) THEN
            ALTER TABLE public.trainer_achievements
                ADD CONSTRAINT chk_trainer_achievements_meta_json_size
                CHECK (octet_length(meta_json::text) <= 3072) NOT VALID;
        END IF;

        ALTER TABLE public.trainer_achievements SET (
            fillfactor = 90,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 500
        );
    END IF;

    IF to_regclass('public.trainer_support_roster') IS NOT NULL THEN
        ALTER TABLE public.trainer_support_roster SET (
            fillfactor = 90,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 500
        );
    END IF;

    IF to_regclass('public.trainer_trainees') IS NOT NULL THEN
        ALTER TABLE public.trainer_trainees SET (
            fillfactor = 90,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 500
        );
    END IF;

    IF to_regclass('public.trainer_play_rewards') IS NOT NULL THEN
        ALTER TABLE public.trainer_play_rewards SET (
            fillfactor = 90,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 500
        );
    END IF;

    IF to_regclass('public.trainer_cm_results') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_trainer_cm_results_team_json_size'
              AND conrelid = 'public.trainer_cm_results'::regclass
        ) THEN
            ALTER TABLE public.trainer_cm_results
                ADD CONSTRAINT chk_trainer_cm_results_team_json_size
                CHECK (octet_length(team_json::text) <= 6144) NOT VALID;
        END IF;

        ALTER TABLE public.trainer_cm_results SET (
            fillfactor = 90,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 200,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 200
        );
    END IF;

    IF to_regclass('public.trainer_cm_chara_stats') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_trainer_cm_chara_stats_history_json_size'
              AND conrelid = 'public.trainer_cm_chara_stats'::regclass
        ) THEN
            ALTER TABLE public.trainer_cm_chara_stats
                ADD CONSTRAINT chk_trainer_cm_chara_stats_history_json_size
                CHECK (octet_length(history_json::text) <= 24576) NOT VALID;
        END IF;

        ALTER TABLE public.trainer_cm_chara_stats SET (
            fillfactor = 85,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 200,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 200
        );
    END IF;

    IF to_regclass('public.trainer_loh_results') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_trainer_loh_results_own_team_json_size'
              AND conrelid = 'public.trainer_loh_results'::regclass
        ) THEN
            ALTER TABLE public.trainer_loh_results
                ADD CONSTRAINT chk_trainer_loh_results_own_team_json_size
                CHECK (octet_length(own_team_json::text) <= 12288) NOT VALID;
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_trainer_loh_results_final_info_json_size'
              AND conrelid = 'public.trainer_loh_results'::regclass
        ) THEN
            ALTER TABLE public.trainer_loh_results
                ADD CONSTRAINT chk_trainer_loh_results_final_info_json_size
                CHECK (octet_length(final_info_json::text) <= 6144) NOT VALID;
        END IF;

        ALTER TABLE public.trainer_loh_results SET (
            fillfactor = 85,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 200,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 200
        );
    END IF;

    IF to_regclass('public.trainer_loh_chara_stats') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_trainer_loh_chara_stats_race_history_size'
              AND conrelid = 'public.trainer_loh_chara_stats'::regclass
        ) THEN
            ALTER TABLE public.trainer_loh_chara_stats
                ADD CONSTRAINT chk_trainer_loh_chara_stats_race_history_size
                CHECK (octet_length(race_history_json::text) <= 24576) NOT VALID;
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_trainer_loh_chara_stats_trained_chara_size'
              AND conrelid = 'public.trainer_loh_chara_stats'::regclass
        ) THEN
            ALTER TABLE public.trainer_loh_chara_stats
                ADD CONSTRAINT chk_trainer_loh_chara_stats_trained_chara_size
                CHECK (octet_length(trained_chara_json::text) <= 6144) NOT VALID;
        END IF;

        ALTER TABLE public.trainer_loh_chara_stats SET (
            fillfactor = 85,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 200,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 200
        );
    END IF;

    IF to_regclass('public.loh_ranking_entries') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_loh_ranking_entries_team_member_array_size'
              AND conrelid = 'public.loh_ranking_entries'::regclass
        ) THEN
            ALTER TABLE public.loh_ranking_entries
                ADD CONSTRAINT chk_loh_ranking_entries_team_member_array_size
                CHECK (octet_length(team_member_array::text) <= 6144) NOT VALID;
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_loh_ranking_entries_honor_data_size'
              AND conrelid = 'public.loh_ranking_entries'::regclass
        ) THEN
            ALTER TABLE public.loh_ranking_entries
                ADD CONSTRAINT chk_loh_ranking_entries_honor_data_size
                CHECK (octet_length(honor_data::text) <= 3072) NOT VALID;
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_loh_ranking_entries_inspected_charas_size'
              AND conrelid = 'public.loh_ranking_entries'::regclass
        ) THEN
            ALTER TABLE public.loh_ranking_entries
                ADD CONSTRAINT chk_loh_ranking_entries_inspected_charas_size
                CHECK (octet_length(inspected_charas_json::text) <= 24576) NOT VALID;
        END IF;

        ALTER TABLE public.loh_ranking_entries SET (
            fillfactor = 85,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 500
        );
    END IF;

    IF to_regclass('public.trainer_event_records') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_trainer_event_records_details_json_size'
              AND conrelid = 'public.trainer_event_records'::regclass
        ) THEN
            ALTER TABLE public.trainer_event_records
                ADD CONSTRAINT chk_trainer_event_records_details_json_size
                CHECK (octet_length(details_json::text) <= 24576) NOT VALID;
        END IF;

        ALTER TABLE public.trainer_event_records SET (
            fillfactor = 85,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 200,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 200
        );
    END IF;

    IF to_regclass('public.event_ranking_snapshots') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_event_ranking_snapshots_payload_json_size'
              AND conrelid = 'public.event_ranking_snapshots'::regclass
        ) THEN
            ALTER TABLE public.event_ranking_snapshots
                ADD CONSTRAINT chk_event_ranking_snapshots_payload_json_size
                CHECK (octet_length(payload_json::text) <= 6144) NOT VALID;
        END IF;

        ALTER TABLE public.event_ranking_snapshots SET (
            fillfactor = 85,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 500
        );
    END IF;

    IF to_regclass('public.training_runs') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_training_runs_final_stats_size'
              AND conrelid = 'public.training_runs'::regclass
        ) THEN
            ALTER TABLE public.training_runs
                ADD CONSTRAINT chk_training_runs_final_stats_size
                CHECK (octet_length(final_stats::text) <= 3072) NOT VALID;
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_training_runs_deck_size'
              AND conrelid = 'public.training_runs'::regclass
        ) THEN
            ALTER TABLE public.training_runs
                ADD CONSTRAINT chk_training_runs_deck_size
                CHECK (octet_length(deck::text) <= 6144) NOT VALID;
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_training_runs_parents_size'
              AND conrelid = 'public.training_runs'::regclass
        ) THEN
            ALTER TABLE public.training_runs
                ADD CONSTRAINT chk_training_runs_parents_size
                CHECK (octet_length(parents::text) <= 12288) NOT VALID;
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_training_runs_sparks_size'
              AND conrelid = 'public.training_runs'::regclass
        ) THEN
            ALTER TABLE public.training_runs
                ADD CONSTRAINT chk_training_runs_sparks_size
                CHECK (octet_length(sparks::text) <= 12288) NOT VALID;
        END IF;

        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_training_runs_summary_metrics_size'
              AND conrelid = 'public.training_runs'::regclass
        ) THEN
            ALTER TABLE public.training_runs
                ADD CONSTRAINT chk_training_runs_summary_metrics_size
                CHECK (octet_length(summary_metrics::text) <= 24576) NOT VALID;
        END IF;

        ALTER TABLE public.training_runs SET (
            fillfactor = 85,
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 500
        );
    END IF;

    IF to_regclass('public.race_replays') IS NOT NULL THEN
        IF NOT EXISTS (
            SELECT 1
            FROM pg_constraint
            WHERE conname = 'chk_race_replays_summary_size'
              AND conrelid = 'public.race_replays'::regclass
        ) THEN
            ALTER TABLE public.race_replays
                ADD CONSTRAINT chk_race_replays_summary_size
                CHECK (octet_length(summary::text) <= 12288) NOT VALID;
        END IF;
    END IF;
END
$$;
