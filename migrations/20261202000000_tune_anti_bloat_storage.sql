-- Permanent anti-bloat storage and autovacuum settings across high-churn tables.
-- Keeps trainer compact (<1% HOT updates -> fillfactor = 95) and tightens
-- autovacuum thresholds on small/high-churn tables so dead tuples never accumulate.

DO $$
BEGIN
    SET LOCAL lock_timeout = '5s';

    IF to_regclass('public.trainer') IS NOT NULL THEN
        ALTER TABLE public.trainer SET (fillfactor = 95);
    END IF;

    IF to_regclass('public.worker_instances') IS NOT NULL THEN
        ALTER TABLE public.worker_instances SET (
            fillfactor = 50,
            autovacuum_vacuum_scale_factor = 0.01,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.02,
            autovacuum_analyze_threshold = 500
        );
    END IF;

    IF to_regclass('public.worker_account_leases') IS NOT NULL THEN
        ALTER TABLE public.worker_account_leases SET (
            fillfactor = 70,
            autovacuum_vacuum_scale_factor = 0.05,
            autovacuum_vacuum_threshold = 200,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 200
        );
    END IF;

    IF to_regclass('public.circles') IS NOT NULL THEN
        ALTER TABLE public.circles SET (
            fillfactor = 90,
            autovacuum_vacuum_scale_factor = 0.01,
            autovacuum_vacuum_threshold = 2000,
            autovacuum_analyze_scale_factor = 0.02,
            autovacuum_analyze_threshold = 2000
        );
    END IF;

    IF to_regclass('public.viewer_suspicion_scores') IS NOT NULL THEN
        ALTER TABLE public.viewer_suspicion_scores SET (
            autovacuum_vacuum_scale_factor = 0.01,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.02,
            autovacuum_analyze_threshold = 500
        );
    END IF;

    IF to_regclass('public.viewer_short_career_snapshots') IS NOT NULL THEN
        ALTER TABLE public.viewer_short_career_snapshots SET (
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_vacuum_threshold = 500,
            autovacuum_analyze_scale_factor = 0.05,
            autovacuum_analyze_threshold = 500
        );
    END IF;

    IF to_regclass('public.borrow_interaction_buckets_v2') IS NOT NULL THEN
        ALTER TABLE public.borrow_interaction_buckets_v2 SET (
            autovacuum_vacuum_scale_factor = 0.01,
            autovacuum_vacuum_threshold = 1000,
            autovacuum_analyze_scale_factor = 0.02,
            autovacuum_analyze_threshold = 1000
        );
    END IF;

    IF to_regclass('public.borrow_interaction_trends') IS NOT NULL THEN
        ALTER TABLE public.borrow_interaction_trends SET (
            autovacuum_vacuum_scale_factor = 0.01,
            autovacuum_vacuum_threshold = 2000,
            autovacuum_analyze_scale_factor = 0.02,
            autovacuum_analyze_threshold = 2000
        );
    END IF;
END
$$;
