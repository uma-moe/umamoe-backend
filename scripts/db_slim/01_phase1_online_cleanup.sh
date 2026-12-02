#!/usr/bin/env bash
set -euo pipefail

# Phase 1: Safe online PostgreSQL cleanup for honsemoe_db.
# Can be run BEFORE deploying db-slim code changes: drops zero-scan/duplicate
# indexes, the 53 inheritance affinity fallback indexes, duplicate constraint,
# unused v1 borrow tables, and stale worker_instances bloat.
# Note: idx_trainer_update_priority_refresh and idx_tasks_account_status are
# dropped in 02_phase2_post_deploy.sh AFTER deploying workers db-slim.

DB_NAME="${DB_NAME:-honsemoe_db}"
LOCK_TIMEOUT="${LOCK_TIMEOUT:-5s}"

run_psql() {
  sudo -u postgres psql -d "$DB_NAME" -X -v ON_ERROR_STOP=1 "$@"
}

echo "=== Phase 1 online cleanup on database: $DB_NAME ==="
run_psql -c "SELECT pg_size_pretty(pg_database_size(current_database())) AS size_before;"

echo "--- 1. Dropping verified zero-scan and duplicate indexes concurrently ---"
INDEXES=(
  # Zero-scan large indexes
  idx_fan_snapshots_viewer_ids_gin
  viewer_suspicion_scores_probe_metrics_gin_idx
  idx_borrow_interaction_totals_v2_trending
  idx_support_card_id_lb_exp
  idx_support_card_exp_desc_account
  idx_support_card_experience_account
  idx_trainer_circle
  idx_trainer_follower_num
  idx_ufr_current_gain
  idx_ufr_archive_gain
  idx_tasks_priority
  idx_inheritance_win_count_desc
  idx_inheritance_account_rarity_win
  idx_inheritance_search
  idx_inheritance_account_default_affinity
  idx_inheritance_main_chara_id_hash
  idx_inheritance_account_id
  idx_inheritance_white_sparks
  idx_inheritance_win_count
  idx_inheritance_filter_composite
  idx_inheritance_white_count
  idx_inheritance_blue_stars_sum
  # Byte-for-byte duplicate indexes (keeping workers-owned / constraint counterpart)
  idx_trainer_last_updated
  idx_trainer_follower_account_composite
  idx_fan_snapshots_circle_time
  idx_circle_member_fans_search
  idx_inheritance_trainer_id
  idx_inheritance_affinity_default
  idx_inheritance_main_chara
  idx_circle_leader
  idx_api_keys_key_hash
  idx_daily_stats_date
  idx_friendlist_reports_trainer
  idx_daily_visitor_counters_date
)

for idx in "${INDEXES[@]}"; do
  echo "Dropping index $idx..."
  run_psql \
    -c "SET lock_timeout = '${LOCK_TIMEOUT}';" \
    -c "SET statement_timeout = '0';" \
    -c "DROP INDEX CONCURRENTLY IF EXISTS public.\"${idx}\";"
done

echo "--- 2. Dropping idx_inheritance_total_affinity_* fallback indexes concurrently ---"
mapfile -t AFFINITY_INDEXES < <(
  run_psql -Atc "
    SELECT indexrelname
    FROM pg_stat_user_indexes
    WHERE schemaname = 'public'
      AND indexrelname LIKE 'idx_inheritance_total_affinity_%'
    ORDER BY pg_relation_size(indexrelid) DESC;
  "
)
for idx in "${AFFINITY_INDEXES[@]}"; do
  [[ -n "$idx" ]] || continue
  echo "Dropping affinity index $idx..."
  run_psql \
    -c "SET lock_timeout = '${LOCK_TIMEOUT}';" \
    -c "SET statement_timeout = '0';" \
    -c "DROP INDEX CONCURRENTLY IF EXISTS public.\"${idx}\";"
done

echo "--- 3. Dropping duplicate inheritance_account_id_unique constraint if safe ---"
run_psql -c "
DO \$\$
BEGIN
  IF to_regclass('public.inheritance') IS NOT NULL
     AND EXISTS (
       SELECT 1 FROM pg_constraint
       WHERE conrelid = 'public.inheritance'::regclass
         AND conname = 'inheritance_account_id_key'
         AND contype = 'u'
     )
     AND EXISTS (
       SELECT 1 FROM pg_constraint
       WHERE conrelid = 'public.inheritance'::regclass
         AND conname = 'inheritance_account_id_unique'
         AND contype = 'u'
     ) THEN
    EXECUTE 'SET LOCAL lock_timeout = ''${LOCK_TIMEOUT}''';
    ALTER TABLE public.inheritance DROP CONSTRAINT inheritance_account_id_unique;
  END IF;
END
\$\$;
"

echo "--- 4. Dropping legacy v1 borrow and dead unused tables ---"
run_psql -c "
SET lock_timeout = '${LOCK_TIMEOUT}';
DROP TABLE IF EXISTS public.borrow_interaction_totals;
DROP TABLE IF EXISTS public.borrow_interaction_buckets;
DROP TABLE IF EXISTS public.pink_factors;
DROP TABLE IF EXISTS public.blue_factors;
DROP TABLE IF EXISTS public.unique_skills;
DROP TABLE IF EXISTS public.votes;
DROP TABLE IF EXISTS public.inheritance_records;
DROP TABLE IF EXISTS public.support_card_records;
DROP TABLE IF EXISTS public.team_stadium_characters;
DROP TABLE IF EXISTS public.friendlist_reports;
DROP TABLE IF EXISTS public.api_sessions;
DROP TABLE IF EXISTS public.daily_visitor_counters;
DROP TABLE IF EXISTS public.discovery_seen;
DROP TABLE IF EXISTS public._sqlx_migrations_checksum_backup_20260531;
DROP TABLE IF EXISTS public._sqlx_migrations_checksum_backup_20260602;
"

echo "--- 5. Pruning and compacting worker_instances (641 MB -> <1 MB) ---"
run_psql -c "
DO \$\$
BEGIN
  IF to_regclass('public.worker_instances') IS NOT NULL THEN
    DELETE FROM public.worker_instances
    WHERE last_heartbeat_at < CURRENT_TIMESTAMP - INTERVAL '7 days';
    ALTER TABLE public.worker_instances SET (
      fillfactor = 50,
      autovacuum_vacuum_scale_factor = 0.01,
      autovacuum_vacuum_threshold = 500,
      autovacuum_analyze_scale_factor = 0.02,
      autovacuum_analyze_threshold = 500
    );
  END IF;
END
\$\$;
"
if [[ "$(run_psql -Atc "SELECT to_regclass('public.worker_instances') IS NOT NULL;")" == "t" ]]; then
  run_psql \
    -c "SET statement_timeout = '0';" \
    -c "VACUUM (FULL, ANALYZE) public.worker_instances;"
fi

echo "--- 6. Reindexing bloated v2 borrow tables and leases concurrently ---"
for tbl in borrow_interaction_buckets_v2 borrow_interaction_trends worker_account_leases; do
  if [[ "$(run_psql -Atc "SELECT to_regclass('public.${tbl}') IS NOT NULL;")" == "t" ]]; then
    echo "Reindexing public.${tbl} concurrently..."
    run_psql \
      -c "SET lock_timeout = '${LOCK_TIMEOUT}';" \
      -c "SET statement_timeout = '0';" \
      -c "REINDEX TABLE CONCURRENTLY public.\"${tbl}\";"
  fi
done

echo "--- 7. Creating partial index for completed-task retention cleanup concurrently ---"
run_psql \
  -c "SET lock_timeout = '${LOCK_TIMEOUT}';" \
  -c "SET statement_timeout = '0';" \
  -c "CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tasks_cleanup_completed_updated ON public.tasks (updated_at ASC, id ASC) WHERE status = 'completed';"

run_psql -c "SELECT pg_size_pretty(pg_database_size(current_database())) AS size_after;"
echo "=== Phase 1 cleanup complete ==="
