#!/usr/bin/env bash
set -euo pipefail

# Phase 2: Post-deploy PostgreSQL slimming for honsemoe_db.
# Run ONLY AFTER deploying workers (db-slim) and umamoe-backend (db-slim),
# and confirming no legacy honsebot writer still references parent_factors_*.

DB_NAME="${DB_NAME:-honsemoe_db}"
LOCK_TIMEOUT="${LOCK_TIMEOUT:-5s}"
REROLL_EVAL_MAX="${REROLL_EVAL_MAX:-2500}"
REROLL_BATCH_SIZE="${REROLL_BATCH_SIZE:-50000}"

run_psql() {
  sudo -u postgres psql -d "$DB_NAME" -X -v ON_ERROR_STOP=1 "$@"
}

echo "=== Phase 2 post-deploy slimming on database: $DB_NAME ==="
run_psql -c "SELECT pg_size_pretty(pg_database_size(current_database())) AS size_before;"

echo "--- 1. Dropping workers-retired indexes concurrently ---"
for idx in idx_trainer_update_priority_refresh idx_tasks_account_status; do
  echo "Dropping index $idx..."
  run_psql -c "SET lock_timeout = '${LOCK_TIMEOUT}'; SET statement_timeout = '0'; DROP INDEX CONCURRENTLY IF EXISTS public.\"${idx}\";"
done

echo "--- 2. Setting trainer fillfactor = 95 ---"
run_psql -c "SET lock_timeout = '${LOCK_TIMEOUT}'; ALTER TABLE public.trainer SET (fillfactor = 95);"

echo "--- 3. Dropping unused team_stadium.parent_factors_* columns ---"
run_psql -c "
SET lock_timeout = '${LOCK_TIMEOUT}';
ALTER TABLE public.team_stadium
  DROP COLUMN IF EXISTS parent_factors_10,
  DROP COLUMN IF EXISTS parent_factors_20,
  DROP COLUMN IF EXISTS parent_factors_11,
  DROP COLUMN IF EXISTS parent_factors_12,
  DROP COLUMN IF EXISTS parent_factors_21,
  DROP COLUMN IF EXISTS parent_factors_22;
"

echo "--- 4. Canceling pending team_stadium tasks for reroll accounts (eval <= ${REROLL_EVAL_MAX}) ---"
run_psql -c "
SET lock_timeout = '${LOCK_TIMEOUT}';
DELETE FROM public.tasks t
USING public.trainer tr
WHERE t.task_type IN ('team_stadium', 'team_stadium/user_detail')
  AND t.status = 'pending'
  AND COALESCE(t.task_data->>'target_viewer_id', t.task_data->>'trainer_id') = tr.account_id
  AND COALESCE(tr.team_evaluation_point, 0) <= ${REROLL_EVAL_MAX};
"

echo "--- 5. Deleting existing team_stadium rows for reroll accounts in paced batches ---"
total_deleted=0
batch_num=0
while true; do
  batch_num=$((batch_num + 1))
  deleted=$(
    run_psql -Atc "
      SET lock_timeout = '${LOCK_TIMEOUT}';
      SET statement_timeout = '120s';
      WITH doomed AS (
        SELECT ts.ctid
        FROM public.team_stadium ts
        JOIN public.trainer tr ON tr.account_id = ts.trainer_id
        WHERE COALESCE(tr.team_evaluation_point, 0) <= ${REROLL_EVAL_MAX}
        LIMIT ${REROLL_BATCH_SIZE}
      ),
      removed AS (
        DELETE FROM public.team_stadium ts
        USING doomed
        WHERE ts.ctid = doomed.ctid
        RETURNING 1
      )
      SELECT count(*) FROM removed;
    "
  )
  total_deleted=$((total_deleted + deleted))
  echo "Batch ${batch_num}: deleted ${deleted} rows (total: ${total_deleted})"
  if [[ "$deleted" -lt "$REROLL_BATCH_SIZE" ]]; then
    break
  fi
  sleep 1
done

echo "--- 6. Vacuuming team_stadium to free dead tuple space ---"
run_psql -c "SET statement_timeout = '0'; VACUUM (ANALYZE) public.team_stadium;"

echo "--- 7. Checking tasks backlog and reindexing tasks if clean ---"
expired_tasks=$(
  run_psql -Atc "
    SELECT count(*)
    FROM public.tasks
    WHERE status = 'completed'
      AND updated_at < CURRENT_TIMESTAMP - interval '36 hours';
  "
)
echo "Expired completed tasks remaining (>36h): ${expired_tasks}"
if [[ "$expired_tasks" -lt 100000 ]]; then
  echo "Reindexing public.tasks concurrently..."
  run_psql -c "SET lock_timeout = '${LOCK_TIMEOUT}'; SET statement_timeout = '0'; REINDEX TABLE CONCURRENTLY public.tasks;"
else
  echo "Skipping REINDEX tasks until umamoe-backend retention drains the backlog (<100k)."
fi

run_psql -c "SELECT pg_size_pretty(pg_database_size(current_database())) AS size_after;"
echo "Next: run ./03_phase3_compact_heaps.sh to reclaim trainer/team_stadium heap space back to disk."
