#!/usr/bin/env bash
set -euo pipefail

# Phase 2: Post-deploy PostgreSQL slimming for honsemoe_db.
# Run ONLY AFTER deploying workers (db-slim) and umamoe-backend (db-slim),
# and confirming no legacy honsebot writer still references parent_factors_*.

DB_NAME="${DB_NAME:-honsemoe_db}"
LOCK_TIMEOUT="${LOCK_TIMEOUT:-5s}"
REROLL_EVAL_MAX="${REROLL_EVAL_MAX:-2500}"
REROLL_TRAINER_BATCH="${REROLL_TRAINER_BATCH:-5000}"
VACUUM_EVERY_ROWS="${VACUUM_EVERY_ROWS:-2000000}"

run_psql() {
  sudo -u postgres psql -d "$DB_NAME" -X -v ON_ERROR_STOP=1 "$@"
}

echo "=== Phase 2 post-deploy slimming on database: $DB_NAME ==="
run_psql -c "SELECT pg_size_pretty(pg_database_size(current_database())) AS size_before;"

echo "--- 1. Dropping workers-retired indexes concurrently ---"
for idx in idx_trainer_update_priority_refresh idx_tasks_account_status; do
  echo "Dropping index $idx..."
  run_psql \
    -c "SET lock_timeout = '${LOCK_TIMEOUT}';" \
    -c "SET statement_timeout = '0';" \
    -c "DROP INDEX CONCURRENTLY IF EXISTS public.\"${idx}\";"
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

echo "--- 5. Deleting existing team_stadium rows for reroll accounts via keyset pagination ---"
total_deleted=0
since_vacuum=0
batch_num=0
last_account_id=""
while true; do
  batch_num=$((batch_num + 1))
  result=$(
    run_psql -At -q -v cursor="$last_account_id" <<SQL
SET lock_timeout = '${LOCK_TIMEOUT}';
SET statement_timeout = '120s';
WITH next_trainers AS (
  SELECT account_id
  FROM public.trainer
  WHERE account_id > :'cursor'
    AND COALESCE(team_evaluation_point, 0) <= ${REROLL_EVAL_MAX}
  ORDER BY account_id ASC
  LIMIT ${REROLL_TRAINER_BATCH}
),
removed AS (
  DELETE FROM public.team_stadium ts
  USING next_trainers nt
  WHERE ts.trainer_id = nt.account_id
  RETURNING 1
)
SELECT
  COALESCE((SELECT max(account_id) FROM next_trainers), '') || '|' ||
  (SELECT count(*) FROM next_trainers) || '|' ||
  (SELECT count(*) FROM removed);
SQL
  )
  IFS='|' read -r next_cursor trainer_count deleted <<< "$result"
  total_deleted=$((total_deleted + deleted))
  since_vacuum=$((since_vacuum + deleted))
  echo "Batch ${batch_num}: scanned ${trainer_count} trainers (cursor=${next_cursor}), deleted ${deleted} rows (total: ${total_deleted})"
  if [[ "$deleted" -gt 0 ]]; then
    if [[ "$since_vacuum" -ge "$VACUUM_EVERY_ROWS" ]]; then
      echo "Running incremental VACUUM public.team_stadium after ${since_vacuum} deleted rows..."
      run_psql \
        -c "SET statement_timeout = '0';" \
        -c "VACUUM public.team_stadium;"
      since_vacuum=0
    fi
    sleep 0.2
  fi
  if [[ -z "$next_cursor" || "$trainer_count" -lt "$REROLL_TRAINER_BATCH" ]]; then
    break
  fi
  last_account_id="$next_cursor"
done

echo "--- 6. Vacuuming team_stadium to free dead tuple space ---"
run_psql \
  -c "SET statement_timeout = '0';" \
  -c "VACUUM (ANALYZE) public.team_stadium;"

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
  run_psql \
    -c "SET lock_timeout = '${LOCK_TIMEOUT}';" \
    -c "SET statement_timeout = '0';" \
    -c "REINDEX TABLE CONCURRENTLY public.tasks;"
else
  echo "Skipping REINDEX tasks until umamoe-backend retention drains the backlog (<100k)."
fi

run_psql -c "SELECT pg_size_pretty(pg_database_size(current_database())) AS size_after;"
echo "Next: run ./03_phase3_compact_heaps.sh to reclaim trainer/team_stadium heap space back to disk."
