#!/usr/bin/env bash
set -euo pipefail

# Phase 3: Physical heap compaction (returns freed space from trainer, team_stadium,
# tasks, viewer_suspicion_scores, and circles back to the filesystem).
# Uses online pg_repack if available; otherwise requires --allow-vacuum-full
# because VACUUM FULL acquires an ACCESS EXCLUSIVE lock per table.

DB_NAME="${DB_NAME:-honsemoe_db}"
ALLOW_VACUUM_FULL=false
TABLES=(tasks viewer_suspicion_scores circles trainer team_stadium)

for arg in "$@"; do
  case "$arg" in
    --allow-vacuum-full)
      ALLOW_VACUUM_FULL=true
      ;;
    *)
      echo "Unknown argument: $arg" >&2
      echo "Usage: $0 [--allow-vacuum-full]" >&2
      exit 1
      ;;
  esac
done

run_psql() {
  sudo -u postgres psql -d "$DB_NAME" -X -v ON_ERROR_STOP=1 "$@"
}

echo "=== Phase 3 heap compaction on database: $DB_NAME ==="
df -h /var/lib/postgresql || df -h /
run_psql -c "SELECT pg_size_pretty(pg_database_size(current_database())) AS size_before;"

# Ensure trainer uses compact fillfactor before rewriting.
run_psql -c "SET lock_timeout = '5s'; ALTER TABLE public.trainer SET (fillfactor = 95);"

has_pg_repack_ext=$(run_psql -Atc "SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'pg_repack');")
if command -v pg_repack >/dev/null 2>&1 && [[ "$has_pg_repack_ext" == "t" ]]; then
  echo "Using online pg_repack..."
  for tbl in "${TABLES[@]}"; do
    echo "Repacking public.${tbl}..."
    sudo -u postgres pg_repack -d "$DB_NAME" --table "public.${tbl}"
    run_psql -c "SELECT '${tbl}' AS table_name, pg_size_pretty(pg_total_relation_size('public.${tbl}')) AS new_total;"
  done
elif [[ "$ALLOW_VACUUM_FULL" == "true" ]]; then
  echo "Using maintenance-window VACUUM (FULL, ANALYZE) (--allow-vacuum-full set)..."
  for tbl in "${TABLES[@]}"; do
    echo "Compacting public.${tbl} with VACUUM (FULL, ANALYZE)..."
    run_psql \
      -c "SET statement_timeout = '0';" \
      -c "VACUUM (FULL, ANALYZE) public.\"${tbl}\";"
    run_psql -c "SELECT '${tbl}' AS table_name, pg_size_pretty(pg_total_relation_size('public.${tbl}')) AS new_total;"
  done
else
  echo "pg_repack CLI/extension is not available, and --allow-vacuum-full was not passed." >&2
  echo "Install pg_repack for zero-downtime compaction, OR re-run in a maintenance window with:" >&2
  echo "  $0 --allow-vacuum-full" >&2
  exit 2
fi

run_psql -c "SELECT pg_size_pretty(pg_database_size(current_database())) AS size_after;"
df -h /var/lib/postgresql || df -h /
echo "=== Phase 3 heap compaction complete ==="
