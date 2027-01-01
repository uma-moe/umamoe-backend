#!/usr/bin/env bash
set -euo pipefail

ENVIRONMENT="prod"
DRY_RUN="false"
RETRAIN_DICT="false"
REPACK_SETUPS="false"
RESET_CAREERS="false"
RESET_COMPACTION="false"
ENABLE_WORK_DIR="false"
CUTOVER_READS="false"
SKIP_BACKUP="false"
RECOVER_ZOMBIE_TASKS="false"
ALLOW_MISSING_TURNS="false"

ENV_FILE=""
INGEST_ENV_FILE=""
STATS_ENV_FILE="/srv/apps/umamoe-analytics/deploy/analytics.env"
BACKEND_CONTAINER=""
INGEST_CONTAINER=""
BACKEND_BIN=""
WORK_DIR="/mnt/storagebox-umapyon"
BACKUP_DIR="/var/backups/umamoe-companion"
POLL_SECS="5"
BATCH_SIZE=""

usage() {
  cat <<'EOF'
Usage: scripts/backfill-companion.sh [OPTIONS]

1-click zero-data-loss companion storage backfill and verification orchestrator.
Copies existing race_replays and training_runs into races/race_setups/careers/career_checks,
trains race_dictionaries, waits for umamoe-ingest to archive legacy careers into log.json.zst,
verifies full parity, and prints (or applies with --cutover-reads) reversible Step 5 read flags.
Never deletes legacy tables (race_replays, training_runs) or legacy R2 objects.

Options:
  -h, --help                   Show this help message and exit
  --dry-run                    Print every planned check, command, backup, and env update without mutating state
  --beta                       Target beta containers and env files (/opt/umamoe-backend/beta.env, /opt/umamoe-ingest-beta/env)
  --env-file <PATH>            Backend env file (default: /opt/umamoe-backend/prod.env, or beta.env with --beta)
  --ingest-env-file <PATH>     Ingest env file (default: /opt/umamoe-ingest/env, or /opt/umamoe-ingest-beta/env with --beta)
  --stats-env-file <PATH>      Statistics env override file (default: /srv/apps/umamoe-analytics/deploy/analytics.env)
  --backend-container <NAME>   Override auto-detected active backend container (umamoe-backend-blue/green)
  --ingest-container <NAME>    Override ingest container name (default: umamoe-ingest or umamoe-ingest-beta)
  --backend-bin <PATH>         Run a local umamoe-backend binary directly instead of docker exec
  --work-dir <PATH>            Shared Hetzner Storage Box mount path (default: /mnt/storagebox-umapyon)
  --backup-dir <PATH>          Directory for pre-backfill pg_dump snapshots (default: /var/backups/umamoe-companion)
  --skip-backup                Skip Stage 0 pg_dump snapshot of companion tables
  --retrain-dict               Force race_dictionaries training even if a dictionary already exists
  --repack-setups              Pass --reset to races backfill so dictionary-less or older setups are re-compressed
  --reset-careers              Pass --reset to careers backfill to re-scan all training_runs
  --reset-compaction           Pass --reset to career compaction (clears prior career_compaction failures)
  --enable-work-dir            Verify work-dir sentinel and set COMPANION_WORK_DIR in backend and ingest env files
  --cutover-reads              After Stage 5 parity passes, write READ_NEW_*_TABLES=true into env files
  --recover-zombie-tasks       Mark stale processing tasks (>24h) as failed (#62 item 6)
  --allow-missing-turns        Allow acknowledged career_compaction missing_turns rows during Stage 5 verify
  --poll-secs <N>              Polling interval in seconds while waiting for compaction (default: 5)
  --batch-size <N>             Override batch size passed to backfill-companion
EOF
}

log_stage() {
  printf '\n========================================================================\n'
  printf '[%s] %s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "$1"
  printf '========================================================================\n'
}

log_info() {
  printf '[%s] %s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "$1"
}

log_warn() {
  printf '[%s] WARN: %s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "$1" >&2
}

die() {
  printf '[%s] ERROR: %s\n' "$(date -u '+%Y-%m-%dT%H:%M:%SZ')" "$1" >&2
  exit 1
}

require_value() {
  if [[ $# -lt 2 || -z "$2" ]]; then
    die "Option $1 requires a value"
  fi
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    -h|--help)
      usage
      exit 0
      ;;
    --dry-run)
      DRY_RUN="true"
      shift
      ;;
    --beta)
      ENVIRONMENT="beta"
      shift
      ;;
    --env-file)
      require_value "$@"
      ENV_FILE="$2"
      shift 2
      ;;
    --ingest-env-file)
      require_value "$@"
      INGEST_ENV_FILE="$2"
      shift 2
      ;;
    --stats-env-file)
      require_value "$@"
      STATS_ENV_FILE="$2"
      shift 2
      ;;
    --backend-container)
      require_value "$@"
      BACKEND_CONTAINER="$2"
      shift 2
      ;;
    --ingest-container)
      require_value "$@"
      INGEST_CONTAINER="$2"
      shift 2
      ;;
    --backend-bin)
      require_value "$@"
      BACKEND_BIN="$2"
      shift 2
      ;;
    --work-dir)
      require_value "$@"
      WORK_DIR="$2"
      shift 2
      ;;
    --backup-dir)
      require_value "$@"
      BACKUP_DIR="$2"
      shift 2
      ;;
    --skip-backup)
      SKIP_BACKUP="true"
      shift
      ;;
    --retrain-dict)
      RETRAIN_DICT="true"
      shift
      ;;
    --repack-setups)
      REPACK_SETUPS="true"
      shift
      ;;
    --reset-careers)
      RESET_CAREERS="true"
      shift
      ;;
    --reset-compaction)
      RESET_COMPACTION="true"
      shift
      ;;
    --enable-work-dir)
      ENABLE_WORK_DIR="true"
      shift
      ;;
    --cutover-reads)
      CUTOVER_READS="true"
      shift
      ;;
    --recover-zombie-tasks)
      RECOVER_ZOMBIE_TASKS="true"
      shift
      ;;
    --allow-missing-turns)
      ALLOW_MISSING_TURNS="true"
      shift
      ;;
    --poll-secs)
      require_value "$@"
      [[ "$2" =~ ^[1-9][0-9]*$ ]] || die "--poll-secs must be a positive integer"
      POLL_SECS="$2"
      shift 2
      ;;
    --batch-size)
      require_value "$@"
      [[ "$2" =~ ^[1-9][0-9]*$ ]] || die "--batch-size must be a positive integer"
      BATCH_SIZE="$2"
      shift 2
      ;;
    *)
      die "Unknown option: $1 (use --help for usage)"
      ;;
  esac
done

if [[ "$ENVIRONMENT" == "beta" ]]; then
  BACKEND_PREFIX="umamoe-backend-beta"
  DEFAULT_ENV_FILE="/opt/umamoe-backend/beta.env"
  DEFAULT_INGEST_ENV_FILE="/opt/umamoe-ingest-beta/env"
  DEFAULT_INGEST_CONTAINER="umamoe-ingest-beta"
else
  BACKEND_PREFIX="umamoe-backend"
  DEFAULT_ENV_FILE="/opt/umamoe-backend/prod.env"
  DEFAULT_INGEST_ENV_FILE="/opt/umamoe-ingest/env"
  DEFAULT_INGEST_CONTAINER="umamoe-ingest"
fi

ENV_FILE="${ENV_FILE:-$DEFAULT_ENV_FILE}"
INGEST_ENV_FILE="${INGEST_ENV_FILE:-$DEFAULT_INGEST_ENV_FILE}"
INGEST_CONTAINER="${INGEST_CONTAINER:-$DEFAULT_INGEST_CONTAINER}"
SENTINEL_PATH="${WORK_DIR%/}/.umapyon-work-dir"

read_env_var() {
  local file="$1"
  local key="$2"
  [[ -f "$file" ]] || return 1
  local line
  line="$(grep -E "^[[:space:]]*${key}=" "$file" | tail -n 1 || true)"
  [[ -n "$line" ]] || return 1
  local value="${line#*=}"
  value="${value%$'\r'}"
  if [[ "$value" == \"*\" && "$value" == *\" ]]; then
    value="${value:1:${#value}-2}"
  elif [[ "$value" == \'*\' && "$value" == *\' ]]; then
    value="${value:1:${#value}-2}"
  fi
  printf '%s' "$value"
}

upsert_env_var() {
  local file="$1"
  local key="$2"
  local value="$3"
  local ts="$4"

  if [[ "$DRY_RUN" == "true" ]]; then
    log_info "[dry-run] Would set ${key}=${value} in ${file}"
    return 0
  fi

  local dir
  dir="$(dirname "$file")"
  [[ -d "$dir" ]] || die "Directory does not exist for env file: $file"

  if [[ -f "$file" ]]; then
    local backup="${file}.bak-${ts}"
    cp -p "$file" "$backup"
    log_info "Saved env backup: ${backup}"
    local tmp
    tmp="$(mktemp "${dir}/.env-update.XXXXXX")"
    chmod --reference="$file" "$tmp" 2>/dev/null || chmod 600 "$tmp"
    if grep -qE "^[[:space:]]*${key}=" "$file"; then
      KEY="$key" VAL="$value" awk '
        BEGIN { k = ENVIRON["KEY"]; v = ENVIRON["VAL"]; updated = 0 }
        $0 ~ "^[[:space:]]*" k "=" {
          print k "=" v
          updated = 1
          next
        }
        { print }
        END {
          if (!updated) print k "=" v
        }
      ' "$file" > "$tmp"
    else
      cat "$file" > "$tmp"
      printf '\n%s=%s\n' "$key" "$value" >> "$tmp"
    fi
    mv "$tmp" "$file"
  else
    (umask 077; printf '%s=%s\n' "$key" "$value" > "$file")
  fi

  log_info "Updated ${key}=${value} in ${file}"
}

resolve_backend_container() {
  if [[ -n "$BACKEND_CONTAINER" ]]; then
    printf '%s' "$BACKEND_CONTAINER"
    return 0
  fi

  local router="${BACKEND_PREFIX}-router"
  if docker inspect "$router" >/dev/null 2>&1; then
    local upstream
    upstream="$(docker exec "$router" sh -c "grep -Eo 'server [^;]+' /etc/nginx/conf.d/default.conf | head -1 | sed 's#server ##'" 2>/dev/null || true)"
    case "$upstream" in
      "${BACKEND_PREFIX}-blue:"*)
        printf '%s-blue' "$BACKEND_PREFIX"
        return 0
        ;;
      "${BACKEND_PREFIX}-green:"*)
        printf '%s-green' "$BACKEND_PREFIX"
        return 0
        ;;
    esac
  fi

  for candidate in "${BACKEND_PREFIX}-blue" "${BACKEND_PREFIX}-green" "$BACKEND_PREFIX"; do
    if [[ "$(docker inspect --format '{{.State.Running}}' "$candidate" 2>/dev/null || true)" == "true" ]]; then
      printf '%s' "$candidate"
      return 0
    fi
  done

  return 1
}

normalize_host_database_url() {
  local raw="$1"
  if [[ "$raw" == *"@host.docker.internal"* ]]; then
    if ! getent hosts host.docker.internal >/dev/null 2>&1; then
      printf '%s' "${raw//@host.docker.internal/@127.0.0.1}"
      return 0
    fi
  fi
  printf '%s' "$raw"
}

load_database_url() {
  local raw="${DATABASE_URL:-}"
  if [[ -z "$raw" && -f "$ENV_FILE" ]]; then
    raw="$(read_env_var "$ENV_FILE" "DATABASE_URL" || true)"
  fi
  if [[ -z "$raw" && -z "$BACKEND_BIN" && -n "$ACTIVE_BACKEND_CONTAINER" ]]; then
    raw="$(docker exec "$ACTIVE_BACKEND_CONTAINER" sh -c 'printf "%s" "${DATABASE_URL:-}"' 2>/dev/null || true)"
  fi
  [[ -n "$raw" ]] || return 1
  normalize_host_database_url "$raw"
}

run_psql_scalar() {
  local sql="$1"
  psql "$HOST_DATABASE_URL" -X -v ON_ERROR_STOP=1 -Atc "$sql"
}

run_backend_cli() {
  if [[ "$DRY_RUN" == "true" ]]; then
    if [[ -n "$BACKEND_BIN" ]]; then
      log_info "[dry-run] Would run: ${BACKEND_BIN} $*"
    else
      log_info "[dry-run] Would run: docker exec ${ACTIVE_BACKEND_CONTAINER:-<active-backend>} /usr/local/bin/umamoe-backend $*"
    fi
    return 0
  fi

  if [[ -n "$BACKEND_BIN" ]]; then
    local -a env_overrides=("DATABASE_URL=${HOST_DATABASE_URL}")
    if [[ -f "$ENV_FILE" ]]; then
      local key val
      for key in COMPANION_WORK_DIR R2_ENDPOINT R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY R2_RUNS_BUCKET R2_REPLAYS_BUCKET R2_SHARES_BUCKET R2_DATA_BUCKET R2_SHARES_PUBLIC_URL R2_DATA_PUBLIC_URL; do
        if [[ -z "${!key:-}" ]]; then
          val="$(read_env_var "$ENV_FILE" "$key" || true)"
          if [[ -n "$val" ]]; then
            env_overrides+=("${key}=${val}")
          fi
        fi
      done
    fi
    env "${env_overrides[@]}" "$BACKEND_BIN" "$@"
  else
    docker exec "$ACTIVE_BACKEND_CONTAINER" /usr/local/bin/umamoe-backend "$@"
  fi
}

check_container_mount() {
  local cname="$1"
  local target="$2"
  local mounts
  mounts="$(docker inspect --format '{{range .Mounts}}{{println .Destination}}{{end}}' "$cname" 2>/dev/null || true)"
  printf '%s\n' "$mounts" | grep -qx "$target"
}

RUN_TS="$(date -u '+%Y%m%dT%H%M%SZ')"
ACTIVE_BACKEND_CONTAINER=""
HOST_DATABASE_URL=""

log_stage "Stage 0: Preflight Checks and Safety Backup (env=${ENVIRONMENT}, dry_run=${DRY_RUN})"

if [[ -n "$BACKEND_BIN" ]]; then
  if [[ "$DRY_RUN" != "true" ]]; then
    [[ -x "$BACKEND_BIN" ]] || die "Backend binary is not executable: $BACKEND_BIN"
  fi
  log_info "Backend execution mode: direct binary (${BACKEND_BIN})"
else
  if command -v docker >/dev/null 2>&1; then
    ACTIVE_BACKEND_CONTAINER="$(resolve_backend_container || true)"
    if [[ -n "$ACTIVE_BACKEND_CONTAINER" ]]; then
      log_info "Resolved active backend container: ${ACTIVE_BACKEND_CONTAINER}"
    elif [[ "$DRY_RUN" == "true" ]]; then
      ACTIVE_BACKEND_CONTAINER="${BACKEND_PREFIX}-blue"
      log_warn "No running backend container detected (dry-run placeholder: ${ACTIVE_BACKEND_CONTAINER})"
    else
      die "Could not find a running ${BACKEND_PREFIX} container (checked router, -blue, -green, and direct name)"
    fi
  elif [[ "$DRY_RUN" == "true" ]]; then
    ACTIVE_BACKEND_CONTAINER="${BACKEND_PREFIX}-blue"
    log_warn "docker CLI not available (dry-run placeholder: ${ACTIVE_BACKEND_CONTAINER})"
  else
    die "docker CLI is required unless --backend-bin is provided"
  fi
fi

if command -v docker >/dev/null 2>&1; then
  ingest_running="$(docker inspect --format '{{.State.Running}}' "$INGEST_CONTAINER" 2>/dev/null || true)"
  if [[ "$ingest_running" == "true" ]]; then
    log_info "Ingest container running: ${INGEST_CONTAINER}"
  elif [[ "$DRY_RUN" == "true" ]]; then
    log_warn "Ingest container ${INGEST_CONTAINER} is not running (dry-run continues)"
  else
    die "Ingest container ${INGEST_CONTAINER} must be running so Stage 4 compaction can pack careers into log.json.zst"
  fi
fi

if [[ -f "$WORK_DIR" ]]; then
  die "Work dir path is a regular file, expected directory: ${WORK_DIR}"
fi
if [[ -d "$WORK_DIR" ]]; then
  if [[ -f "$SENTINEL_PATH" ]]; then
    log_info "Work dir sentinel verified: ${SENTINEL_PATH}"
  else
    log_warn "Work dir exists (${WORK_DIR}) but sentinel is missing: ${SENTINEL_PATH}"
    if [[ "$ENABLE_WORK_DIR" == "true" ]]; then
      if [[ "$DRY_RUN" == "true" ]]; then
        log_info "[dry-run] Would create sentinel file: ${SENTINEL_PATH}"
      else
        touch "$SENTINEL_PATH"
        log_info "Created sentinel file: ${SENTINEL_PATH}"
      fi
    fi
  fi
else
  if [[ "$ENABLE_WORK_DIR" == "true" && "$DRY_RUN" != "true" ]]; then
    die "--enable-work-dir requested but ${WORK_DIR} is not mounted on host"
  fi
  log_warn "Work dir ${WORK_DIR} is not present on this host (R2-only mode)"
fi

if command -v docker >/dev/null 2>&1 && [[ -n "$ACTIVE_BACKEND_CONTAINER" ]]; then
  if check_container_mount "$ACTIVE_BACKEND_CONTAINER" "$WORK_DIR"; then
    log_info "Container mount verified: ${ACTIVE_BACKEND_CONTAINER} -> ${WORK_DIR}"
  else
    if [[ "$ENABLE_WORK_DIR" == "true" && "$DRY_RUN" != "true" ]]; then
      die "${ACTIVE_BACKEND_CONTAINER} does not bind-mount ${WORK_DIR}; redeploy backend after mounting storage box"
    fi
    log_warn "${ACTIVE_BACKEND_CONTAINER} does not bind-mount ${WORK_DIR}"
  fi
  if [[ "$(docker inspect --format '{{.State.Running}}' "$INGEST_CONTAINER" 2>/dev/null || true)" == "true" ]]; then
    if check_container_mount "$INGEST_CONTAINER" "$WORK_DIR"; then
      log_info "Container mount verified: ${INGEST_CONTAINER} -> ${WORK_DIR}"
    else
      if [[ "$ENABLE_WORK_DIR" == "true" && "$DRY_RUN" != "true" ]]; then
        die "${INGEST_CONTAINER} does not bind-mount ${WORK_DIR}; redeploy ingest after mounting storage box"
      fi
      log_warn "${INGEST_CONTAINER} does not bind-mount ${WORK_DIR}"
    fi
  fi
fi

if [[ "$ENABLE_WORK_DIR" == "true" ]]; then
  upsert_env_var "$ENV_FILE" "COMPANION_WORK_DIR" "$WORK_DIR" "$RUN_TS"
  upsert_env_var "$INGEST_ENV_FILE" "COMPANION_WORK_DIR" "$WORK_DIR" "$RUN_TS"
  log_info "Note: Docker containers pick up edited --env-file values when recreated (re-run deploy workflow for backend and ingest)."
fi

HAVE_DB_CHECKS="false"
if command -v psql >/dev/null 2>&1; then
  HOST_DATABASE_URL="$(load_database_url || true)"
  if [[ -n "$HOST_DATABASE_URL" ]]; then
    if run_psql_scalar "SELECT 1" >/dev/null 2>&1; then
      HAVE_DB_CHECKS="true"
      log_info "PostgreSQL connectivity verified"
    elif [[ "$DRY_RUN" == "true" ]]; then
      log_warn "PostgreSQL not reachable during dry-run; skipping live DB inspection"
    else
      die "Failed to connect to PostgreSQL using DATABASE_URL from ${ENV_FILE}"
    fi
  elif [[ "$DRY_RUN" == "true" ]]; then
    log_warn "DATABASE_URL not found in ${ENV_FILE} or container during dry-run; skipping live DB inspection"
  else
    die "DATABASE_URL could not be resolved from environment, ${ENV_FILE}, or ${ACTIVE_BACKEND_CONTAINER}"
  fi
elif [[ "$DRY_RUN" == "true" ]]; then
  log_warn "psql not found during dry-run; skipping live DB inspection"
else
  die "psql is required for preflight schema and dictionary checks"
fi

if [[ "$HAVE_DB_CHECKS" == "true" ]]; then
  missing_objects="$(
    run_psql_scalar "
      SELECT string_agg(obj, ', ')
      FROM (
        SELECT unnest(ARRAY[
          'race_replays',
          'races',
          'race_setups',
          'race_dictionaries',
          'training_runs',
          'careers',
          'career_checks',
          'storage_copy_state',
          'storage_copy_failures'
        ]) AS obj
      ) expected
      WHERE to_regclass('public.' || obj) IS NULL;
    "
  )"
  if [[ -n "$missing_objects" ]]; then
    die "Missing required database tables (run migrations first): ${missing_objects}"
  fi

  missing_triggers="$(
    run_psql_scalar "
      SELECT string_agg(tname, ', ')
      FROM (
        VALUES
          ('race_replays', 'trg_sync_race_from_replay'),
          ('training_runs', 'trg_sync_career_from_training_run')
      ) AS expected(tbl, tname)
      WHERE NOT EXISTS (
        SELECT 1
        FROM pg_trigger tr
        JOIN pg_class cl ON cl.oid = tr.tgrelid
        JOIN pg_namespace ns ON ns.oid = cl.relnamespace
        WHERE ns.nspname = 'public'
          AND cl.relname = expected.tbl
          AND tr.tgname = expected.tname
          AND NOT tr.tgisinternal
          AND tr.tgenabled <> 'D'
      );
    "
  )"
  if [[ -n "$missing_triggers" ]]; then
    die "Missing or disabled companion sync triggers: ${missing_triggers}"
  fi
  log_info "Companion schema tables and active sync triggers verified"
fi

if [[ "$SKIP_BACKUP" == "true" ]]; then
  log_info "Skipping pre-backfill pg_dump snapshot (--skip-backup)"
else
  BACKUP_FILE="${BACKUP_DIR%/}/companion-pre-backfill-${ENVIRONMENT}-${RUN_TS}.dump"
  if [[ "$DRY_RUN" == "true" ]]; then
    log_info "[dry-run] Would run pg_dump -Fc snapshot of companion tables -> ${BACKUP_FILE}"
  else
    command -v pg_dump >/dev/null 2>&1 || die "pg_dump is required unless --skip-backup is passed"
    mkdir -p "$BACKUP_DIR"
    log_info "Creating compressed pg_dump safety snapshot -> ${BACKUP_FILE}"
    (
      umask 077
      pg_dump "$HOST_DATABASE_URL" \
        --format=custom \
        --compress=6 \
        --no-owner \
        --no-privileges \
        --table=public.race_replays \
        --table=public.races \
        --table=public.race_setups \
        --table=public.race_dictionaries \
        --table=public.training_runs \
        --table=public.careers \
        --table=public.career_checks \
        --table=public.storage_copy_state \
        --table=public.storage_copy_failures \
        --file="$BACKUP_FILE"
    )
    log_info "Safety backup written ($(du -h "$BACKUP_FILE" | awk '{print $1}')): ${BACKUP_FILE}"
  fi
fi

log_stage "Stage 1: Train race_dictionaries"

DICT_COUNT="0"
SETUP_SAMPLE_COUNT="0"
NEED_DICT_TRAIN="$RETRAIN_DICT"

if [[ "$HAVE_DB_CHECKS" == "true" ]]; then
  DICT_COUNT="$(run_psql_scalar "SELECT COUNT(*) FROM public.race_dictionaries;")"
  SETUP_SAMPLE_COUNT="$(run_psql_scalar "SELECT COUNT(*) FROM public.race_replays WHERE setup_json IS NOT NULL;")"
  log_info "Existing race_dictionaries=${DICT_COUNT}, race_replays with setup_json=${SETUP_SAMPLE_COUNT}"
  if [[ "$DICT_COUNT" == "0" && "$SETUP_SAMPLE_COUNT" -gt 0 ]]; then
    NEED_DICT_TRAIN="true"
  fi
elif [[ "$DRY_RUN" == "true" ]]; then
  NEED_DICT_TRAIN="true"
fi

if [[ "$NEED_DICT_TRAIN" == "true" ]]; then
  run_backend_cli train-race-dictionary
  if [[ "$RETRAIN_DICT" == "true" ]]; then
    REPACK_SETUPS="true"
  fi
else
  log_info "Skipping dictionary training (already populated; pass --retrain-dict to force)"
fi

if [[ "$HAVE_DB_CHECKS" == "true" ]]; then
  NEW_DICT_COUNT="$(run_psql_scalar "SELECT COUNT(*) FROM public.race_dictionaries;")"
  DICT_LESS_SETUPS="$(run_psql_scalar "SELECT COUNT(*) FROM public.race_setups WHERE dictionary_id IS NULL;")"
  if [[ "$DICT_LESS_SETUPS" -gt 0 && ( "$NEW_DICT_COUNT" -gt 0 || ( "$DRY_RUN" == "true" && "$NEED_DICT_TRAIN" == "true" ) ) ]]; then
    log_info "Detected ${DICT_LESS_SETUPS} race_setups row(s) with dictionary_id IS NULL; enabling --reset repack on Stage 2"
    REPACK_SETUPS="true"
  fi
fi

log_stage "Stage 2: Backfill races and race_setups"

RACES_ARGS=(backfill-companion races)
if [[ "$REPACK_SETUPS" == "true" ]]; then
  RACES_ARGS+=(--reset)
fi
if [[ "$RECOVER_ZOMBIE_TASKS" == "true" ]]; then
  RACES_ARGS+=(--recover-zombie-tasks)
fi
if [[ -n "$BATCH_SIZE" ]]; then
  RACES_ARGS+=(--batch-size "$BATCH_SIZE")
fi
run_backend_cli "${RACES_ARGS[@]}"

log_stage "Stage 3: Backfill careers and career_checks"

CAREERS_ARGS=(backfill-companion careers)
if [[ "$RESET_CAREERS" == "true" ]]; then
  CAREERS_ARGS+=(--reset)
fi
if [[ -n "$BATCH_SIZE" ]]; then
  CAREERS_ARGS+=(--batch-size "$BATCH_SIZE")
fi
run_backend_cli "${CAREERS_ARGS[@]}"

log_stage "Stage 4: Compact legacy careers into log.json.zst"

COMPACTION_ARGS=(backfill-companion compaction --wait-compaction --poll-secs "$POLL_SECS")
if [[ "$RESET_COMPACTION" == "true" ]]; then
  COMPACTION_ARGS+=(--reset)
fi
if [[ -n "$BATCH_SIZE" ]]; then
  COMPACTION_ARGS+=(--batch-size "$BATCH_SIZE")
fi
run_backend_cli "${COMPACTION_ARGS[@]}"

log_stage "Stage 5: Full Parity Verification"

VERIFY_ARGS=(backfill-companion verify)
if [[ "$ALLOW_MISSING_TURNS" == "true" ]]; then
  VERIFY_ARGS+=(--allow-missing-turns)
fi
run_backend_cli "${VERIFY_ARGS[@]}"

log_stage "Stage 6: Step 5 Reversible Read-Cutover Toggles"

cat <<EOF
Reversible Step 5 read-cutover toggles (old tables and legacy R2 files remain untouched):

  Backend env (${ENV_FILE}):
    READ_NEW_RACE_TABLES=true
    READ_NEW_CAREER_TABLES=true

  Statistics env (${STATS_ENV_FILE}):
    READ_NEW_STATISTICS_TABLES=true

Rollback at any time: set those flags back to false and recreate/redeploy the affected services.
EOF

if [[ "$CUTOVER_READS" == "true" ]]; then
  upsert_env_var "$ENV_FILE" "READ_NEW_RACE_TABLES" "true" "$RUN_TS"
  upsert_env_var "$ENV_FILE" "READ_NEW_CAREER_TABLES" "true" "$RUN_TS"

  if [[ -f "$STATS_ENV_FILE" || -d "$(dirname "$STATS_ENV_FILE")" ]]; then
    upsert_env_var "$STATS_ENV_FILE" "READ_NEW_STATISTICS_TABLES" "true" "$RUN_TS"
  else
    log_warn "Statistics env directory not present on this host (${STATS_ENV_FILE}); set READ_NEW_STATISTICS_TABLES=true on the analytics host manually"
  fi

  cat <<EOF

Applied Step 5 read toggles. Recreate containers to load updated env files:
  - Backend: trigger the Build And Deploy Backend workflow (or recreate ${BACKEND_PREFIX})
  - Statistics: cd /srv/apps/umamoe-analytics && docker compose -f deploy/compose.yaml --env-file deploy/.images.env up -d --no-build community-stats
EOF
else
  log_info "Dry summary only for Step 5 toggles; re-run with --cutover-reads (or edit env files manually) to enable new-table reads."
fi

log_info "Companion backfill pipeline finished successfully."
