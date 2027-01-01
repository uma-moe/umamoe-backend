#!/usr/bin/env bash
set -euo pipefail

EXECUTE=false
ASSUME_YES=false
ENV_FILE=""
DATABASE_URL_OVERRIDE=""
BATCH_SIZE=500

usage() {
  cat <<'EOF'
Usage: scripts/cleanup-legacy-r2.sh [options]

Dry-run by default: lists and counts legacy R2 objects eligible for deletion
for careers with file_format = 1 and races with a row in race_setups.
Never deletes log.json.zst, career_race_files objects, or any key referenced
by races.recording_key or career_races_waiting.recording_key.

Options:
  --env-file <path>      Source R2/DB environment variables from this file
  --database-url <url>   Override DATABASE_URL
  --batch-size <n>       Objects per S3 delete-objects batch (1..1000, default: 500)
  --execute              Perform deletions (without this flag, dry-run only)
  --yes                  Skip interactive confirmation when --execute is set
  -h, --help             Show this help
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --env-file)
      ENV_FILE="${2:-}"
      shift 2
      ;;
    --database-url)
      DATABASE_URL_OVERRIDE="${2:-}"
      shift 2
      ;;
    --batch-size)
      BATCH_SIZE="${2:-}"
      shift 2
      ;;
    --execute)
      EXECUTE=true
      shift
      ;;
    --yes)
      ASSUME_YES=true
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

if ! [[ "$BATCH_SIZE" =~ ^[0-9]+$ ]] || (( BATCH_SIZE < 1 || BATCH_SIZE > 1000 )); then
  echo "Invalid --batch-size: $BATCH_SIZE (expected 1..1000)" >&2
  exit 2
fi

if [[ -n "$ENV_FILE" ]]; then
  if [[ ! -f "$ENV_FILE" ]]; then
    echo "Env file not found: $ENV_FILE" >&2
    exit 1
  fi
  set -a
  source "$ENV_FILE"
  set +a
fi

if [[ -n "$DATABASE_URL_OVERRIDE" ]]; then
  DATABASE_URL="$DATABASE_URL_OVERRIDE"
fi

for cmd in psql aws awk comm grep sed sort wc; do
  if ! command -v "$cmd" >/dev/null 2>&1; then
    echo "Required command not found: $cmd" >&2
    exit 1
  fi
done

R2_RUNS_BUCKET="${R2_RUNS_BUCKET:-umamoe-runs}"
R2_REPLAYS_BUCKET="${R2_REPLAYS_BUCKET:-umamoe-replays}"
R2_SHARES_BUCKET="${R2_SHARES_BUCKET:-umamoe-shares}"

for var in DATABASE_URL R2_ENDPOINT R2_ACCESS_KEY_ID R2_SECRET_ACCESS_KEY; do
  if [[ -z "${!var:-}" ]]; then
    echo "Required environment variable is unset: $var" >&2
    exit 1
  fi
done

export AWS_ACCESS_KEY_ID="$R2_ACCESS_KEY_ID"
export AWS_SECRET_ACCESS_KEY="$R2_SECRET_ACCESS_KEY"
export AWS_DEFAULT_REGION="auto"

TMPDIR_WORK="$(mktemp -d)"
cleanup() {
  rm -rf "$TMPDIR_WORK"
}
trap cleanup EXIT

PROTECTED_REPLAY_KEYS="$TMPDIR_WORK/protected_replay_keys.txt"
PROTECTED_RUN_KEYS="$TMPDIR_WORK/protected_run_keys.txt"
RAW_RUNS_CANDIDATES="$TMPDIR_WORK/raw_runs_candidates.txt"
RAW_REPLAYS_CANDIDATES="$TMPDIR_WORK/raw_replays_candidates.txt"
RAW_SHARES_CANDIDATES="$TMPDIR_WORK/raw_shares_candidates.txt"
FINAL_RUNS_KEYS="$TMPDIR_WORK/final_runs_keys.txt"
FINAL_REPLAYS_KEYS="$TMPDIR_WORK/final_replays_keys.txt"
FINAL_SHARES_KEYS="$TMPDIR_WORK/final_shares_keys.txt"

: >"$PROTECTED_REPLAY_KEYS"
: >"$PROTECTED_RUN_KEYS"
: >"$RAW_RUNS_CANDIDATES"
: >"$RAW_REPLAYS_CANDIDATES"
: >"$RAW_SHARES_CANDIDATES"

run_psql() {
  psql "$DATABASE_URL" -X -v ON_ERROR_STOP=1 -At "$@"
}

list_r2_prefix() {
  local bucket="$1"
  local prefix="$2"
  aws --endpoint-url "$R2_ENDPOINT" s3api list-objects-v2 \
    --bucket "$bucket" \
    --prefix "$prefix" \
    --query 'Contents[].Key' \
    --output text | tr '\t' '\n' | sed '/^None$/d; /^$/d'
}

head_r2_exists() {
  local bucket="$1"
  local key="$2"
  aws --endpoint-url "$R2_ENDPOINT" s3api head-object --bucket "$bucket" --key "$key" >/dev/null 2>&1
}

json_escape() {
  printf '%s' "$1" | sed 's/\\/\\\\/g; s/"/\\"/g'
}

delete_bucket_keys() {
  local bucket="$1"
  local key_file="$2"
  local total
  total="$(wc -l <"$key_file" | tr -d ' ')"
  if (( total == 0 )); then
    return 0
  fi

  local batch=()
  local deleted=0
  while IFS= read -r key; do
    [[ -n "$key" ]] || continue
    batch+=("$key")
    if (( ${#batch[@]} >= BATCH_SIZE )); then
      send_delete_batch "$bucket" "${batch[@]}"
      deleted=$(( deleted + ${#batch[@]} ))
      echo "Deleted ${deleted}/${total} objects from ${bucket}"
      batch=()
    fi
  done <"$key_file"

  if (( ${#batch[@]} > 0 )); then
    send_delete_batch "$bucket" "${batch[@]}"
    deleted=$(( deleted + ${#batch[@]} ))
    echo "Deleted ${deleted}/${total} objects from ${bucket}"
  fi
}

send_delete_batch() {
  local bucket="$1"
  shift
  local payload='{"Objects":['
  local sep=""
  local key escaped
  for key in "$@"; do
    escaped="$(json_escape "$key")"
    payload+="${sep}{\"Key\":\"${escaped}\"}"
    sep=","
  done
  payload+='],"Quiet":true}'
  aws --endpoint-url "$R2_ENDPOINT" s3api delete-objects --bucket "$bucket" --delete "$payload" >/dev/null
}

echo "Collecting protected keys from PostgreSQL..."
run_psql -c "SELECT DISTINCT recording_key FROM races WHERE recording_key IS NOT NULL;" >>"$PROTECTED_REPLAY_KEYS"
if [[ "$(run_psql -c "SELECT to_regclass('career_races_waiting') IS NOT NULL;")" == "t" ]]; then
  run_psql -c "SELECT DISTINCT recording_key FROM career_races_waiting WHERE recording_key IS NOT NULL;" >>"$PROTECTED_REPLAY_KEYS"
fi
if [[ "$(run_psql -c "SELECT to_regclass('career_race_files') IS NOT NULL;")" == "t" ]]; then
  run_psql -c "SELECT DISTINCT file_key FROM career_race_files WHERE file_key IS NOT NULL;" >>"$PROTECTED_REPLAY_KEYS"
  run_psql -c "SELECT DISTINCT file_key FROM career_race_files WHERE file_key IS NOT NULL;" >>"$PROTECTED_RUN_KEYS"
fi
LC_ALL=C sort -u -o "$PROTECTED_REPLAY_KEYS" "$PROTECTED_REPLAY_KEYS"
LC_ALL=C sort -u -o "$PROTECTED_RUN_KEYS" "$PROTECTED_RUN_KEYS"

echo "Scanning file_format = 1 careers..."
CAREER_ROWS="$TMPDIR_WORK/careers_v1.tsv"
INCOMPLETE_ARCHIVE_ACCOUNTS="$TMPDIR_WORK/incomplete_archive_accounts.txt"
: >"$INCOMPLETE_ARCHIVE_ACCOUNTS"
run_psql -F $'\t' -c "
  SELECT account_id, run_mode, to_char(file_month, 'YYYY-MM'), run_id::text, COALESCE(share_id, '')
  FROM careers
  WHERE file_format = 1
    AND file_month IS NOT NULL
  ORDER BY account_id, run_id;
" >"$CAREER_ROWS"

while IFS=$'\t' read -r account_id run_mode ym run_id share_id; do
  [[ -n "$run_id" ]] || continue
  prefix="u/${account_id}/runs/${run_mode}/${ym}/${run_id}/"
  has_compact_log=false
  career_legacy_keys=()
  while IFS= read -r key; do
    [[ -n "$key" ]] || continue
    case "$key" in
      "${prefix}log.json.zst")
        has_compact_log=true
        ;;
      *.zst)
        continue
        ;;
      "${prefix}turns/"*|"${prefix}run.json.gz"|"${prefix}log.json.gz"|"${prefix}meta.json.gz")
        career_legacy_keys+=("$key")
        ;;
    esac
  done < <(list_r2_prefix "$R2_RUNS_BUCKET" "$prefix")

  if [[ "$has_compact_log" != "true" ]]; then
    printf '%s\n' "$account_id" >>"$INCOMPLETE_ARCHIVE_ACCOUNTS"
    if (( ${#career_legacy_keys[@]} > 0 )); then
      echo "WARNING: skipping career ${run_id} (account ${account_id}) because ${prefix}log.json.zst is missing in ${R2_RUNS_BUCKET}" >&2
    fi
    continue
  fi

  if (( ${#career_legacy_keys[@]} > 0 )); then
    for legacy_key in "${career_legacy_keys[@]}"; do
      printf '%s\n' "$legacy_key" >>"$RAW_RUNS_CANDIDATES"
    done
  fi

  if [[ -n "$share_id" ]]; then
    share_key="runs/${share_id}.json.gz"
    if head_r2_exists "$R2_SHARES_BUCKET" "$share_key"; then
      printf '%s\n' "$share_key" >>"$RAW_SHARES_CANDIDATES"
    fi
  fi
done <"$CAREER_ROWS"
LC_ALL=C sort -u -o "$INCOMPLETE_ARCHIVE_ACCOUNTS" "$INCOMPLETE_ARCHIVE_ACCOUNTS"

echo "Scanning fully migrated accounts for legacy monthly archives..."
ELIGIBLE_ARCHIVE_ACCOUNTS="$TMPDIR_WORK/eligible_archive_accounts.txt"
run_psql -c "
  SELECT account_id
  FROM careers
  GROUP BY account_id
  HAVING BOOL_AND(file_format = 1)
  ORDER BY account_id;
" | LC_ALL=C sort -u | comm -23 - "$INCOMPLETE_ARCHIVE_ACCOUNTS" >"$ELIGIBLE_ARCHIVE_ACCOUNTS" || true

while IFS= read -r account_id; do
  [[ -n "$account_id" ]] || continue
  for arch_prefix in "u/${account_id}/runs/archives/" "u/${account_id}/archives/"; do
    while IFS= read -r key; do
      [[ -n "$key" ]] || continue
      if [[ "$key" == *.jsonl.gz ]]; then
        printf '%s\n' "$key" >>"$RAW_RUNS_CANDIDATES"
      fi
    done < <(list_r2_prefix "$R2_RUNS_BUCKET" "$arch_prefix")
  done
done <"$ELIGIBLE_ARCHIVE_ACCOUNTS"

if [[ "$(run_psql -c "SELECT to_regclass('training_runs') IS NOT NULL;")" == "t" ]]; then
  while IFS= read -r arch_key; do
    [[ -n "$arch_key" ]] || continue
    if [[ "$arch_key" != *.zst ]] && head_r2_exists "$R2_RUNS_BUCKET" "$arch_key"; then
      printf '%s\n' "$arch_key" >>"$RAW_RUNS_CANDIDATES"
    fi
  done < <(
    run_psql -c "
      SELECT DISTINCT t.r2_archived_key
      FROM training_runs t
      JOIN careers c ON c.run_id = t.run_id
      WHERE t.r2_archived_key IS NOT NULL
        AND c.file_format = 1
        AND NOT EXISTS (
          SELECT 1
          FROM training_runs t2
          LEFT JOIN careers c2 ON c2.run_id = t2.run_id
          WHERE t2.r2_archived_key = t.r2_archived_key
            AND COALESCE(c2.file_format, 0) <> 1
        );
    "
  )

  while IFS= read -r share_id; do
    [[ -n "$share_id" ]] || continue
    share_key="runs/${share_id}.json.gz"
    if head_r2_exists "$R2_SHARES_BUCKET" "$share_key"; then
      printf '%s\n' "$share_key" >>"$RAW_SHARES_CANDIDATES"
    fi
  done < <(
    run_psql -c "
      SELECT DISTINCT t.share_id
      FROM training_runs t
      JOIN careers c ON c.run_id = t.run_id
      WHERE t.share_id IS NOT NULL
        AND c.file_format = 1;
    "
  )
fi

echo "Scanning races backed by race_setups..."
while IFS= read -r share_id; do
  [[ -n "$share_id" ]] || continue
  share_key="replays/${share_id}.json.gz"
  if head_r2_exists "$R2_SHARES_BUCKET" "$share_key"; then
    printf '%s\n' "$share_key" >>"$RAW_SHARES_CANDIDATES"
  fi
done < <(
  run_psql -c "
    SELECT DISTINCT r.share_id
    FROM races r
    JOIN race_setups rs ON rs.replay_id = r.replay_id
    WHERE r.share_id IS NOT NULL;
  "
)

if [[ "$(run_psql -c "SELECT to_regclass('race_replays') IS NOT NULL;")" == "t" ]]; then
  while IFS= read -r share_id; do
    [[ -n "$share_id" ]] || continue
    share_key="replays/${share_id}.json.gz"
    if head_r2_exists "$R2_SHARES_BUCKET" "$share_key"; then
      printf '%s\n' "$share_key" >>"$RAW_SHARES_CANDIDATES"
    fi
  done < <(
    run_psql -c "
      SELECT DISTINCT rr.share_id
      FROM race_replays rr
      JOIN race_setups rs ON rs.replay_id = rr.replay_id
      WHERE rr.share_id IS NOT NULL;
    "
  )

  while IFS= read -r replay_key; do
    [[ -n "$replay_key" ]] || continue
    if head_r2_exists "$R2_REPLAYS_BUCKET" "$replay_key"; then
      printf '%s\n' "$replay_key" >>"$RAW_REPLAYS_CANDIDATES"
    fi
  done < <(
    run_psql -c "
      SELECT DISTINCT rr.r2_key
      FROM race_replays rr
      JOIN race_setups rs ON rs.replay_id = rr.replay_id
      JOIN races r ON r.replay_id = rr.replay_id
      WHERE rr.r2_key IS NOT NULL
        AND r.recording_key IS NULL;
    "
  )
fi

LC_ALL=C sort -u "$RAW_RUNS_CANDIDATES" \
  | grep -v -E '(\.zst$|^career-races/)' \
  | comm -23 - "$PROTECTED_RUN_KEYS" \
  | comm -23 - "$PROTECTED_REPLAY_KEYS" >"$FINAL_RUNS_KEYS" || true

LC_ALL=C sort -u "$RAW_REPLAYS_CANDIDATES" \
  | grep -v -E '^career-races/' \
  | comm -23 - "$PROTECTED_REPLAY_KEYS" >"$FINAL_REPLAYS_KEYS" || true

LC_ALL=C sort -u "$RAW_SHARES_CANDIDATES" \
  | grep -E '^(runs|replays)/[^/]+\.json\.gz$' \
  | comm -23 - "$PROTECTED_REPLAY_KEYS" >"$FINAL_SHARES_KEYS" || true

if [[ -s "$PROTECTED_REPLAY_KEYS" ]]; then
  overlap_replays="$(comm -12 "$FINAL_REPLAYS_KEYS" "$PROTECTED_REPLAY_KEYS" | wc -l | tr -d ' ')"
  overlap_runs="$(comm -12 "$FINAL_RUNS_KEYS" "$PROTECTED_REPLAY_KEYS" | wc -l | tr -d ' ')"
  if (( overlap_replays > 0 || overlap_runs > 0 )); then
    echo "SAFETY ABORT: protected recording_key overlapped candidate deletion list" >&2
    exit 1
  fi
fi

runs_count="$(wc -l <"$FINAL_RUNS_KEYS" | tr -d ' ')"
replays_count="$(wc -l <"$FINAL_REPLAYS_KEYS" | tr -d ' ')"
shares_count="$(wc -l <"$FINAL_SHARES_KEYS" | tr -d ' ')"
protected_count="$(wc -l <"$PROTECTED_REPLAY_KEYS" | tr -d ' ')"
total_count=$(( runs_count + replays_count + shares_count ))

echo ""
echo "=== Eligible legacy R2 objects ==="
while IFS= read -r key; do
  [[ -n "$key" ]] || continue
  printf '[%s] %s\n' "$R2_RUNS_BUCKET" "$key"
done <"$FINAL_RUNS_KEYS"
while IFS= read -r key; do
  [[ -n "$key" ]] || continue
  printf '[%s] %s\n' "$R2_REPLAYS_BUCKET" "$key"
done <"$FINAL_REPLAYS_KEYS"
while IFS= read -r key; do
  [[ -n "$key" ]] || continue
  printf '[%s] %s\n' "$R2_SHARES_BUCKET" "$key"
done <"$FINAL_SHARES_KEYS"

echo ""
echo "=== Summary ==="
echo "Protected keys (races.recording_key / career_races_waiting.recording_key / career_race_files): ${protected_count}"
echo "Eligible in ${R2_RUNS_BUCKET}: ${runs_count}"
echo "Eligible in ${R2_REPLAYS_BUCKET}: ${replays_count}"
echo "Eligible in ${R2_SHARES_BUCKET}: ${shares_count}"
echo "Total eligible for deletion: ${total_count}"

if [[ "$EXECUTE" != "true" ]]; then
  echo "Dry-run complete (no objects deleted). Pass --execute to delete these objects."
  exit 0
fi

if (( total_count == 0 )); then
  echo "Nothing to delete."
  exit 0
fi

if [[ "$ASSUME_YES" != "true" ]]; then
  printf 'Delete %d legacy R2 object(s)? Type DELETE to confirm: ' "$total_count"
  read -r reply
  if [[ "$reply" != "DELETE" ]]; then
    echo "Aborted."
    exit 1
  fi
fi

delete_bucket_keys "$R2_RUNS_BUCKET" "$FINAL_RUNS_KEYS"
delete_bucket_keys "$R2_REPLAYS_BUCKET" "$FINAL_REPLAYS_KEYS"
delete_bucket_keys "$R2_SHARES_BUCKET" "$FINAL_SHARES_KEYS"

echo "Cleanup complete."
