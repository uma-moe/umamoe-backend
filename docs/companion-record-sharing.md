# Companion record sharing on beta

Use this guide for the private alpha. Pushing the branches does not deploy the API, apply SQL or publish any records.

| Repository | Branch | Role |
| --- | --- | --- |
| Frontend | `beta` at `4a61d5c1` | Collection pages, sharing controls and direct run links |
| Backend | `codex/cm-records-beta` code at `4b05940` | Profile access, record sharing, public readers and upload defaults |

**Before publishing earlier history**, check for links revoked before the migration. Those records can look like untouched private defaults. The new-uploads-only option below leaves completed history alone.

## Release order

1. Confirm that the database and R2 recording and share locations are isolated from production before starting the API. Verify the simulator configuration. After simulator verification, the replay processor can remove the original recording and its share snapshot from R2. Take a restorable backup before enabling automatic sharing.
2. Deploy the backend to **beta only**. In the backend workflow, select `codex/cm-records-beta` and explicitly set `deploy_target=beta`. The workflow defaults to `both`. Use the usual environment approvals.
3. Confirm SQLx applied `migrations/20261223020004_record_sharing.sql`. It adds `auto_shared` and `sharing_decided` to both record tables. Both default to false. The two upload triggers start disabled. The migration alone does not publish history.
4. Verify the API with an owner and a second Companion user. Deploy the matching web `beta` build before enabling the defaults so owners can inspect and change them.
5. Choose **one** activation path below for this database. The setting is stored even when automatic sharing is disabled. Neither path requires a new desktop upload format.

```sql
SELECT version, success
FROM _sqlx_migrations
WHERE version = 20261223020004;

SELECT tgrelid::regclass AS relation, tgname, tgenabled
FROM pg_trigger
WHERE tgname IN ('training_run_sharing_default', 'race_replay_sharing_default');
```

Expect one successful migration and two triggers. PostgreSQL reports `D` for disabled and `O` for enabled during ordinary writes.

## Activate sharing in the private alpha

**New uploads only** is the safe choice if earlier privacy decisions cannot be reconstructed. Run the following on the confirmed alpha database. Existing completed runs and saved replays stay unchanged. An in-progress run receives its default when it finishes.

```sql
BEGIN;
ALTER TABLE training_runs ENABLE TRIGGER training_run_sharing_default;
ALTER TABLE race_replays ENABLE TRIGGER race_replay_sharing_default;
COMMIT;
```

**New uploads and earlier history** uses `scripts/alpha_record_sharing.sql`. This script enables both triggers and immediately applies each verified trainer's current default to undecided private records with no share ID. It covers completed runs and saved replays. **The script does not check which environment it is running in.**

Before running it, count the affected records and inspect the exclusions. A link revoked before this migration can look exactly like a record that was never shared. Mark known exclusions with `sharing_decided = TRUE` on those specific rows before running the script. If those rows cannot be identified, use the new-uploads-only path. Existing links and decisions recorded after the migration are preserved on reruns.

```sql
WITH candidates AS (
    SELECT 'run' AS kind, account_id
    FROM training_runs
    WHERE status = 'completed' AND visibility = 'private'
      AND share_id IS NULL AND NOT sharing_decided
    UNION ALL
    SELECT 'replay', account_id
    FROM race_replays
    WHERE visibility = 'private' AND share_id IS NULL AND NOT sharing_decided
)
SELECT c.kind, companion_default_visibility(c.account_id) AS target, count(*) AS records
FROM candidates c
JOIN linked_accounts l ON l.account_id = c.account_id
WHERE l.verification_status = 'verified'
GROUP BY 1, 2
ORDER BY 1, 2;
```

Run the script from the backend repository root only after reviewing the counts. Use a configured PostgreSQL service that points at the isolated alpha database.

```sh
psql "service=uma_alpha" -X -v ON_ERROR_STOP=1 -f scripts/alpha_record_sharing.sql
```

Replace `uma_alpha` with the verified local service name. Recheck trigger state and rerun the count query after activation.

## Visibility contract

Global settings and Manage visibility edit one default per trainer for both runs and replays. The profile owner reads and updates `/api/v4/user/profile/{account_id}/visibility` with GET and PUT. Preserve `profile_hidden` and unrelated `hidden_sections` entries when saving. PUT replaces the settings. Only the owner sees the upload preference keys.

| Default | Stored in `hidden_sections` | Effect on new records |
| --- | --- | --- |
| Public | Neither upload key | Eligible for discovery and direct links |
| Unlisted | `unlisted_new_uploads` | Link access only, trainer redaction enabled |
| Private | `private_new_uploads` | Owner only, no share ID |

Public is the alpha default for verified, visible trainers. Hidden profiles and unverified accounts default to Private. Older per-run and per-replay settings resolve to the most restrictive value, with Private taking priority over Unlisted. GET and PUT normalize the old `private_new_runs`, `private_new_replays`, `unlisted_new_runs` and `unlisted_new_replays` keys. Changing the default leaves already decided records alone.

Each collection page has a visibility switch. Hiding Runs also keeps its logs out of visitor rolling luck. Hiding a page does not revoke share links. To revoke a link, set that individual record to Private. Public records still require sign-in and Companion access.

## API reference

Paths below are relative to `/api/v4/companion`. When viewing another trainer, use the public routes and share IDs. Public collection and share readers send `Cache-Control: private, no-store`.

| Page | GET | Hidden section |
| --- | --- | --- |
| Trainees | `/trainees/public/{account_id}` | `trainees` |
| Support cards | `/roster/public/{account_id}` | `support_cards` |
| Pulls | `/gacha/public/{account_id}`, `/luck/public/{account_id}?kind=pulls` | `pulls` |
| Runs | `/training-logs/public/{account_id}` | `runs` |
| Rolling luck | `/luck/public/{account_id}?kind=training`, `/luck/public/{account_id}/runs`, `/training-history/public/{account_id}?ids=...` | `rolling_luck` |
| Replays | `/replays/public/{account_id}` | `replays` |

Visitor training history accepts up to five distinct share IDs per request. Keep the owner-only `training-derived` endpoint out of visitor requests. Rolling luck uses eligible public full logs. Discovery also respects trainer identification, profile visibility, run listing and aggregate preferences.

| Action | Endpoint |
| --- | --- |
| Change a run | `PATCH /runs/{account_id}/{run_id}/share` |
| Change a replay | `PATCH /replays/{account_id}/{replay_id}/share` |
| Open a shared run | `GET /shares/runs/{share_id}?include_log=true` |
| Play a shared replay | `GET /shares/replays/{share_id}?include_payload=true` |

PATCH uses `visibility` with `public`, `unlisted` or `private` and optional `redact_trainer`. Runs also accept `share_scope` of `summary_only` or `full_replay`. Automatic full logs require a completed manual run with recorded turns. Other completed runs get summaries.

Use `/run/{share_id}` and `/replays/{share_id}` for browser links. The older `/training/runs/{share_id}` route remains supported. Always use the API to resolve access. An automatic link can read the original recording without creating a separate R2 share object. An explicit snapshot must never fall back to a private recording if its shared copy is missing. Setup-only races use simulator reconstruction. Redacting the trainer field does not guarantee that the playable race payload is anonymous.

## Acceptance checks

- Use two signed-in Companion accounts and a signed-out browser. Check both settings entry points, each page toggle and owner-only writes. Confirm that visitors cannot retrieve hidden pages or private records.
- Set each default in turn and create a fresh run and replay. Confirm Public appears in eligible listings, Unlisted opens only by link, and Private produces no working share link. Check that changing the default leaves previous records untouched.
- Verify a full manual run, a summary-only run, an R2 replay and a setup-only replay. Revoke a working link and reload it as the visitor. Confirm that private data never appears after a refresh or an account change.
- Check an anonymous CM entry and a visitor recap. The visitor should see only permitted results, with no owner-only runner details or private replay requests.

For local backend verification, use a disposable loopback PostgreSQL instance. Set `DATABASE_URL` and `ACCOUNT_TEST_DATABASE_URL` to that same test instance.

```sh
cargo fmt --check
cargo check --locked
cargo test --locked
cargo test --locked handlers::companion -- --ignored --test-threads=4 --skip synthetic_field_replays_and_estimates_on_local_engine
```

The last command excludes the live simulator test. The loopback simulator fixture covers sharing and revoking setup-only replays. Verify simulator playback separately with a configured engine.

## Stop automatic sharing

```sql
BEGIN;
ALTER TABLE training_runs DISABLE TRIGGER training_run_sharing_default;
ALTER TABLE race_replays DISABLE TRIGGER race_replay_sharing_default;
COMMIT;
```

This stops new automatic decisions. Existing links, including those created by a backfill, remain active. To reverse unintended publication, use the pre-activation backup to identify affected records and revoke them through the owner sharing flow. Preserve subsequent owner decisions. Do not remove the columns while the updated API is running.
