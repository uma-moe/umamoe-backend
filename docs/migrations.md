# Migrations

`migrations/00000000000000_baseline.sql` is the entire schema as it stood when the chain was squashed. Every migration after it is a single change applied on top.

## Why it was squashed

The old chain of 119 migrations could not build a database on its own. `20251117000000` indexed `daily_stats`, which it never created, and others assumed objects from `dev/demo-database.sql` — the dump `start-backend.ps1` loads into an empty volume. Fresh databases came up only because that dump was loaded first, and `#[sqlx::test]` could not run the chain at all, which is how the problem surfaced.

## Rules

- New migrations go above the baseline, one file per change.
- A migration file is immutable once any database has applied it. Editing one makes `sqlx` refuse to boot with `Migration version mismatch`; the fix is a new migration, not an edited one.

## A database that predates the squash

It holds 119 rows in `_sqlx_migrations` for files that no longer exist, and `sqlx` will refuse to start. Two ways out:

- Recreate it. For local development `start-backend.ps1` loads `dev/demo-database.sql` into an empty volume and the baseline applies on top, which is the same result the old chain produced.
- Baseline it in place: mark the baseline as applied and remove the squashed rows, so `sqlx` sees a database that is already at the baseline.

```sql
DELETE FROM _sqlx_migrations WHERE version < 20261207000000;
INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
VALUES (0, 'baseline', true, decode('<sha384 of 00000000000000_baseline.sql>', 'hex'), 0);
```
