# Testing

Tests that touch the database need `DATABASE_URL` pointing at a role that may create databases:

```
$env:DATABASE_URL = 'postgres://umamoe:local-dev-only@127.0.0.1:5432/umamoe'
cargo test
```

`#[sqlx::test]` creates a throwaway database per test and drops it afterwards, so the tests never touch the data the dev server uses.

They pass `migrations = false` and apply the migrations under test themselves, because the migration chain is not self-contained: `20251117000000` indexes `daily_stats`, which it never creates. The schema comes from `dev/demo-database.sql`, which `start-backend.ps1` loads into an empty volume, so replaying `migrations/` alone onto a blank database fails. A test database therefore applies only the files its tables come from, read from `migrations/` with `include_str!`.

## When a migration file changes under a database that already applied it

sqlx records a checksum per migration and refuses to boot when one differs (`Migration version mismatch`). That happens on a branch whose migrations were edited after being applied, which is normal for unmerged work and must not reach a deployed environment. A development database can be brought back in line by dropping the tables the edited migrations create, deleting their rows from `_sqlx_migrations`, and letting the server reapply them on the next start; `20261207000000` and `20261207030000` also add columns to tables they do not create (`companion_sync_prefs`, `trainer_support_roster`), so there the checksum has to be refreshed in place instead:

```sql
UPDATE _sqlx_migrations SET checksum = decode('<sha384 of the file>', 'hex') WHERE version = 20261207000000;
```
