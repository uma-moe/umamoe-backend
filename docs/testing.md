# Testing

Tests that touch the database need `DATABASE_URL` pointing at a role that may create databases:

```
$env:DATABASE_URL = 'postgres://umamoe:local-dev-only@127.0.0.1:5432/umamoe'
cargo test
```

`#[sqlx::test]` creates a throwaway database per test and drops it afterwards, so the tests never touch the data the dev server uses.

They pass `migrations = false` and apply the migrations under test themselves, because the migration chain is not self-contained: `20251117000000` indexes `daily_stats`, which it never creates. The schema comes from `dev/demo-database.sql`, which `start-backend.ps1` loads into an empty volume, so replaying `migrations/` alone onto a blank database fails. A test database therefore applies only the files its tables come from, read from `migrations/` with `include_str!`.
