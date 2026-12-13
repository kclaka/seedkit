---
seo_title: "Seed a test database in CI with GitHub Actions — SeedKit"
myst:
  html_meta:
    description: "Catch schema drift in pull requests and seed test databases in CI."
---

# Continuous integration

Two jobs cover most projects: one fails a pull request when the schema no longer matches the committed lock file, and one seeds a test database before the test suite runs.

## Detect schema drift

`seedkit check` compares the current schema with the snapshot in `seedkit.lock`. It exits with `0` when they match and `1` when they don't, and prints what changed:

```text
Schema drift detected:
  + column: users.phone
  ~ order_items.quantity: type_changed (integer → smallint)
```

With a [schema file](/guides/generate-data-from-sql-schema.md) from your migrations, the check needs no database at all:

```{code-block} yaml
:caption: .github/workflows/seed-data.yml

name: Seed data
on: pull_request

jobs:
  drift:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - run: pip install seedkit
      - run: seedkit check --schema-file db/schema.sql --dialect postgres
```

When it fails, refresh the lock locally and commit it with the migration. `--from-lock --force` keeps the lock's seed and settings and records the new schema:

```sh
seedkit generate --schema-file db/schema.sql --dialect postgres --from-lock --force --output /dev/null
git add seedkit.lock
```

Use `--format json` to read the report from another tool:

```json
{
  "has_drift": true,
  "new_tables": [],
  "removed_tables": [],
  "new_columns": [{ "table": "users", "column": "phone" }],
  "removed_columns": [],
  "changed_columns": [
    {
      "table": "order_items",
      "column": "quantity",
      "change_type": "type_changed",
      "details": "integer → smallint"
    }
  ]
}
```

## Seed a test database

Run your migrations against a service container, then insert the dataset from the lock file. Every run gets the same rows, so tests can rely on them.

```{code-block} yaml
:caption: .github/workflows/test.yml

name: Test
on: pull_request

jobs:
  test:
    runs-on: ubuntu-latest
    services:
      postgres:
        image: postgres:16
        env:
          POSTGRES_PASSWORD: postgres
        ports: ['5432:5432']
        options: >-
          --health-cmd pg_isready
          --health-interval 5s
          --health-timeout 5s
          --health-retries 10
    env:
      DATABASE_URL: postgres://postgres:postgres@localhost:5432/postgres
    steps:
      - uses: actions/checkout@v4
      - run: ./scripts/migrate.sh           # your migrations
      - run: pip install seedkit
      - run: seedkit generate --from-lock --output direct
      - run: ./scripts/test.sh              # your tests
```

`seedkit generate` finds `DATABASE_URL` in the environment, so no `--db` is needed. A lock written with [`--ai`](/guides/ai-classification.md) replays without an API key.

## Other CI systems

SeedKit is one binary with no runtime dependencies, so the same commands work anywhere. Install it with `pip`, `npm`, or a [release archive](https://github.com/kclaka/seedkit/releases/latest), then run `seedkit check` and `seedkit generate --from-lock`.
