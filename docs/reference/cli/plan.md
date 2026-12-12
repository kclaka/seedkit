---
myst:
  html_meta:
    description: "Inspect table selection, insertion order, row counts and constraint risks before generating seed data."
---

# seedkit plan

See the tables SeedKit would populate, in insertion order, without generating rows or writing `seedkit.lock`. Use [`preview`](/reference/cli/preview.md) when you want to see sample values.

```sh
seedkit plan --include orders --table-rows users=3,orders=12 --seed 42 --as-of 2025-01-01
```

For a database with an `orders.user_id` foreign key to `users.id`, including `orders` also brings in its parent.

```text
Generation plan · 2 tables · 15 rows
Seed 42 · as of 2025-01-01T00:00:00Z
1. users — 3 rows
2. orders — 12 rows
   user_id -> users.id (generated)
```

## Options

`plan` accepts the input and replay options of [`generate`](/reference/cli/generate.md), including `--schema-file`, `--scenario`, `--subset`, and `--from-lock`. Use `--format text` (default) or `--format json`. Pass the same `--seed` and `--as-of` to a subsequent fresh run to reuse the displayed reference time and random seed.

SeedKit reads existing parent keys when configured. It skips new AI requests, even with `--ai` or `ai = true`. Replay can still use classifications saved in the lock.

## Reading dependencies

| Source | Where the key comes from |
| --- | --- |
| `generated` | A parent table in this run |
| `existing` | An [existing parent key pool](/guides/existing-rows.md) |
| `configured` | A column override such as `values` |
| `deferred` | An update after both sides of a cycle have been inserted |
| `outside` | A parent outside the selected tables or schema |

## Using the report in CI

```sh
seedkit plan --schema-file schema.sql --dialect postgres --format json > plan.json
```

The JSON report contains `seed`, `as_of`, `total_rows`, `tables`, `preserved_tables`, `warnings`, and `errors`. Each table has a `name`, a planned `rows` count, and a list of `dependencies`. Preserved tables are unselected tables in the inspected schema.

SeedKit exits with status 1 for blockers such as a required reference without a parent, a cycle requiring a temporary NULL in a required column, or insufficient distinct keys. You still get the report for these findings. An input or connection error can stop planning before a report exists.

For example, if three orders need distinct user IDs and only two users are planned, the plan fails. A partial index with `WHERE user_id IS NOT NULL` has the same effect when every order requires a user ID. If the index applies only to open orders, SeedKit warns because the number of open orders depends on the generated values.

Warnings alone return status 0. The checks use schema information and counts. They cannot guarantee that particular values will pass every check, match existing data, or satisfy database triggers.
