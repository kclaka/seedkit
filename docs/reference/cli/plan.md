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

`plan` accepts the input and replay options of [`generate`](/reference/cli/generate.md), including [`--from drizzle`](/guides/seed-drizzle.md), [`--from prisma`](/guides/seed-prisma.md), `--schema-file`, `--scenario`, `--subset`, and `--from-lock`. Use `--format text` (default) or `--format json`. Pass the same `--seed` and `--as-of` to a subsequent fresh run to reuse the displayed reference time and random seed.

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

SeedKit exits with status 1 for blockers such as a required reference without a parent, a cycle requiring a temporary NULL in a required column, insufficient distinct keys, or a required column whose [type has no generator](/reference/databases.md#types-without-a-generator). If preparation fails, for example because a scenario sets conflicting row counts or an existing parent pool is too small, JSON still includes `errors`, `warnings`, and empty table lists. Unresolved counts and settings are omitted. Invalid command-line syntax fails before reporting starts.

For example, if three orders need distinct user IDs and only two users are planned, the plan fails. A partial index with `WHERE user_id IS NOT NULL` has the same effect when every order requires a user ID. If the index applies only to open orders, SeedKit warns because the number of open orders depends on the generated values.

For unique columns, SeedKit checks the number of available values in lists, enums, integer ranges and boolean generators. NULLs consume no distinct values. For a one-to-one foreign key, each child uses the parent at the same row position, even if an earlier child used NULL.

The planner checks the first seeded NULL choice for up to 4,096 relevant positions per column. For larger sets or locks using the original sequential generator, it estimates demand from the NULL rate. `--from-lock` uses the saved generator rules. Older locks can generate values for excluded parents, so the plan warns you to check those keys before loading them.

Warnings alone return status 0. Retries, partial indexes, existing data, and database triggers can still affect the result.
