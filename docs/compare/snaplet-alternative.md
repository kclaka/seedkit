---
og:description: &summary "Moving from Snaplet Seed? Turn a seed.ts fixture into repeatable SQL with SeedKit, and learn when to keep the community Seed or Snapshot tools."
myst:
  html_meta:
    description: *summary
---

# A Snaplet alternative for database seeding

SeedKit is a local alternative to Snaplet Seed for PostgreSQL, MySQL and SQLite. Describe your fixture in a TOML file, generate SQL and replay it from a lock file.

::::{container} compare-grid
:::{admonition} Choose SeedKit if
:class: verdict verdict-seedkit

- your fixtures are row counts, relationships, and a few pinned values
- you want plain SQL you can commit and load anywhere
- you'd rather not maintain a generated client
:::

:::{admonition} Keep Snaplet Seed if
:class: verdict

- fixtures call TypeScript functions or import application code
- records need branching logic that a config file can't express
:::
::::

## At a glance

| | Snaplet Seed (community) | SeedKit |
| --- | --- | --- |
| You write | TypeScript that calls a client generated from your database | A TOML file of row counts, links, and pinned values |
| Runs on | Node.js | One binary, installed with pip, npm, or Cargo |
| After a schema change | Regenerate the client with `npx @snaplet/seed sync` | `seedkit check` reports the drift, then regenerate |
| Your own functions and imports | Yes | No |
| Same data every run | Deterministic generation | Same seed, or replay the lock file |
| Optional AI | Text examples, with an OpenAI or Groq key | [Column classification](/guides/ai-classification.md), with an Anthropic, OpenAI, or Gemini key |

## What happened to Snaplet?

[Snaplet wound down in 2024](https://supabase.com/blog/snaplet-is-now-open-source) and released its tools as open source. The right migration depends on which product you used.

- **Snaplet Seed** generates a typed client from your database. Keep the [community version of `@snaplet/seed`](https://github.com/supabase-community/seed) if your fixtures depend on TypeScript functions, application imports or custom branching.
- **Snaplet Snapshot** captures and transforms existing rows. If you need to reproduce a specific customer's data across tables, look at [Snapshot](https://github.com/supabase-community/snapshot). SeedKit generates new rows.
- **SeedKit** fits teams that want SQL fixtures from a schema file or a live database, with no generated client to maintain.

## Move a fixture from `seed.ts` to SeedKit

Say your script creates two workspaces, each with three projects, and your login test looks up one workspace by its slug, `acme`. Start by writing down those three requirements. SeedKit can't import or execute `seed.ts`.

| Snaplet Seed | SeedKit |
| --- | --- |
| Table selection in `seed.config.ts` | Choose tables with `--include` |
| Nested calls for child rows | Set `per_parent` on the child's foreign key |
| Hard-coded test values | Pin fields with `records` |
| Sync the client with `@snaplet/seed sync` | Run `seedkit check` to detect schema changes, then regenerate the fixture |

### 1. Start with the SQL schema

[Install SeedKit](/start/installation.md) and save these files in an empty directory. This example uses PostgreSQL syntax and can generate SQL without a running server.

```{code-block} sql
:caption: schema.sql

CREATE TABLE workspaces (
  id SERIAL PRIMARY KEY,
  slug TEXT NOT NULL UNIQUE
);

CREATE TABLE projects (
  id SERIAL PRIMARY KEY,
  workspace_id INTEGER NOT NULL REFERENCES workspaces(id),
  name TEXT NOT NULL
);
```

### 2. Describe the rows your tests rely on

```{code-block} toml
:caption: seedkit.toml

[scenarios.onboarding.rows]
workspaces = 2

[scenarios.onboarding.per_parent]
"projects.workspace_id" = 3

[[scenarios.onboarding.records.workspaces]]
slug = "acme"
```

The pinned workspace counts toward the two. The foreign key tells SeedKit how to link the projects. The [scenario](/guides/scenarios.md) tells it how many each workspace needs.

### 3. Check the plan and generate SQL

```sh
seedkit plan --schema-file schema.sql --dialect postgres \
  --scenario onboarding
seedkit generate --schema-file schema.sql --dialect postgres \
  --scenario onboarding --seed 42 --output seed.sql
```

The plan shows two workspaces and six projects. To try the SQL, apply `schema.sql` and then `seed.sql` to a fresh test database. The exported foreign keys assume sequences start at 1. For an existing database, use [direct inserts](/guides/output-formats.md#direct-insert) with a live connection.

Check the requirement your test depends on. This query should return `3`.

```sql
SELECT COUNT(*)
FROM projects p JOIN workspaces w ON w.id = p.workspace_id
WHERE w.slug = 'acme';
```

### 4. Replay the fixture in CI

Commit `schema.sql`, `seedkit.toml` and `seedkit.lock`. On a fresh checkout, use the same schema file to check for drift and regenerate the SQL.

```sh
seedkit check --schema-file schema.sql --dialect postgres
seedkit generate --schema-file schema.sql --dialect postgres \
  --from-lock --output seed.sql
```

After intentionally changing the scenario, repeat step 3 to refresh the [lock file](/guides/lock-files.md). Replay uses the scenario stored in the lock.

## Can I keep using Supabase?

Yes. If your [local Supabase setup](https://supabase.com/docs/guides/local-development/seeding-your-database) already loads `supabase/seed.sql`, review the generated inserts and keep any hand-written setup that your project needs. For profiles linked to existing `auth.users` rows, use a live connection and [existing parent keys](/guides/existing-rows.md#across-postgresql-schemas).

## Can SeedKit restore a Snaplet snapshot?

SeedKit can't restore a snapshot. If you only need similar proportions, [production sampling](/guides/sampling.md) can measure statistics such as the average number of projects per workspace. The resulting profile can include literal enum and selected text labels, so review it before sharing.
