---
seo_title: "Snaplet Seed alternative for database seeding — SeedKit"
og:description: &summary "Moving from Snaplet Seed? SeedKit generates seed data from your schema with no generated client and no TypeScript, writes plain SQL, and checks for drift in CI."
myst:
  html_meta:
    description: *summary
---

# A Snaplet alternative for database seeding

**Seed data from your schema, with no client to generate and no code to write.**

SeedKit is a local alternative to Snaplet Seed for PostgreSQL, MySQL, and SQLite. Describe the rows your tests need in a few lines of TOML, generate plain SQL, and replay the same data anywhere from a lock file.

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

## What happened to Snaplet?

[Snaplet shut down in 2024](https://supabase.com/blog/snaplet-is-now-open-source) and released its tools as open source. The Supabase community maintains [Snaplet Seed](https://github.com/supabase-community/seed), and the [Snapshot](https://github.com/supabase-community/snapshot) repository has since been archived. If you're choosing what to use next, here's what SeedKit offers.

## What SeedKit gives you

### No generated client, no TypeScript

Snaplet Seed generates a TypeScript client from your database, you write fixtures against it, and you regenerate it with `npx @snaplet/seed sync` when the schema changes. SeedKit reads the schema every time it runs, so there's nothing to regenerate. Fixtures are a few lines of TOML, so teams writing Python, Ruby, Go, or anything else can use it without a Node project.

### Plain SQL you can commit

SeedKit writes a SQL file you can review, commit, and load anywhere: `psql`, a Docker init script, or `supabase/seed.sql`. It can also insert directly into the database in one transaction. See [output formats](/guides/output-formats.md).

### A drift check for CI

`seedkit check` compares the schema with the snapshot in `seedkit.lock` and fails the build when a migration changes it, so seed data never goes stale without anyone noticing. See [continuous integration](/guides/seed-database-in-ci.md).

### Production's shape, without production's rows

Snapshot copied real rows and masked them. SeedKit's [production sampling](/guides/production-like-test-data.md) takes a different approach: it measures statistics such as how often each status appears and how many projects each workspace has, and generates new rows that follow them. SeedKit skips text by default. Columns you select with `--allow-text` can put their original labels in the profile.

### Insert order and constraints

SeedKit follows foreign keys and handles cycles with nullable references. It reads unique keys, supported `CHECK` expressions, enum labels and column lengths. [`seedkit plan`](/reference/cli/plan.md) can flag common conflicts before a load. The database still checks the final rows.

### One binary, three databases

Install SeedKit with pip, npm, or Cargo. It works with PostgreSQL, MySQL, and SQLite, from a live database or from a schema file without a running server.

## Switching from Snaplet Seed

Using Prisma? [Compare a nested Snaplet call with a SeedKit fixture](prisma-from-snaplet) and see how to connect it to `prisma db seed` on Prisma 5–7 or [`npm run db:seed` on Prisma 8](/guides/seed-prisma.md#prisma-8-contracts).

SeedKit can't run `seed.ts`, so write down what your tests rely on and describe that instead. Most fixtures translate directly:

| In Snaplet Seed | In SeedKit |
| --- | --- |
| Table selection in `seed.config.ts` | Choose tables with `--include` |
| Nested calls for child rows | `per_parent` on the child's foreign key |
| Hard-coded test values | Pinned fields with `records` |
| `npx @snaplet/seed sync` | `seedkit check`, then regenerate |

For example, two workspaces with three projects each, one of them with the slug `acme` that a login test looks up:

```{code-block} toml
:caption: seedkit.toml

[scenarios.onboarding.rows]
workspaces = 2

[scenarios.onboarding.per_parent]
"projects.workspace_id" = 3

[[scenarios.onboarding.records.workspaces]]
slug = "acme"
```

`seedkit generate --scenario onboarding --output seed.sql` writes the fixture, and `--from-lock` replays it in CI. The [scenarios guide](/guides/relational-test-fixtures.md) covers the rest, including keeping references inside a parent.

## Can I keep using Supabase?

Yes. Write the output to `supabase/seed.sql`, which [local Supabase](https://supabase.com/docs/guides/local-development/seeding-your-database) loads on reset, and keep any hand-written setup your project needs. For profiles linked to existing `auth.users` rows, use a live connection and [existing parent keys](/guides/existing-rows.md#across-postgresql-schemas).

## Try it

[Install SeedKit](/start/installation.md) and follow the [quick start](/start/quick-start.md).
