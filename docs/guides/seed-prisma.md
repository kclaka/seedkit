---
seo_title: "Seed Prisma with related test data and prisma db seed — SeedKit"
myst:
  html_meta:
    description: "Set up prisma db seed on Prisma 5–7 or npm run db:seed with Prisma 8 contracts. Save named fixtures and replay the same test data in CI."
---

# Seed a Prisma project

SeedKit reads your Prisma models and creates related test data without a custom seed script. For example, you can give every user four posts and every post two comments, then pin the first user’s email so your tests can find that account.

```{note}
SeedKit 2.4.0 and later support the Prisma 5, 6 and 7 workflow below. If you use the Prisma 8 release candidate, see [Prisma 8 contracts](#prisma-8-contracts). To try the workflow in a separate project, use the [SQLite example](https://github.com/kclaka/seedkit/tree/main/examples/prisma).
```

## Preview your data

In a trusted Prisma 5–7 project, run these commands from the directory containing `package.json`. You can preview the rows before creating a database.

```sh
npm install -D @seed-kit/cli
npx seedkit init
npx seedkit preview
```

[`init`](/reference/cli/init.md) finds the schema, suggests a small fixture, and shows the row counts and files it would change. It tests the starter in memory before asking for confirmation. If a `User` has many `posts` and each post has many `comments`, the starter can give you 3 users, 9 posts and 18 comments. [Customize the counts and pin a user](#save-a-fixture-your-tests-can-use) in `seedkit.toml`.

## Seed a development database

After running your migrations, check that your datasource points to an empty development database. To **insert the rows**, run the seed command that SeedKit configured.

```sh
npx prisma db seed
```

If you already have a seed script, `init` keeps it. Use `npx seedkit seed` to run SeedKit separately.

Commit `seedkit.toml` and `seedkit.lock` after the first seed. The starter saves both the seed and the setup date in UTC. When teammates seed fresh databases with the same schema and fixture, their generated timestamps agree and the lock stays untouched. Editing the fixture changes the next run. For strict replay, use [locked seeding in CI](#replay-in-ci).

## Prisma 8 contracts

```{note}
The Prisma 8 preview requires SeedKit 2.6.0 or later. Tests use `prisma@8.0.0-rc.43` and `@prisma/orm-*` packages at `8.0.0-rc.28` on Node.js 24.
```

[Prisma 8 removes `prisma db seed`](https://www.prisma.io/docs/guides/upgrade-prisma-orm/postgresql). SeedKit uses `npm run db:seed` for these projects. Keep the Prisma CLI and the database package installed in the project. Use a trusted project because loading `prisma.config.ts` and TypeScript contracts runs application code, even during a dry run.

If you’ve only run `npx prisma init`, run `npx prisma orm init` first to choose a database and create the contract. Once your project has an `orm` section in `prisma.config.ts`, inspect the proposed fixture before applying it.

```sh
npm install -D @seed-kit/cli
npx seedkit init --dry-run
npx seedkit init
npx seedkit plan
npx seedkit preview
```

SeedKit loads the contract source from `prisma.config.ts` and plans the SQL schema in memory. It supports native Prisma schema files, TypeScript contracts and PostgreSQL projects that use `prisma7Schema(...)`. It reads your latest edits even when the emitted `contract.json` is stale. It leaves Prisma's configuration, generated files and migrations alone.

After preparing an empty development database with your usual Prisma 8 workflow, run the following.

```sh
npm run db:seed
npx seedkit check
npx seedkit reset --locked --dry-run
```

If `db:seed` already exists, SeedKit keeps it. Use `npx seedkit seed` to run the fixture directly. On a fresh CI database, use `npx seedkit seed --locked`. The reset dry run shows the impact of deleting every row in the selected tables. It leaves the database unchanged.

- **Connections** come from `orm.db.connection` or an explicit `--db`. Relative SQLite filenames resolve from the working directory. Use a direct URL for PostgreSQL or MySQL.
- **Fixtures** use model and relation names from the contract. For mapped enums, use the stored labels in `pin`. Keep `schema = "prisma.config.ts"` under `[source]` or supply a custom config with `--prisma-schema PATH`. Stay within a single SQL namespace.
- **Upgrading** from an earlier Prisma installation can change the rendered SQL schema. Review `npx seedkit check` before replacing an old lock. SeedKit leaves existing scripts in place, including any older `db:refresh` script. Use Prisma 8's own migration commands to prepare the database.

## Inspect the setup first

```sh
npx seedkit init --dry-run
npx seedkit init --root User
npx seedkit plan
npx seedkit preview --limit 2
```

Run `init` once. On Prisma 5–7 it saves the schema path in `seedkit.toml`, including custom locations from Prisma configuration or `package.json`. Use `npx seedkit init --prisma-schema db/app.prisma` to choose a different file or directory. On Prisma 8, pass the path to your Prisma configuration file instead. After setup, `plan` and `preview` read the models without connecting to a database.

## Save a fixture your tests can use

Suppose a test needs one account it can find by email, four posts per user and two comments per post. For the [example schema](https://github.com/kclaka/seedkit/blob/main/examples/prisma/schema.prisma), use this `seedkit.toml`. Keep the `schema` path from `init` if you use Prisma 8 or a custom location.

```toml
[source]
from = "prisma"

[generate]
fixture = "blog"
seed = 42
as_of = "2025-01-01"

[fixtures.blog]
root = "User"
rows = 3
with = { posts = 4, "posts.comments" = 2 }
pin = { email = "owner@example.com", role = "OWNER", active = true }

[fixtures.small]
root = "User"
rows = 1
with = { posts = 1 }

[columns."users.role"]
values = ["member"]
```

`blog` creates **3 users, 12 posts and 24 comments**. `pin` sets fields on the first user. The column rule gives every other user the member role. Your app still handles authentication.

Fixture names and paths follow the Prisma model. In this example `User` maps to `users`, `email` maps to `login` and `MEMBER` maps to `member`. Column rules, SQL and plan reports use the database names.

```sh
npx seedkit plan --format json
npx seedkit preview --fixture small
```

To insert the smaller fixture into a fresh database, run **one** of these commands.

```sh
# Any supported Prisma version
npx seedkit seed --fixture small
# Prisma 5–7 with the SeedKit hook
npx prisma db seed -- --fixture small
# Prisma 8 with the SeedKit script
npm run db:seed -- --fixture small
```

For a one-off experiment, `--root` replaces the default fixture. Table flags such as `--include`, `--exclude` and `--table-rows` also replace it and use physical table names. You can run the following command before setup by adding `--from prisma`.

```sh
npx seedkit preview --root User --rows 3 \
  --with posts=4,posts.comments=2 --pin email=owner@example.com
```

- Specify each level in a relation path. Each count is per parent. A zero skips the children. SeedKit rejects a derived child count above 1,000,000.
- Each child needs a single-column foreign key. Size a model once per fixture. For a many-to-many count, use an explicit join model. On Prisma 5–7 full-schema generation also handles implicit joins.
- Strings, numbers, booleans and enum variants work as pins. Use fictional values since they are stored in `seedkit.lock`. Leave generated IDs and foreign keys to SeedKit.
- Use [scenarios](/guides/relational-test-fixtures.md) for multiple fixed records or tenant-specific assignments. An explicit `--scenario` also replaces the default fixture.

## Reseed a development database

`seed` inserts data. Running the same fixture twice can violate a unique key. To replace the contents of the selected tables, inspect the deletion counts first.

```sh
npx seedkit reset --dry-run
npx seedkit reset
```

[Reset](/reference/cli/reset.md) clears **every row in the selected tables**, including rows you created yourself. It checks incoming references, preserves Prisma’s migration and control tables and inserts replacements in the same transaction. Review the tables in the dry run before confirming.

On Prisma 5–7, for a **full rebuild of a disposable development database**, `init` can add `npm run db:refresh`. This runs Prisma's destructive migration reset and reapplies migrations. [Prisma 5 and 6](https://www.prisma.io/docs/orm/v6/prisma-migrate/workflows/seeding) run the seed hook on reset. [Prisma 7](https://www.prisma.io/docs/orm/v7/prisma-migrate/workflows/seeding) requires an explicit `prisma db seed`, so the generated script runs it after a successful reset. An existing `db:refresh` script keeps its original behavior.

## Replay in CI

Check out your Prisma project, including the schema or contract source, `seedkit.toml` and `seedkit.lock`. On a fresh migrated CI database, run the following.

```sh
npx seedkit check --format json
npx seedkit seed --locked
```

The lock records the resolved fixture, pinned fields, seed and reference time. A locked run checks the schema and replays that fixture even if the default has changed. Switching a client ID from `cuid()` to `uuid()` counts as drift. For an existing project without a reference time, add `as_of = "2025-01-01"` under `[generate]` alongside a fixed seed, then seed a fresh database once. `--as-of` overrides that setting for a fresh run.

To review SQL offline, use `npx seedkit generate --locked --output seed.sql`. Standalone SQL assumes fresh auto-increment sequences.

(prisma-from-snaplet)=
## Coming from @snaplet/seed?

Translate a [nested Snaplet Seed call](https://github.com/supabase-community/seed#type-safe-by-default) into a child count. Both examples describe one user with four posts. The SeedKit version uses the Prisma relation name.

::::{container} compare-grid
:::{admonition} Snaplet Seed
:class: verdict

```typescript
await seed.users([{
  email: "owner@example.com",
  posts: (x) => x(4),
}]);
```
:::
:::{admonition} SeedKit
:class: verdict verdict-seedkit

```toml
[fixtures.owner]
root = "User"
rows = 1
pin = { email = "owner@example.com" }
with = { posts = 4 }
```
:::
::::

Add `owner` to the file created by `init` and run `npx seedkit preview --fixture owner`. For fixtures that call app code, such as a password hasher, keep that logic in your script. See [switching from Snaplet Seed](/compare/snaplet-alternative.md).

## How SeedKit reads your project

The following notes apply to trusted projects with Node.js and a locally installed Prisma 5, 6 or 7 CLI. SeedKit supports PostgreSQL, MySQL and SQLite.

- **Model input.** SeedKit uses a temporary schema copy, a dedicated metadata generator and [Prisma Migrate](https://www.prisma.io/docs/cli/v7/migrate/diff). It skips application generators. `npx seedkit introspect` suggests relation paths and `npx seedkit graph --format mermaid` shows the dependencies.
- **Datasource.** Prisma 7 uses `datasource.url` from the project configuration. Setup and Prisma 7 connection discovery can run project code. For SQLite, relative files resolve from the schema on Prisma 5 and 6 and from the configuration file on 7.
- **Schema and target.** An explicit `--db` selects the target for writes and reset inspection. Commands that only read the schema warn that `--db` has no effect on schema input. The saved Prisma source remains active.
- **Live checks.** Before writing, SeedKit checks the provider, selected tables, columns, primary keys and relationships against the migrated database. For PostgreSQL outside `public`, set `[database] schema` to match the target. Constraints added only in migration SQL can still block inserts. Use [SQL input](/guides/generate-data-from-sql-schema.md) or a live schema for those constraints.
- **Mappings and IDs.** SeedKit reads `@map`, `@@map`, enum labels, `@updatedAt` and `relationMode = "prisma"`. It generates reproducible fixture IDs in the shapes used by CUID, CUID2, UUID v4 and v7, ULID and Nano ID. Existing parent pools require live schema input.

## Connect through a direct database URL

On Prisma 5 and 6, SeedKit prefers the schema's [`directUrl`](https://www.prisma.io/docs/orm/v6/reference/prisma-schema-reference#datasource) when it is defined. If your app uses a pool, keep the pooled address in `DATABASE_URL` and put the direct address in a separate environment variable.

```text
datasource db {
  provider  = "postgresql"
  url       = env("DATABASE_URL")
  directUrl = env("DIRECT_URL")
}
```

With this configuration, a missing `DIRECT_URL` stops the write. Without `directUrl`, SeedKit uses the variable named in `url` or a local SQLite file. It checks the process environment and project `.env` first, followed by the schema directory's `.env` and `prisma/.env`. For a literal server `url`, use `--db`.

For a `prisma+postgres://` or `prisma://` URL, get a [direct connection string](https://www.prisma.io/docs/postgres/database/connecting-to-your-database) from your provider. For PostgreSQL this starts with `postgresql://` or `postgres://`. On Prisma 7, set the direct connection in `datasource.url`. To override the target for one run, export `DIRECT_URL` in your shell and run `npx seedkit seed --db "$DIRECT_URL"`. Keep credentials out of source control.
