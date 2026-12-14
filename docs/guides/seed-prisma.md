---
seo_title: "Seed Prisma with related test data and prisma db seed — SeedKit"
myst:
  html_meta:
    description: "Use npx seedkit init to set up prisma db seed, save named fixtures from schema.prisma and replay the same test data in CI."
---

# Seed a Prisma project

```{note}
Prisma support is in the development build after 2.3.0. The npm workflow below requires a release that includes `seedkit init`. To try it from source today, use the [SQLite example](https://github.com/kclaka/seedkit/tree/main/examples/prisma).
```

In a Prisma project with a migrated, empty development database, run these commands from the directory containing `package.json`.

```sh
npm install -D @seed-kit/cli
npx seedkit init
npx prisma db seed
```

[`init`](/reference/cli/init.md) finds the schema, suggests a small fixture, and shows the row counts and files it would change. It tests the starter in memory before asking for confirmation. If a `User` has many `posts` and each post has many `comments`, the starter can give you 3 users, 9 posts and 18 comments.

The last command **inserts rows** through the configured seed command. Check your datasource first. If you already have a seed script, SeedKit keeps it. Run `npx seedkit seed` separately in that case.

## Inspect the setup first

```sh
npx seedkit init --dry-run
npx seedkit init --root User
npx seedkit plan
npx seedkit preview --limit 2
```

Run `init` once. It saves the schema path in `seedkit.toml`, including custom locations from Prisma configuration or `package.json`. Use `init --prisma-schema db/app.prisma` to choose a different file or directory during setup. After setup, `plan` and `preview` read the models without connecting to a database.

## Save a fixture your tests can use

Suppose a test needs one account it can find by email, four posts per user and two comments per post. For the [example schema](https://github.com/kclaka/seedkit/blob/main/examples/prisma/schema.prisma), use this `seedkit.toml`. Keep the `schema` path from `init` if your project uses a custom location.

```toml
[source]
from = "prisma"

[generate]
fixture = "blog"
seed = 42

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

To insert the smaller fixture into a fresh database, run **one** of these commands. Prisma forwards arguments after `--` to the seed command.

```sh
npx prisma db seed -- --fixture small
# Equivalent with the SeedKit hook
npx seedkit seed --fixture small
```

For a one-off experiment, `--root` replaces the default fixture. You can also run this before setup by adding `--from prisma`.

```sh
npx seedkit preview --root User --rows 3 \
  --with posts=4,posts.comments=2 --pin email=owner@example.com
```

- Specify each level in a relation path. Each count is per parent. A zero skips the children. SeedKit rejects a derived child count above 1,000,000.
- Each child needs a single-column foreign key. Size a model once per fixture. For a many-to-many count, use an explicit join model. Full-schema generation also handles implicit joins.
- Strings, numbers, booleans and enum variants work as pins. Use fictional values since they are stored in `seedkit.lock`. Leave generated IDs and foreign keys to SeedKit.
- Use [scenarios](/guides/relational-test-fixtures.md) for multiple fixed records or tenant-specific assignments. An explicit `--scenario` also replaces the default fixture.

## Reseed a development database

`seed` inserts data. Running the same fixture twice can violate a unique key. To replace the contents of the selected tables, inspect the deletion counts first.

```sh
npx seedkit reset --dry-run
npx seedkit reset
```

[Reset](/reference/cli/reset.md) clears **every row in the selected tables**, including rows you created yourself. It checks incoming references, preserves `_prisma_migrations` and inserts replacements in the same transaction. Review the tables in the dry run before confirming.

For a **full rebuild of a disposable development database**, `init` can add `npm run db:refresh`. This runs Prisma's destructive migration reset and reapplies migrations. [Prisma 5 and 6](https://www.prisma.io/docs/orm/v6/prisma-migrate/workflows/seeding) run the seed hook on reset. [Prisma 7](https://www.prisma.io/docs/orm/v7/prisma-migrate/workflows/seeding) requires an explicit `prisma db seed`, so the generated script runs it after a successful reset. An existing `db:refresh` script keeps its original behavior.

## Replay in CI

Commit `seedkit.toml`, `seedkit.lock` and the Prisma schema after a successful seed. On a fresh migrated CI database, run the following.

```sh
npx seedkit check --format json
npx seedkit seed --locked
```

The lock records the resolved fixture, pinned fields, seed and reference time. A locked run checks the schema and replays that fixture even if the default has changed. Switching a client ID from `cuid()` to `uuid()` counts as drift. For a fresh run with a fixed reference date, use `--as-of 2025-01-01`.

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

Use a trusted project with Node.js and a locally installed Prisma 5, 6 or 7 CLI. SeedKit supports PostgreSQL, MySQL and SQLite.

- **Model input.** SeedKit uses a temporary schema copy, a dedicated metadata generator and [Prisma Migrate](https://www.prisma.io/docs/cli/v7/migrate/diff). It skips application generators. `npx seedkit introspect` suggests relation paths and `npx seedkit graph --format mermaid` shows the dependencies.
- **Datasource.** Setup and Prisma 7 datasource discovery can execute the project's Prisma configuration. Prisma 7 reads `datasource.url`. Prisma 5 and 6 read the environment variable named in the schema, often `DATABASE_URL` from the project `.env`, or a local SQLite file. Relative SQLite paths resolve from the schema on 5 and 6 and from the configuration file on 7. An explicit `--db` wins. Use it for a literal server URL on 5 or 6.
- **Live checks.** Before writing, SeedKit checks the provider, selected tables, columns, primary keys and relationships against the migrated database. For PostgreSQL outside `public`, set `[database] schema` to match the target. Constraints added only in migration SQL can still block inserts. Use [SQL input](/guides/generate-data-from-sql-schema.md) or a live schema for those constraints.
- **Mappings and IDs.** SeedKit reads `@map`, `@@map`, enum labels, `@updatedAt` and `relationMode = "prisma"`. It generates reproducible fixture IDs in the shapes used by CUID, CUID2, UUID v4 and v7, ULID and Nano ID. Existing parent pools require live schema input.
