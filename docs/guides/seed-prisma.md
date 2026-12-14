---
seo_title: "Seed a Prisma database with related test data — SeedKit"
myst:
  html_meta:
    description: "Generate Prisma fixtures from schema.prisma, set exact posts per user, pin a test account and replay the same data in CI."
---

# Seed a Prisma project

```{note}
Available in the development build after 2.3.0. The [SQLite example](https://github.com/kclaka/seedkit/tree/main/examples/prisma) includes build instructions.
```

Suppose a test needs three users with four posts each and two comments on every post. It also needs a known account to look up by email. With `User.posts` and `Post.comments` in your Prisma schema, run this from the project directory.

```sh
seedkit generate --from prisma --root User --rows 3 \
  --with posts=4,posts.comments=2 \
  --pin email=owner@example.com --pin role=OWNER \
  --seed 42 --as-of 2025-01-01 --output seed.sql
```

This writes 3 users, 12 posts and 24 comments to `seed.sql`, plus a `seedkit.lock` for replay. No running database is required. The email and role identify one record. Your app still handles passwords and authentication.

## Start with your own models

Use the Prisma CLI installed in the project (`npm install -D prisma` if needed) and a compatible Node.js runtime. SeedKit looks for `prisma/schema.prisma`, then `schema.prisma`. For a custom location, pass `--prisma-schema PATH` on each command. A directory includes its nested `.prisma` files.

```sh
seedkit introspect --from prisma
seedkit graph --from prisma --format mermaid
seedkit plan --from prisma --root User --rows 3 --with posts=4,posts.comments=2
seedkit preview --from prisma --root User --rows 3 --with posts=4 --limit 2
```

The text output from `introspect` suggests fixture options using the model names and child relations it finds. `plan` shows physical table names and the resolved counts. Use `--format json` with `plan` for CI.

- Omit `--root` to generate all selected tables. Use `--root User` to select just that model, its requested children and the parents needed by their foreign keys. A root selection replaces configured table filters.
- `--with posts=4` gives every user four posts. Add `--with posts.comments=2` to give each post two comments. Specify a count for every level. A count of zero produces no rows for that child. SeedKit rejects a derived child count above 1,000,000 before allocating rows.
- Each child needs a single-column reference to its parent. Each model can have one size in a fixture. For a many-to-many count, use an explicit join model. Implicit join tables participate in ordinary full-schema generation.
- `--pin` sets a field on the first root row. Repeat it to set several fields. Strings, numbers, booleans and enum variants are supported. The generator handles foreign keys and database-assigned IDs. Pinned values are saved in the lock, so use fictional data.
- Use [named scenarios](/guides/relational-test-fixtures.md) for multiple fixed records or tenant-specific assignment rules. `--root` cannot be combined with `--scenario`, `--include`, `--exclude`, `--table-rows`, `--subset` or `--from-lock`.

### One owner, everyone else a member

The fixture flags use Prisma names. SQL, JSON, CSV and `seedkit.toml` use database names. If `User` has `@@map("users")` and `MEMBER` has `@map("member")`, add this to `seedkit.toml`.

```toml
[columns."users.role"]
values = ["member"]
```

Now `--pin role=OWNER` changes only the first row. Without this rule, other users can also receive the owner role.

## Load a fresh development database

For a migrated, empty Prisma 7 development database, review the generated file and verify your configured target before running the write.

```sh
npx prisma db execute --file seed.sql
```

To use [Prisma's seed command](https://www.prisma.io/docs/orm/v7/prisma-migrate/workflows/seeding) instead, set `migrations.seed` to `"prisma db execute --file seed.sql"` in `prisma.config.ts` and run `npx prisma db seed`. The example uses this setup. Run only one of these imports. Standalone SQL assumes fresh auto-increment sequences and can collide with existing keys.

## Replay in CI

Commit the lock and your Prisma schema together. Use the same schema path for both commands.

```sh
seedkit check --from prisma --format json
seedkit generate --from prisma --from-lock --output replay.sql
```

The lock captures the resolved tables, exact child counts, pinned fields and reference time. Changes to client ID defaults such as `cuid()` to `uuid()` count as drift even when both are stored as text.

## What the adapter reads

SeedKit uses the local Prisma 6 or 7 CLI with a temporary copy of the schema. It requests model metadata from a dedicated generator and SQL from [Prisma Migrate](https://www.prisma.io/docs/cli/v7/migrate/diff). This runs local project tooling, so use it in trusted projects. Your application generators and `prisma.config.ts` are left out. SeedKit does not install packages, apply migrations or use your database URL to read the schema.

- Supported providers are PostgreSQL, MySQL and SQLite. For a PostgreSQL namespace other than `public`, pass `--schema NAME`.
- SeedKit reads `@map`, `@@map`, enum labels, `@updatedAt` and relations including `relationMode = "prisma"`. It generates reproducible fixture IDs in the shapes used by CUID, CUID2, UUID v4 and v7, ULID and Nano ID.
- Constraints added only in migration SQL are absent from the Prisma model. Use [SQL input](/guides/generate-data-from-sql-schema.md) or a live database when those constraints matter.
- Use `npx seedkit seed --from prisma` to insert into a migrated project database. `reset --dry-run` inspects the tables that would be cleared. Sampling uses a live connection. Existing parent pools still require live schema input.
