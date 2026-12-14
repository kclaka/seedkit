---
seo_title: "Seed a Drizzle ORM database with related test data — SeedKit"
myst:
  html_meta:
    description: "Create fixtures from Drizzle TypeScript schemas and relations, preview the rows, seed PostgreSQL, MySQL or SQLite and replay the same fixture in CI."
---

# Seed a Drizzle project

```{note}
Drizzle support is in development. SeedKit 2.4.0 does not include it. Follow the [SQLite example](https://github.com/kclaka/seedkit/tree/main/examples/drizzle) to run it from source. The npm commands below assume a local CLI with Drizzle support.
```

Suppose your tests need an account they can find by email, a few articles for each author and comments on every article. SeedKit reads your TypeScript tables, including [Drizzle relations](https://orm.drizzle.team/docs/relations) that have no database foreign key. You can inspect the result before migrating or inserting anything.

## Set up the project

Use a trusted project with [Node.js 22.14 or newer](https://nodejs.org/api/fs.html#fsglobsyncpattern-options) for schema glob support. SeedKit uses the project's installed `drizzle-kit` and `drizzle-orm`. The tested versions are 0.31.11 and 0.45.4 respectively. **Loading the configuration and schema runs project code**, even during `init --dry-run`, `plan` and `preview`.

From the directory containing `package.json` and `drizzle.config.ts`, run the following with a migrated, empty development database.

```sh
npm install -D @seed-kit/cli
npx seedkit init
npm run db:seed
```

[`init`](/reference/cli/init.md) suggests a fixture from your relationships, generates it in memory and shows the files it would change. Confirm to save `seedkit.toml` and add `"db:seed": "seedkit seed"` to `package.json`. If you already have a `db:seed` script, SeedKit keeps it. Use `npx seedkit seed` to run your new fixture separately.

You can try the first two commands below before setup. For a custom [Drizzle Kit config](https://orm.drizzle.team/docs/drizzle-config-file), use the third command to save its location.

```sh
npx seedkit introspect --from drizzle
npx seedkit init --dry-run
npx seedkit init --drizzle-config config/dev.ts --root users
```

When both Prisma and Drizzle are present, choose `npx seedkit init --from drizzle`. SeedKit reads `schema` paths, directories, globs and arrays from the config relative to the working directory. Include the modules that export your relations.

## Name a fixture using TypeScript properties

In the [example schema](https://github.com/kclaka/seedkit/blob/main/examples/drizzle/schema.ts), `users` maps to the SQL table `accounts`. Its `email` property maps to `login`. The `articles` relation links a user to the `posts` export. The foreign key on `comments.postId` links each comment to one article.

Replace the starter file with this fixture to create 3 accounts, 12 articles and 24 comments. The first account has a known login for tests.

```toml
[source]
from = "drizzle"
schema = "drizzle.config.ts"

[generate]
fixture = "blog"
seed = 42
as_of = "2026-01-15"

[fixtures.blog]
root = "users"
rows = 3
with = { articles = 4, "articles.comments" = 2 }
pin = { email = "owner@example.com", role = "owner" }

[fixtures.small]
root = "users"
rows = 1
with = { articles = 1 }
```

```sh
npx seedkit plan --fixture blog --format json
npx seedkit preview --fixture small
npx seedkit preview --root users --rows 2 --with articles=3 --pin role=owner
```

`plan` reports physical table names, dependencies and potential constraint failures. `preview` generates sample rows. Neither writes a lock or opens a database connection. The database checks the final rows at insert time.

- **Fixture names** come from named TypeScript exports, relation properties and scalar properties. Use database names for `--include`, `--exclude`, `--table-rows` and `[columns]`.
- **Child counts** use the inverse of a `one()` link with `fields` and `references`. A single unambiguous foreign key also gives you a path named after the child export. Use matching `relationName` values when two links point to the same table. Run `npx seedkit introspect` to see suggested paths.
- **Scope** is one path per table and one column per sized relationship. Use an explicit join table for many-to-many data. This integration targets the `relations()` API. It does not interpret custom JavaScript default functions as generators.

## Seed and replay

SeedKit reads `dbCredentials.url` from the config for writes and reset inspection. Use a local SQLite filename, a `file:` path, or a direct PostgreSQL or MySQL URL. For other credential layouts pass `--db`, for example `npx seedkit seed --db "$DATABASE_URL"`. Keep credentials out of source control. SeedKit checks the selected tables, column types, keys and relationships against the target before writing.

Commit your schema, `seedkit.toml` and `seedkit.lock` after a successful run. In CI, install dependencies and apply migrations to a fresh test database, then run the following.

```sh
npx seedkit check
npx seedkit seed --locked
```

`check` compares the project schema with the lock. Replay uses the saved counts, pins, seed and time. Fresh runs also use the seed and UTC reference date saved by `init`. Database-assigned IDs depend on the current database state.

## Reset the selected tables

```sh
npx seedkit reset --locked --dry-run
npx seedkit reset --locked
```

**Reset deletes every row in the selected tables**, including rows you added manually. Review the dry run before confirming. SeedKit protects the migration table and checks incoming foreign keys and exported application relations from tables outside the fixture. It cannot see application relations that your schema modules omit. See [reset safety and database permissions](/guides/reset-and-reseed-database.md).

For PostgreSQL, select one namespace with `--schema` or `[database] schema`. Cross-schema links and `tablesFilter` are unsupported. Use a dedicated configuration that exports the tables and relations needed for the fixture.
