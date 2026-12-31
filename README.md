<p align="center">
  <img src="docs/_static/logo.svg" width="72" alt="">
</p>

<h1 align="center">SeedKit</h1>

<p align="center">
  Generate realistic test data from your schema without writing a seed script.
</p>

<p align="center">
  <a href="https://seedkit.org"><strong>Documentation</strong></a> |
  <a href="https://seedkit.org/start/quick-start/">Quick start</a> |
  <a href="https://seedkit.org/reference/cli/">Commands</a> |
  <a href="https://github.com/kclaka/seedkit/releases">Releases</a> |
  <a href="https://github.com/kclaka/seedkit/discussions">Discussions</a>
</p>

<p align="center">
  <a href="https://github.com/kclaka/seedkit/actions/workflows/ci.yml"><img src="https://github.com/kclaka/seedkit/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI"></a>
  <a href="https://crates.io/crates/seedkit"><img src="https://img.shields.io/crates/v/seedkit" alt="crates.io"></a>
  <a href="https://pypi.org/project/seedkit/"><img src="https://img.shields.io/pypi/v/seedkit" alt="PyPI"></a>
  <a href="https://www.npmjs.com/package/@seed-kit/cli"><img src="https://img.shields.io/npm/v/@seed-kit/cli" alt="npm"></a>
  <a href="LICENSE"><img src="https://img.shields.io/badge/license-MIT-green" alt="MIT license"></a>
</p>

---

SeedKit is an open-source command-line tool for **PostgreSQL, MySQL, and SQLite**. It generates related rows from a database schema, SQL file, [Prisma models](https://seedkit.org/guides/seed-prisma/), or [Drizzle tables](https://seedkit.org/guides/seed-drizzle/).

Testing a checkout page? SeedKit can create customers with unique emails, link each order to a customer, and pick a status and total within the limits your schema sets. You can start with an empty database without copying production data.

Commit `seedkit.lock` so teammates and CI can replay the same generated rows and timestamps.

<p align="center">
  <img src="examples/sqlite/demo.gif" width="860" alt="SeedKit plans and inserts 500 users and 500 orders into SQLite. A join shows each order with its customer, status, and total. SeedKit then checks for schema drift.">
</p>

## Try it in your browser

The [playground](https://seedkit.org/playground/) runs SeedKit on a web page. Paste `CREATE TABLE` statements, or start from an example, and see the rows it generates. Nothing to install, and your schema stays in the browser.

## Try it without a database

In an empty directory with Node.js and curl installed, preview three users and three orders from the [sample schema](https://github.com/kclaka/seedkit/blob/main/examples/sqlite/schema.sql).

```sh
curl -fsSLo shop.sql \
  https://raw.githubusercontent.com/kclaka/seedkit/main/examples/sqlite/schema.sql
npx @seed-kit/cli preview --schema-file shop.sql --dialect sqlite --rows 3 --seed 42
```

Look at `user_id` on each order. SeedKit follows the foreign key to a generated user and picks a status from the table's `CHECK` list. `preview` leaves your database and lock file untouched.

[Run the full SQLite demo](examples/sqlite) to insert 500 users and 500 orders and join them in a query.

If SeedKit saves you time, **[star it on GitHub](https://github.com/kclaka/seedkit)** to help other developers find it.

## Install

Choose one installer. For [Prisma or Drizzle](#using-prisma-or-drizzle), install SeedKit locally in your project instead.

| Package manager | Command |
| --- | --- |
| npm | `npm install -g @seed-kit/cli` |
| pip | `pip install seedkit` or `pipx install seedkit` |
| Cargo | `cargo install seedkit` |

Prebuilt binaries for Linux, macOS, and Windows are on the [releases page](https://github.com/kclaka/seedkit/releases/latest). See [Installation](https://seedkit.org/start/installation/) for details.

## Using Prisma or Drizzle?

In a trusted project with Prisma or Drizzle Kit installed, run these commands from the directory containing `package.json`. Drizzle and the Prisma 8 preview load project code.

```sh
npm install -D @seed-kit/cli
npx seedkit init
npx seedkit preview
```

`init` reads your relations and suggests a set of related records called a **fixture**. It shows the proposed changes before writing `seedkit.toml` and keeps existing seed commands.

For a schema like the [Prisma blog example](https://github.com/kclaka/seedkit/tree/main/examples/prisma), add this fixture to `seedkit.toml`. Each user gets four posts and each post gets two comments. `pin` gives the first user an email your tests can look up.

```toml
[fixtures.blog]
root = "User"
rows = 3
with = { posts = 4, "posts.comments" = 2 }
pin = { email = "owner@example.com" }
```

Run `npx seedkit preview --fixture blog` to see a sample of the **3 users, 12 posts, and 24 comments**. The [Drizzle example](https://github.com/kclaka/seedkit/tree/main/examples/drizzle) also follows relations defined only in TypeScript.

To insert the `blog` fixture into an **empty, migrated development database**, run `npx seedkit seed --fixture blog`. To load the default fixture, use the command that `init` added for your project.

| Project | Seed command |
| --- | --- |
| [Prisma 5–7](https://seedkit.org/guides/seed-prisma/) | `npx prisma db seed` |
| [Prisma 8 preview](https://seedkit.org/guides/seed-prisma/#prisma-8-contracts) | `npm run db:seed` |
| [Drizzle](https://seedkit.org/guides/seed-drizzle/) with Node.js 22.14 or later | `npm run db:seed` |

If your project already had a seed command, run `npx seedkit seed` to load the default fixture directly.

## Quick start

Point SeedKit at a development database. You can also set `DATABASE_URL` in your environment or a `.env` file and omit `--db`.

```sh
# See dependencies, row counts, and constraint warnings
seedkit plan --db postgres://localhost/myapp --rows 1000

# Inspect a few rows without inserting them
seedkit preview --db postgres://localhost/myapp --rows 1000

# Write a SQL file and save the generation settings in seedkit.lock
seedkit generate --db postgres://localhost/myapp --rows 1000 --output seed.sql

# Reproduce the export from the same schema
seedkit generate --db postgres://localhost/myapp --from-lock --output replay.sql
```

To insert those rows directly into an empty development database, use `seedkit seed --db postgres://localhost/myapp --locked`. If you already have data, inspect what a reset would delete with `seedkit reset --db postgres://localhost/myapp --dry-run`.

## What it handles

- **Relationships.** SeedKit inserts parent rows first and can resolve circular references through nullable foreign keys with deferred updates.
- **Constraints.** SeedKit uses unique indexes, enums, column lengths, and supported `CHECK` expressions. `seedkit plan` warns about checks it can't evaluate. The database validates the final rows.
- **Realistic values.** SeedKit [recognizes column names](https://seedkit.org/reference/semantic-types/) and keeps related fields consistent, such as a name and email address.
- **Custom data.** Set value lists, patterns, ranges, locales, and NULL rates in [`seedkit.toml`](https://seedkit.org/guides/configuration/). You can also [sample distributions](https://seedkit.org/guides/production-like-test-data/).
- **Output.** Export SQL, PostgreSQL `COPY`, JSON, or CSV, or insert rows directly in a transaction. JSON and CSV can include the keys the database would assign, so related rows match up in the file.
- **CI.** [Replay a lock file](https://seedkit.org/guides/reproducible-seed-data/) and run `seedkit check` to catch schema changes that affect your test data.

## Documentation

- [Quick start](https://seedkit.org/start/quick-start/) and [how it works](https://seedkit.org/start/how-it-works/)
- [Generate data from a SQL file](https://seedkit.org/guides/generate-data-from-sql-schema/) or [customize column values](https://seedkit.org/guides/column-generators/)
- [Seed a database in CI](https://seedkit.org/guides/seed-database-in-ci/) and [browse all commands](https://seedkit.org/reference/cli/)
- [What's new in 2.8.0](https://github.com/kclaka/seedkit/blob/main/CHANGELOG.md) covers the browser [playground](https://seedkit.org/playground/), more `CHECK` forms and column types, PostgreSQL partitions, and `seedkit init` for any database.

## Contributing

Ask questions or share your setup in [GitHub Discussions](https://github.com/kclaka/seedkit/discussions). Bug reports and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) covers the development setup and how to run the PostgreSQL and MySQL integration tests.

## Support

SeedKit is free and open source, developed by [Kenny Igbechi](https://github.com/kclaka). If it saves you time, consider [sponsoring the project](https://github.com/sponsors/kclaka).

## License

[MIT](LICENSE)
