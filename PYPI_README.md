# SeedKit

**Generate realistic test data from your schema without writing a seed script.**

[Documentation](https://seedkit.org) | [Quick start](https://seedkit.org/start/quick-start/) | [Commands](https://seedkit.org/reference/cli/) | [Source](https://github.com/kclaka/seedkit)

SeedKit is an open-source command-line tool for **PostgreSQL, MySQL, and SQLite**. It generates related rows from a database schema, SQL file, [Prisma models](https://seedkit.org/guides/seed-prisma/), or [Drizzle tables](https://seedkit.org/guides/seed-drizzle/).

Testing a checkout page? SeedKit can create customers with unique emails, link each order to a customer, and pick a status and total within the limits your schema sets. You can start with an empty database without copying production data.

Commit `seedkit.lock` so teammates and CI can replay the same generated rows and timestamps.

## Install

```sh
pip install seedkit
# or, in its own environment
pipx install seedkit
```

The wheel contains a native binary, so no Rust toolchain is needed. SeedKit is also on [npm](https://www.npmjs.com/package/@seed-kit/cli) and [crates.io](https://crates.io/crates/seedkit).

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

Using [Prisma](https://seedkit.org/guides/seed-prisma/)? With Node.js and the Prisma CLI installed in your project, run `seedkit preview --from prisma` to inspect related rows without connecting to a database. SeedKit 2.6.0 and later include a [Prisma 8 preview](https://seedkit.org/guides/seed-prisma/#prisma-8-contracts) that loads the project configuration and contract. Use it in trusted projects.

Using [Drizzle](https://seedkit.org/guides/seed-drizzle/)? With Node.js 22.14 or newer, Drizzle Kit and Drizzle ORM installed, run `seedkit preview --from drizzle` in a trusted project to preview related rows from your TypeScript schema.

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

Bug reports and pull requests are welcome. [CONTRIBUTING.md](https://github.com/kclaka/seedkit/blob/main/CONTRIBUTING.md) covers the development setup and how to run the PostgreSQL and MySQL integration tests.

## Support

SeedKit is free and open source, developed by [Kenny Igbechi](https://github.com/kclaka). If SeedKit saves you time, [star it on GitHub](https://github.com/kclaka/seedkit) to help others find it or [sponsor development](https://github.com/sponsors/kclaka).

## License

[MIT](https://github.com/kclaka/seedkit/blob/main/LICENSE)
