# SeedKit

**Realistic seed data for PostgreSQL, MySQL, and SQLite.**

[Documentation](https://seedkit.org) | [Quick start](https://seedkit.org/start/quick-start/) | [Commands](https://seedkit.org/reference/cli/) | [Source](https://github.com/kclaka/seedkit)

SeedKit uses foreign keys, unique constraints, supported `CHECK` expressions and enum labels in your schema to generate related rows. The database still checks the final rows. Commit `seedkit.lock` to reproduce the same rows and timestamps on another machine.

**New in 2.7.0:** exports and direct loads take about half the time and a fraction of the memory, unique integer keys no longer stop at 10,000 rows, and checks such as `CHECK (end IS NULL OR start < end)` are honored. See the [changelog](https://github.com/kclaka/seedkit/blob/main/CHANGELOG.md).

```console
$ seedkit generate --db postgres://localhost/myapp --rows 1000 --output seed.sql
```

## Install

```sh
pip install seedkit
# or, in its own environment
pipx install seedkit
```

The wheel contains a native binary, so no Rust toolchain is needed. SeedKit is also on [npm](https://www.npmjs.com/package/@seed-kit/cli) and [crates.io](https://crates.io/crates/seedkit).

## Quick start

```sh
# See how SeedKit reads your schema
seedkit introspect --db postgres://localhost/myapp

# Preview a few generated rows per table
seedkit preview --db postgres://localhost/myapp

# Write 1,000 rows per table to a SQL file, or insert them directly
seedkit generate --db postgres://localhost/myapp --rows 1000 --output seed.sql
seedkit generate --db postgres://localhost/myapp --rows 1000 --output direct

# No database running? Read the schema from a file
seedkit generate --schema-file schema.sql --dialect postgres --output seed.sql
```

SeedKit also reads `DATABASE_URL` from the environment or a `.env` file, so `--db` is usually optional. The [quick start](https://seedkit.org/start/quick-start/) walks through a full example.

Using [Prisma](https://seedkit.org/guides/seed-prisma/)? With Node.js and the Prisma CLI installed in your project, run `seedkit preview --from prisma` to inspect related rows without connecting to a database. SeedKit 2.6.0 and later include a [Prisma 8 preview](https://seedkit.org/guides/seed-prisma/#prisma-8-contracts) that loads the project configuration and contract. Use it in trusted projects.

Using [Drizzle](https://seedkit.org/guides/seed-drizzle/)? With Node.js 22.14 or newer, Drizzle Kit and Drizzle ORM installed, run `seedkit preview --from drizzle` in a trusted project to preview related rows from your TypeScript schema.

## What it handles

- **Foreign keys.** Parent rows are inserted before the rows that reference them, and circular references are completed with deferred `UPDATE`s.
- **Constraints.** Unique columns and indexes, `CHECK` lists and ranges, enum types, and column lengths.
- **Realistic values.** SeedKit infers [semantic types](https://seedkit.org/reference/semantic-types/) from column names and keeps related values consistent. A city sits in its state, and `created_at` comes before `updated_at`.
- **Reproducible data.** `seedkit.lock` records the seed and settings, so `--from-lock` gives teammates and CI the same rows.
- **Control when you need it.** Per-column value lists, patterns, ranges, and NULL rates in [`seedkit.toml`](https://seedkit.org/guides/configuration/#editor-support), plus locales, named scenarios, and distributions sampled from production.
- **Any output.** SQL, PostgreSQL `COPY`, JSON, CSV, or direct inserts. SQL, `COPY`, and direct inserts run in one transaction, so a failure leaves the database as it was.
- **CI checks.** `seedkit check` fails a build when the schema drifts from the lock file.

## Documentation

The full documentation is at **[seedkit.org](https://seedkit.org)**. Good places to start:

- [How it works](https://seedkit.org/start/how-it-works/): what SeedKit does with each part of a schema
- [Configuration file](https://seedkit.org/guides/configuration/): connection settings, row counts, and per-table options
- [Column generators](https://seedkit.org/guides/column-generators/): control the values of any column
- [Continuous integration](https://seedkit.org/guides/seed-database-in-ci/): drift checks and seeded test databases
- [Command reference](https://seedkit.org/reference/cli/): every command and flag

## Contributing

Bug reports and pull requests are welcome. [CONTRIBUTING.md](https://github.com/kclaka/seedkit/blob/main/CONTRIBUTING.md) covers the development setup and how to run the PostgreSQL and MySQL integration tests.

## Support

SeedKit is free and open source, developed by [Kenny Igbechi](https://github.com/kclaka). If it saves you time, consider [sponsoring the project](https://github.com/sponsors/kclaka).

## License

[MIT](https://github.com/kclaka/seedkit/blob/main/LICENSE)
