<p align="center">
  <img src="docs/_static/logo.svg" width="72" alt="">
</p>

<h1 align="center">SeedKit</h1>

<p align="center">
  Realistic seed data for PostgreSQL, MySQL, and SQLite.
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

SeedKit uses foreign keys, unique constraints, supported `CHECK` expressions and enum labels in your schema to generate related rows. The database still checks the final rows. Commit `seedkit.lock` to reproduce the same rows and timestamps on another machine.

**New in 2.7.0:** exports and direct loads take about half the time and a fraction of the memory, unique integer keys no longer stop at 10,000 rows, and checks such as `CHECK (end IS NULL OR start < end)` are honored. See the [changelog](CHANGELOG.md).

<p align="center">
  <img src="examples/sqlite/demo.gif" width="860" alt="SeedKit plans and inserts 500 users and 500 orders into SQLite. A join shows each order with its customer, status, and total. SeedKit then checks for schema drift.">
</p>

[Try the SQLite demo](examples/sqlite) with two tables and a foreign key. No database server required.

## Install

```sh
pip install seedkit            # or pipx install seedkit
npm install -g @seed-kit/cli
cargo install seedkit
```

Prebuilt binaries for Linux, macOS, and Windows are on the [releases page](https://github.com/kclaka/seedkit/releases/latest). See [Installation](https://seedkit.org/start/installation/) for details.

## Using Prisma?

SeedKit 2.6.0 and later include a [Prisma 8 preview](https://seedkit.org/guides/seed-prisma/#prisma-8-contracts) alongside Prisma 5, 6 and 7. Follow the [Prisma guide](https://seedkit.org/guides/seed-prisma/) or try the [SQLite example](https://github.com/kclaka/seedkit/tree/main/examples/prisma).

```sh
npm install -D @seed-kit/cli
npx seedkit init
npx seedkit preview
```

Use a trusted project because Prisma 8 loads project code during preview. To seed an empty, migrated development database, run `npx prisma db seed` on Prisma 5–7 or `npm run db:seed` on Prisma 8. If you already have a seed command, SeedKit keeps it. Use `npx seedkit seed` to run the fixture directly.

Edit `seedkit.toml` to give every user four posts and every post two comments, or pin an account your tests can find by email.

## Using Drizzle?

SeedKit 2.5.0 and later read Drizzle tables and `relations()` from TypeScript, including relationships without database foreign keys. In a trusted project with Node.js 22.14 or newer, Drizzle Kit and an empty, migrated development database, run the following.

```sh
npm install -D @seed-kit/cli
npx seedkit init
npx seedkit plan
npm run db:seed
```

If you already have a `db:seed` script, SeedKit keeps it. Run `npx seedkit seed` to insert the fixture separately. Follow the [Drizzle guide](https://seedkit.org/guides/seed-drizzle/) or try the [SQLite example](https://github.com/kclaka/seedkit/tree/main/examples/drizzle).

## Quick start

```sh
# See how SeedKit reads your schema
seedkit introspect --db postgres://localhost/myapp

# Inspect the insertion order and row counts without generating data
seedkit plan --db postgres://localhost/myapp --rows 1000

# Preview a few generated rows per table
seedkit preview --db postgres://localhost/myapp --seed 42 --as-of 2025-01-01

# Check what a reset would delete and preserve
seedkit reset --db postgres://localhost/myapp --dry-run

# Write 1,000 rows per table to a SQL file, or insert them directly
seedkit generate --db postgres://localhost/myapp --rows 1000 --output seed.sql
seedkit generate --db postgres://localhost/myapp --rows 1000 --output direct

# No database running? Read the schema from a file
seedkit generate --schema-file schema.sql --dialect postgres --output seed.sql
```

SeedKit also reads `DATABASE_URL` from the environment or a `.env` file, so `--db` is usually optional. The [quick start](https://seedkit.org/start/quick-start/) walks through a full example.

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

Ask questions or share your setup in [GitHub Discussions](https://github.com/kclaka/seedkit/discussions). Bug reports and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) covers the development setup and how to run the PostgreSQL and MySQL integration tests.

## Support

SeedKit is free and open source, developed by [Kenny Igbechi](https://github.com/kclaka). If it saves you time, consider [sponsoring the project](https://github.com/sponsors/kclaka).

## License

[MIT](LICENSE)
