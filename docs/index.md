---
seo_title: "SeedKit: realistic seed data for PostgreSQL, MySQL, and SQLite"
myst:
  html_meta:
    description: "SeedKit generates realistic seed data for PostgreSQL, MySQL, and SQLite."
---

# SeedKit

SeedKit generates realistic seed data for PostgreSQL, MySQL, and SQLite. It uses foreign keys, unique constraints, supported `CHECK` expressions and enum labels in your schema to generate related rows. The database still checks the final rows. Commit `seedkit.lock` to reproduce the same rows and timestamps on another machine.

Each option installs the same `seedkit` command.

| Method | Install SeedKit |
| --- | --- |
| npm | `npm install -g @seed-kit/cli` |
| pip | `pip install seedkit` |
| Cargo | `cargo install seedkit` |
| Binary | [Download for Linux, macOS, or Windows](https://github.com/kclaka/seedkit/releases/latest) |

**Using Prisma?** Install locally with `npm install -D @seed-kit/cli` and follow the [Prisma guide](/guides/seed-prisma.md) to set up `prisma db seed`.

**Using Drizzle?** Try the [Drizzle guide](/guides/seed-drizzle.md) and SQLite example with a development build.

This example reads a PostgreSQL schema and writes 1,000 rows per table to `seed.sql`.

```{code-block} sh
:class: homepage-example

seedkit generate --db postgres://localhost/myapp --rows 1000 --output seed.sql
```

See [Installation](/start/installation.md) for setup details, follow the [Quick start](/start/quick-start.md) for a worked example, or read [How it works](/start/how-it-works.md) to learn how SeedKit uses your schema.

Coming from Faker, Mockaroo, or Snaplet? See [how SeedKit compares](/compare/index.md).

SeedKit is free and open source under the MIT license. The source is on [GitHub](https://github.com/kclaka/seedkit).

```{toctree}
:caption: Start here
:maxdepth: 1

start/installation
start/quick-start
start/how-it-works
```

```{toctree}
:caption: Guides
:maxdepth: 1

guides/configuration
guides/column-generators
guides/localized-fake-data
guides/generate-data-from-sql-schema
guides/seed-prisma
guides/seed-drizzle
guides/output-formats
guides/reproducible-seed-data
guides/reset-and-reseed-database
guides/relational-test-fixtures
guides/existing-rows
guides/production-like-test-data
guides/ai-classification
guides/seed-database-in-ci
```

```{toctree}
:caption: Comparisons
:maxdepth: 1

Overview <compare/index>
compare/seedkit-vs-faker
compare/mockaroo-alternative
A Snaplet alternative <compare/snaplet-alternative>
```

```{toctree}
:caption: Reference
:maxdepth: 1

reference/cli/index
reference/configuration
reference/semantic-types
reference/databases
```
