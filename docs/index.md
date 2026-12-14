---
seo_title: "SeedKit: realistic seed data for PostgreSQL, MySQL, and SQLite"
myst:
  html_meta:
    description: "SeedKit generates realistic seed data for PostgreSQL, MySQL, and SQLite."
---

# SeedKit

SeedKit generates realistic seed data for PostgreSQL, MySQL, and SQLite. It uses foreign keys, unique constraints, supported `CHECK` expressions and enum labels in your schema to generate related rows. The database still checks the final rows. Commit `seedkit.lock` to reproduce the same rows and timestamps on another machine.

```console
$ pip install seedkit
$ seedkit generate --db postgres://localhost/myapp --rows 1000 --output seed.sql
```

**Using Prisma?** The [Prisma guide](/guides/seed-prisma.md) shows how to connect `prisma db seed` and save fixtures using your model names in the development build.

Start with [Installation](/start/installation.md), then work through the [Quick start](/start/quick-start.md). [How it works](/start/how-it-works.md) explains what SeedKit does with each part of a schema. The guides cover each feature in depth, and the reference lists every command, flag, and configuration key.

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
