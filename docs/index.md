---
hide-toc: true
seo_title: "SeedKit: realistic seed data for PostgreSQL, MySQL, and SQLite"
myst:
  html_meta:
    description: "SeedKit generates realistic seed data for PostgreSQL, MySQL, and SQLite."
---

# SeedKit

:::{container} lead
Realistic, constraint-safe seed data for PostgreSQL, MySQL, and SQLite.
:::

SeedKit reads your schema and generates related rows that follow its foreign keys, unique constraints, supported `CHECK` expressions, and enum labels. The database still checks the final rows. Commit `seedkit.lock`, and every machine reproduces the same rows and timestamps.

## Install

::::{tab-set}
:sync-group: installer

:::{tab-item} npm
:sync: npm

```sh
npm install -g @seed-kit/cli
```
:::

:::{tab-item} pip
:sync: pip

```sh
pip install seedkit
```
:::

:::{tab-item} Cargo
:sync: cargo

```sh
cargo install seedkit
```
:::

:::{tab-item} Binary
:sync: binary

Download the archive for Linux, macOS, or Windows from [GitHub Releases](https://github.com/kclaka/seedkit/releases/latest).
:::
::::

Each option installs the same `seedkit` command. **Using Drizzle or Prisma?** Install locally with `npm install -D @seed-kit/cli` and run `npx seedkit init` to set up your fixture. Use `npm run db:seed` for [Drizzle](/guides/seed-drizzle.md) or the [Prisma 8 preview](/guides/seed-prisma.md#prisma-8-contracts), and `npx prisma db seed` for [Prisma 5–7](/guides/seed-prisma.md).

## See it work

```{image} ../examples/sqlite/demo.gif
:alt: SeedKit plans and inserts 500 users and 500 orders into SQLite. A join shows each order with its customer, status, and total. SeedKit then checks for schema drift.
:class: homepage-demo
```

Point SeedKit at a database and choose where the rows go. This reads a PostgreSQL schema and writes 1,000 rows per table to `seed.sql`:

```{code-block} sh
:class: homepage-example

seedkit generate --db postgres://localhost/myapp --rows 1000 --output seed.sql
```

## What it handles

::::{grid} 1 1 2 2
:gutter: 3

:::{grid-item-card} Foreign keys and cycles
:link: start/how-it-works
:link-type: doc

Parents are inserted before the rows that reference them. Circular references are completed with `UPDATE`s once both rows exist.
:::

:::{grid-item-card} Constraints from the schema
:link: reference/databases
:link-type: doc

Unique columns and pairs, supported `CHECK` expressions, enums, and column lengths are read from the schema, not copied into a script.
:::

:::{grid-item-card} The same rows everywhere
:link: guides/reproducible-seed-data
:link-type: doc

`seedkit.lock` records the seed and settings, so teammates and CI replay identical data. `seedkit check` flags schema drift.
:::

:::{grid-item-card} Prisma projects
:link: guides/seed-prisma
:link-type: doc

`npx seedkit init` reads your Prisma schema or Prisma 8 contract and suggests a starter fixture from your relations.
:::
::::

## Next steps

```{button-ref} start/quick-start
:ref-type: doc
:color: primary

Quick start
```

```{button-ref} start/how-it-works
:ref-type: doc
:color: primary
:outline:

How it works
```

```{button-ref} compare/index
:ref-type: doc
:color: primary
:outline:

How SeedKit compares
```

SeedKit is free and open source under the MIT license. The source is on [GitHub](https://github.com/kclaka/seedkit).

```{toctree}
:caption: Start here
:maxdepth: 1
:hidden:

start/installation
start/quick-start
start/how-it-works
```

```{toctree}
:caption: Guides
:maxdepth: 1
:hidden:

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
:hidden:

Overview <compare/index>
compare/seedkit-vs-faker
compare/mockaroo-alternative
A Snaplet alternative <compare/snaplet-alternative>
```

```{toctree}
:caption: Reference
:maxdepth: 1
:hidden:

reference/cli/index
reference/configuration
reference/semantic-types
reference/databases
```

```{toctree}
:caption: Project
:hidden:

Source code <https://github.com/kclaka/seedkit>
Releases <https://github.com/kclaka/seedkit/releases>
Issue tracker <https://github.com/kclaka/seedkit/issues>
```
