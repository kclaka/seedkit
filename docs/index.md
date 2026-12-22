---
hide-toc: true
seo_title: &title "Generate test data from your database schema — SeedKit"
og:title: *title
og:description: &summary "Seed PostgreSQL, MySQL, or SQLite from your database schema, SQL file, Prisma models, or Drizzle tables. Replay the same test data locally and in CI."
myst:
  html_meta:
    description: *summary
---

# SeedKit

:::{container} lead
Generate realistic test data from your schema without writing a seed script.
:::

SeedKit is an open-source command-line tool for **PostgreSQL, MySQL, and SQLite**. It generates related rows from your database schema, a [SQL file](/guides/generate-data-from-sql-schema.md), [Prisma models](/guides/seed-prisma.md), or [Drizzle tables](/guides/seed-drizzle.md).

Suppose you need orders for a checkout test. SeedKit creates customers with unique emails, links each order to a customer, and picks a status and total within the limits your schema sets. You can start with an empty database and keep production data out of your tests.

Commit [`seedkit.lock`](/guides/reproducible-seed-data.md) to reproduce the same generated rows and timestamps on a teammate's laptop or in CI.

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

Each option installs the same `seedkit` command. For a Node.js project, follow the [Prisma](/guides/seed-prisma.md) or [Drizzle](/guides/seed-drizzle.md) guide to install locally and set up seeding with `npx seedkit init`.

## Try it in your browser

The [playground](/playground.md) runs SeedKit on this site. Paste `CREATE TABLE` statements, or start from an example, and see the rows it generates. There is nothing to install.

```{button-ref} playground
:ref-type: doc
:color: primary

Open the playground
```

## Try it without a database

In an empty directory, download the [shop schema](https://github.com/kclaka/seedkit/blob/main/examples/sqlite/schema.sql) and preview three users and three orders. You only need curl and SeedKit.

```sh
curl -fsSLo shop.sql \
  https://raw.githubusercontent.com/kclaka/seedkit/main/examples/sqlite/schema.sql
seedkit preview --schema-file shop.sql --dialect sqlite --rows 3 --seed 42
```

Check the `status` column. The schema allows `paid`, `pending`, and `shipped`, so SeedKit chooses from those three values. [`preview`](/reference/cli/preview.md) shows the rows without inserting them or writing a lock file.

The [full SQLite example](https://github.com/kclaka/seedkit/tree/main/examples/sqlite) inserts 500 users and 500 orders, then joins the tables to show who placed each order.

```{image} ../examples/sqlite/demo.gif
:alt: SeedKit plans and inserts 500 users and 500 orders into SQLite. A join shows each order with its customer, status, and total. SeedKit then checks for schema drift.
:class: homepage-demo
```

## Use your own database

To generate a SQL file for an existing PostgreSQL schema, pass its connection URL. This writes 1,000 rows per table to `seed.sql` and leaves the database unchanged.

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

SeedKit inserts parents first. For cycles, it can fill in a nullable foreign key with an `UPDATE` once both rows exist.
:::

:::{grid-item-card} Constraints from the schema
:link: reference/databases
:link-type: doc

SeedKit uses unique keys, enums, column lengths, and supported `CHECK` expressions. Run `seedkit plan` to flag tables with checks that only the database can validate.
:::

:::{grid-item-card} The same rows everywhere
:link: guides/reproducible-seed-data
:link-type: doc

`seedkit.lock` records the seed and settings, so teammates and CI replay identical data. `seedkit check` flags schema drift.
:::

:::{grid-item-card} Prisma and Drizzle projects
:link: reference/cli/init
:link-type: doc

`npx seedkit init` reads your relations and suggests a fixture. Set how many posts each user gets or pin a known email for a test.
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

SeedKit is free and open source under the MIT license. If it saves you time, [star SeedKit on GitHub](https://github.com/kclaka/seedkit) to help other developers find it.

```{toctree}
:caption: Start here
:maxdepth: 1
:hidden:

playground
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
