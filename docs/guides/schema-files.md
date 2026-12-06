---
myst:
  html_meta:
    description: "Generate data from CREATE TABLE statements or a pg_dump file, without a running database."
---

# Schema files

SeedKit can read the schema from a SQL file instead of a database. That's useful in CI, in a fresh checkout before the database is up, or when you only have migrations.

```sh
seedkit generate --schema-file schema.sql --dialect postgres --rows 100 --output seed.sql
```

`--dialect` is required with `--schema-file` and takes `postgres`, `mysql`, or `sqlite`.

## What the file can contain

- `CREATE TABLE` statements, with column types, defaults, `NOT NULL`, primary keys, foreign keys, `UNIQUE`, and `CHECK` constraints
- `CREATE TYPE ... AS ENUM` (PostgreSQL)
- `CREATE UNIQUE INDEX` on plain columns
- `ALTER TABLE ... ADD CONSTRAINT` for keys and checks added after the table
- `ALTER TABLE ... SET DEFAULT nextval(...)`, as `pg_dump` writes for serial columns

Anything else, such as views, functions, grants, and comments, is skipped. A complete `pg_dump --schema-only` file works as is, including its `\connect` lines and `COPY` blocks:

```sh
pg_dump --schema-only myapp > schema.sql
seedkit preview --schema-file schema.sql --dialect postgres
```

For MySQL, `mysqldump --no-data` produces a file SeedKit can read. For SQLite, use `sqlite3 app.db .schema`.

## Same result as a live database

The parsed schema matches what SeedKit reads from a database built from the same file: the same types, keys, unique constraints, enum labels, and check constraints. Each dialect follows its own database's rules. For example, MySQL `BOOLEAN` becomes `tinyint`, and SQLite treats `INTEGER PRIMARY KEY` as the row ID.

## Commands that support it

| Command | With `--schema-file` |
| --- | --- |
| [`generate`](/reference/cli/generate.md) | SQL, COPY, JSON, and CSV output |
| [`preview`](/reference/cli/preview.md) | yes |
| [`introspect`](/reference/cli/introspect.md) | yes |
| [`graph`](/reference/cli/graph.md) | yes |
| [`check`](/reference/cli/check.md) | yes |

These need a live connection: `generate --output direct`, `reset`, `sample`, and `[[existing_parents]]` in the config.

## Lock files from schema files

A lock written from a schema file records a schema snapshot like any other. Catalog details such as generated constraint names differ between a parsed file and a live database, though, so check such a lock against a schema file:

```sh
seedkit check --schema-file schema.sql --dialect postgres
```

See [Continuous integration](/guides/ci.md) for a full workflow.
