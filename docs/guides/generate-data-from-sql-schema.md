---
seo_title: "Generate test data from a SQL schema file — SeedKit"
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
- `ALTER TABLE ... ALTER COLUMN ... SET DEFAULT` for any default expression. PostgreSQL `nextval(...)` defaults mark a database-assigned column, whether declared inline or added later.
- `ALTER TABLE ... ALTER COLUMN ... ADD GENERATED ALWAYS AS IDENTITY` and `BY DEFAULT AS IDENTITY`, including sequence options from `pg_dump`

Anything else, such as views, functions, grants, and comments, is skipped. A complete `pg_dump --schema-only` file works as is, including its `\connect` lines and `COPY` blocks:

```sh
pg_dump --schema-only myapp > schema.sql
seedkit preview --schema-file schema.sql --dialect postgres
```

For MySQL, `mysqldump --no-data` produces a file SeedKit can read. For SQLite, use `sqlite3 app.db .schema`.

## Selecting a PostgreSQL schema

SeedKit reads tables in `public` by default. For a dump of another schema, pass the same name to both commands.

```sh
pg_dump --schema-only -n app myapp > schema.sql
seedkit preview --schema-file schema.sql --dialect postgres --schema app
```

SeedKit treats unqualified table names as part of the selected schema. An explicit enum reference such as `public.kind` uses that type even if `app.kind` exists. For an unqualified `kind`, SeedKit looks in the selected schema first, then `public`. Include the referenced `CREATE TYPE` statements in the file if your dump omits them.

## Same result as a live database

The parsed schema matches what SeedKit reads from a database built from the same file: the same types, keys, unique constraints, enum labels, and check constraints. Each dialect follows its own database's rules. For example, MySQL `BOOLEAN` becomes `tinyint`, and SQLite treats `INTEGER PRIMARY KEY` as the row ID.

## Commands that support it

| Command | With `--schema-file` |
| --- | --- |
| [`generate`](/reference/cli/generate.md) | SQL, COPY, JSON, and CSV output |
| [`plan`](/reference/cli/plan.md) | yes |
| [`preview`](/reference/cli/preview.md) | yes |
| [`introspect`](/reference/cli/introspect.md) | yes |
| [`graph`](/reference/cli/graph.md) | yes |
| [`check`](/reference/cli/check.md) | yes |

With no database in the picture, a JSON or CSV export is often the end product, read by a test or loaded by another tool. Add [`--include-keys`](/guides/output-formats.md#keys-the-database-assigns) so each table's serial or identity key is in the file and child rows can be matched to their parents:

```sh
seedkit generate --schema-file schema.sql --dialect postgres --rows 50 --output fixtures.json --include-keys
```

These need a live connection: `generate --output direct`, `reset`, `sample`, and `[[existing_parents]]` in the config.

## Lock files from schema files

A lock written from a schema file records a schema snapshot like any other. Catalog details such as generated constraint names differ between a parsed file and a live database, though, so check such a lock against a schema file:

```sh
seedkit check --schema-file schema.sql --dialect postgres
```

See [Continuous integration](/guides/seed-database-in-ci.md) for a full workflow.
