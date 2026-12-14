---
myst:
  html_meta:
    description: "Show the schema SeedKit reads and how it classifies each column."
---

# seedkit introspect

```text
seedkit introspect [OPTIONS]
```

Prints each table with its columns, keys and inferred [semantic types](/reference/semantic-types.md). By default it shows the current rules for a fresh run. Use `--from-lock` to see the rules, AI classifications and semantic overrides stored for replay. SeedKit checks for schema drift first. Use it to check the classification before generating, and to find columns that need a [column generator](/guides/column-generators.md).

```sh
seedkit introspect
seedkit introspect --schema-file schema.sql --dialect postgres
seedkit introspect --from prisma
seedkit introspect --from-lock
seedkit introspect --format json > schema.json
```

```text
Database: store (PostgreSQL)
Tables: 4  Columns: 18  Foreign Keys: 3
Enums: 1

━━━ orders ━━━
+------------+--------------------+----------+----+---------+---------------+
| Column     | Type               | Nullable | PK | FK      | Semantic      |
+===========================================================================+
| id         | integer            | NO       | PK |         | AutoIncrement |
| user_id    | integer            | NO       |    | → users | ExternalId    |
| status     | enum(order_status) | NO       |    |         | Status        |
| created_at | timestamptz        | NO       |    |         | CreatedAt     |
+------------+--------------------+----------+----+---------+---------------+
```

Foreign key columns show the table they reference. Their values always come from that table's rows, whatever the Semantic column says.

## Options

| Option | Meaning |
| --- | --- |
| `--db URL` | Database connection URL. Falls back to `DATABASE_URL`, `.env`, then `seedkit.toml`. |
| `--schema NAME` | PostgreSQL schema to read. Default: `public`. |
| `--from drizzle` | Run the local [Drizzle configuration and schema modules](/guides/seed-drizzle.md) to read tables and relations. Use trusted projects only. |
| `--drizzle-config PATH` | Custom Drizzle Kit config. Requires `--from drizzle`. |
| `--from prisma` | Read local [Prisma models](/guides/seed-prisma.md) without connecting to the database. |
| `--prisma-schema PATH` | Custom Prisma 5–7 schema file or directory, or config for the [Prisma 8 preview](/guides/seed-prisma.md#prisma-8-contracts). Requires `--from prisma`. |
| `--schema-file PATH` | Read a SQL file instead of connecting. |
| `--dialect DIALECT` | `postgres`, `mysql`, or `sqlite`. Required with `--schema-file`. |
| `--from-lock` | Check the schema and show replay classifications in the table. |
| `--format FORMAT` | `table` (default) or `json`. |

`--format json` prints the schema as SeedKit sees it: tables, columns with types, nullability, defaults, lengths, keys, constraints, and enum labels. It doesn't include the classification.
