---
myst:
  html_meta:
    description: "Compare the schema with seedkit.lock and report drift, for CI."
---

# seedkit check

```text
seedkit check [OPTIONS]
```

Compares the current schema with the snapshot in `seedkit.lock` and reports tables and columns that were added, removed, or changed. It exits with `1` when anything differs, which makes it a one-line CI gate. See [Continuous integration](/guides/seed-database-in-ci.md).

```sh
seedkit check
seedkit check --schema-file db/schema.sql --dialect postgres
seedkit check --format json
```

```text
Schema drift detected:
  + column: users.phone
  ~ order_items.quantity: type_changed (integer → smallint)
```

```text
No schema drift detected.
```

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
| `--format FORMAT` | `text` (default) or `json`. |

## JSON report

```json
{
  "has_drift": true,
  "new_tables": [],
  "removed_tables": [],
  "new_columns": [{ "table": "users", "column": "phone" }],
  "removed_columns": [],
  "changed_columns": [
    {
      "table": "order_items",
      "column": "quantity",
      "change_type": "type_changed",
      "details": "integer → smallint"
    }
  ]
}
```

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | The schema matches the lock |
| `1` | Drift found, or an error such as a missing `seedkit.lock` |

Check a lock written from a schema file against a schema file, and one written from a database against a database. Catalog details such as constraint names differ between the two.
