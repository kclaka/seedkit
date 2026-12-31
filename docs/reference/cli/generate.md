---
myst:
  html_meta:
    description: "Generate seed data and write it to a file, stdout, or the database."
---

# seedkit generate

```text
seedkit generate [OPTIONS]
```

Reads the schema and generates rows for every selected table. `seedkit seed` is shorthand for `seedkit generate --output direct`. It accepts the generation options without the output flags.

With Prisma or Drizzle input, `--db` sets the live target. SeedKit still reads the schema from the project. Before inserting, SeedKit checks the selected tables, columns, primary keys and relationships against the live database. Run migrations first.

- [Drizzle](/guides/seed-drizzle.md) uses `dbCredentials.url` unless you specify `--db`. Loading the schema runs the project configuration and schema modules.
- The [Prisma 8 preview](/guides/seed-prisma.md#prisma-8-contracts) runs the project config and loads the contract for every schema read. Writes use `orm.db.connection` or `--db`.
- Prisma 7 loads the project configuration for writes and reset inspection.
- Prisma 5 and 6 use `directUrl` when configured and `url` otherwise. A missing direct variable stops the write. SeedKit looks in the process environment and project `.env`, then beside the schema and in `prisma/.env`.
- For `prisma+postgres://` or `prisma://`, provide a direct database connection string with `--db`. Also use `--db` for a literal server `url` in a Prisma 5 or 6 schema.

```sh
seedkit generate --rows 1000 --output seed.sql
seedkit generate --rows 1000 --output direct
seedkit generate --rows 100 --table-rows orders=500 --seed 42 --output data.json
seedkit generate --rows 100 --output fixtures.json --include-keys
seedkit generate --from-lock --output seed.sql
seedkit generate --schema-file schema.sql --dialect mysql --rows 50
```

For [Prisma](/guides/seed-prisma.md) or [Drizzle](/guides/seed-drizzle.md) projects, run `npx seedkit init` once, then `npx seedkit seed` to insert the default fixture. `npx seedkit seed --locked` replays the last saved fixture. Successful replay keeps a current lock unchanged. Unversioned locks gain expression fingerprints on their first successful replay.

`seedkit seed` appends rows. Repeating a fixture can violate a unique constraint. To replace the data, preview [`seedkit reset --dry-run`](/reference/cli/reset.md) with the same database and fixture options. Review the affected tables before running `seedkit reset`. It deletes **every row in those tables**, including rows created outside SeedKit.

## Source

| Option | Meaning |
| --- | --- |
| `--db URL` | Database connection URL. Falls back to `DATABASE_URL`, `.env`, then `seedkit.toml`. |
| `--schema NAME` | PostgreSQL schema to read. Default: `public`. |
| `--from drizzle` | Run the local [Drizzle configuration and schema modules](/guides/seed-drizzle.md) to read tables and relations. Use trusted projects only. |
| `--drizzle-config PATH` | Custom Drizzle Kit config. Requires `--from drizzle`. |
| `--from prisma` | Read local [Prisma models](/guides/seed-prisma.md) without connecting to the database. |
| `--prisma-schema PATH` | Custom Prisma 5–7 schema file or directory, or config for the [Prisma 8 preview](/guides/seed-prisma.md#prisma-8-contracts). Requires `--from prisma`. |
| `--schema-file PATH` | Read `CREATE TABLE` statements or a `pg_dump --schema-only` file instead of connecting. See [Schema files](/guides/generate-data-from-sql-schema.md). |
| `--dialect DIALECT` | SQL dialect of `--schema-file`: `postgres`, `mysql`, or `sqlite`. Required with `--schema-file`. |

## What to generate

| Option | Meaning |
| --- | --- |
| `--fixture NAME` | Select a saved fixture. Defaults to `[generate] fixture`. |
| `--root MODEL` | Start with this Prisma model or Drizzle table export and include its dependencies. Select the source via `--from` or `[source]`. |
| `--with RELATION=N` | Children per parent, such as `--with posts=4,posts.comments=2`. Requires `--root`. |
| `--pin FIELD=VALUE` | Set one scalar field on the first root record. Repeat for additional fields. Requires `--root`. |
| `--rows N` | Rows per table. Default: `[generate] rows` in `seedkit.toml`, or 100. |
| `--table-rows TABLE=N,...` | Row counts for particular tables, such as `users=500,orders=2000`. |
| `--include TABLE,...` | Only these tables. |
| `--exclude TABLE,...` | All tables except these. |
| `--seed N` | Random seed. Combine with `--as-of` to reproduce timestamps on fresh runs. Default: random, recorded in the lock. |
| `--as-of DATE_OR_TIME` | Reference date at midnight UTC (`2025-01-01`) or RFC 3339 timestamp with an offset (`2025-01-01T09:00:00+01:00`). Defaults to `[generate] as_of` or the current time. |
| `--scenario NAME` | A named fixture from `[scenarios]` in `seedkit.toml`. See [Scenarios](/guides/relational-test-fixtures.md). |
| `--locale CODE` | Localize names, places, companies, and phone numbers, such as `de_DE`. See [Locales](/guides/localized-fake-data.md). |
| `--subset PATH` | Follow distributions from a profile written by [`seedkit sample`](/reference/cli/sample.md). |
| `--ai` | Classify unrecognized columns with an LLM. See [AI classification](/guides/ai-classification.md). |
| `--model NAME` | Model to use with `--ai`, such as `claude-sonnet-5-5`, `gpt-6-luna`, or `gemini-3.5-flash-lite`. |

Use a four-digit year from 0001 through 9999 for `--as-of`. The date must also stay within that range after conversion to UTC.

For MySQL, choose a reference time that fits the columns you generate. `TIMESTAMP` accepts 1970-01-01 00:00:01 through 2038-01-19 03:14:07 UTC. `DATE` and `DATETIME` accept years 1000 through 9999. Generated dates can fall before or after the reference time. If one crosses a limit, move the reference time farther from the boundary.

## Replay

| Option | Meaning |
| --- | --- |
| `--from-lock`, `--locked` | Use the seed and settings in `seedkit.lock`. Can't be combined with `--rows`, `--seed`, `--as-of`, `--table-rows`, `--include`, `--exclude`, `--root`, `--fixture`, `--scenario`, `--locale`, or `--ai`. A replacement `--subset` path must match the recorded profile digest. |
| `--force` | With `--from-lock`, replay even though the schema or existing parent keys changed. |

When you read PostgreSQL directly, SeedKit 2.6.0 excludes the synthetic `IS NOT NULL` checks recorded by SeedKit 2.5.0. It can replay those older locks without rewriting them. SeedKit 2.5.0 can report false drift on a fresh lock from 2.6.0. Upgrade teammates and CI together before replacing a shared PostgreSQL lock.

## Output

| Option | Meaning |
| --- | --- |
| `-o`, `--output PATH` | A `.sql`, `.json`, or `.csv` file, a directory for one CSV per table, or `direct` to insert into the database. Default: SQL to stdout. |
| `--format FORMAT` | `sql`, `json`, or `csv`, when the extension doesn't say. |
| `--copy` | Write PostgreSQL `COPY` blocks or use `COPY FROM STDIN` for compatible `--output direct` loads. |
| `--include-keys` | Write the keys the database assigns (serial, identity, auto-increment) into JSON and CSV exports, numbered as an empty database assigns them. See [Keys the database assigns](/guides/output-formats.md#keys-the-database-assigns). |

See [Output formats](/guides/output-formats.md) for examples of each.

## Files

- Reads `seedkit.toml` and `.env` from the current directory, if present.
- Writes `seedkit.lock` to the current directory after fresh generation or forced replay. Ordinary replay leaves the lock unchanged.
