---
myst:
  html_meta:
    description: "An overview of SeedKit's commands, global options, environment variables, and exit codes."
---

# Commands

```text
seedkit [OPTIONS] <COMMAND>
```

| Command | What it does |
| --- | --- |
| [`init`](/reference/cli/init.md) | Configure a Prisma or Drizzle fixture and seed command |
| [`seed`](/reference/cli/generate.md) | Generate and insert data into the live database |
| [`generate`](/reference/cli/generate.md) | Generate seed data and write it to a file, stdout, or the database |
| [`plan`](/reference/cli/plan.md) | Inspect dependencies, row counts, and constraint risks before generation |
| [`preview`](/reference/cli/preview.md) | Show a few generated rows per table without writing anything |
| [`reset`](/reference/cli/reset.md) | Empty the generated tables and reseed them in one transaction |
| [`introspect`](/reference/cli/introspect.md) | Show the schema and how each column is classified |
| [`check`](/reference/cli/check.md) | Compare the schema with `seedkit.lock` and report drift |
| [`graph`](/reference/cli/graph.md) | Draw the foreign key dependency graph as Mermaid or DOT |
| [`sample`](/reference/cli/sample.md) | Measure production distributions for `--subset` |

Run `seedkit <command> --help` for the same information in the terminal.

## Global options

| Option | Meaning |
| --- | --- |
| `-v`, `--verbose` | Log debug details to stderr |
| `-h`, `--help` | Print help |
| `-V`, `--version` | Print the version |

## Connecting

Commands that read a database take `--db`. Without it, SeedKit uses the first URL it finds in the `DATABASE_URL` environment variable, a `.env` file in the current directory, or `url` under `[database]` in `seedkit.toml`.

| Database | URL |
| --- | --- |
| PostgreSQL | `postgres://user:password@host:5432/dbname` |
| MySQL | `mysql://user:password@host:3306/dbname` |
| SQLite | `sqlite://path/to/app.db` |

`generate`, `plan`, `preview`, `introspect`, `check`, and `graph` can read a [schema file](/guides/generate-data-from-sql-schema.md) instead, with `--schema-file PATH --dialect postgres|mysql|sqlite`. They can also read [Prisma models](/guides/seed-prisma.md) with `--from prisma` or [Drizzle tables and relations](/guides/seed-drizzle.md) with `--from drizzle`. After `npx seedkit init`, the saved source selects the project automatically. An explicit `--db` overrides the project datasource for writes and reset inspection.

On PostgreSQL, `--schema` selects the schema to read. The default is `public`.

## Environment variables

| Variable | Used for |
| --- | --- |
| `DATABASE_URL` | Database connection, when `--db` isn't given |
| `ANTHROPIC_API_KEY` | `--ai` with Claude |
| `OPENAI_API_KEY` | `--ai` with GPT |
| `GEMINI_API_KEY`, `GOOGLE_API_KEY` | `--ai` with Gemini |
| `RUST_LOG` | Log filter, such as `debug` or `seedkit_core=trace`. Takes precedence over `--verbose`. |

SeedKit loads `.env` from the current directory before reading these.

## Output streams

Generated SQL, JSON, CSV, graphs, and plan reports go to stdout. Progress, warnings, and errors go to stderr, so redirecting stdout to a file never mixes in log lines:

```sh
seedkit generate --rows 100 > seed.sql
```

## Exit codes

| Code | Meaning |
| --- | --- |
| `0` | Success, or no drift for `check` |
| `1` | An error, drift found by `check`, or blockers reported by `plan` or `reset --dry-run` |

```{toctree}
:hidden:

init
generate
plan
preview
reset
introspect
check
graph
sample
```
