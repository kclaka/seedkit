---
myst:
  html_meta:
    description: "Keep connection details, row counts, and per-column rules in seedkit.toml."
---

# Configuration file

Flags are fine for one-off runs. For a project, put the settings in a `seedkit.toml` next to your code so everyone on the team generates data the same way. SeedKit reads it from the current directory. Include only the sections you need.

```{code-block} toml
:caption: seedkit.toml

[database]
url = "postgres://localhost/myapp"

[generate]
rows = 500
seed = 42
locale = "en"

[tables.users]
rows = 1000

[tables.orders]
rows = 5000

[columns."products.color"]
values = ["red", "blue", "green", "black", "white"]
weights = [0.25, 0.20, 0.20, 0.20, 0.15]

[columns."orders.number"]
pattern = "INV-{row:06}"

[graph]
break_cycle_at = ["users.invited_by_id"]
```

The [seedkit.toml reference](/reference/configuration.md) lists every key.

## Editor support

For autocomplete and inline errors in [Taplo](https://taplo.tamasfe.dev/configuration/directives.html) or VS Code with Even Better TOML, put this comment at the top of `seedkit.toml`.

```toml
#:schema https://seedkit.org/seedkit.schema.json
```

In other editors that support JSON Schema for TOML, associate [the SeedKit schema](https://seedkit.org/seedkit.schema.json) with `seedkit.toml`.

Your editor can suggest semantic types and flag mistakes like setting both `values` and `range` on one column. SeedKit still checks rules that depend on other values or on your database, such as matching each weight to a value and checking that a column exists.

Editors can lose some TOML type information when validating against JSON Schema. Write row counts as integers like `rows = 2`. SeedKit rejects `rows = 2.0`. Quote dates in value lists and scenario records, for example `values = ["2024-01-01"]`, so TOML reads them as strings.

## Connecting to the database

SeedKit uses the first database URL it finds, in this order:

1. the `--db` flag
2. the `DATABASE_URL` environment variable
3. a `.env` file in the current directory with `DATABASE_URL=...`
4. `url` under `[database]` in `seedkit.toml`

Most projects already have `DATABASE_URL` in `.env`, so SeedKit usually works with no connection settings at all.

:::{caution}
Don't commit a `seedkit.toml` that contains a production password. Keep credentials in `.env` or the environment, and leave `url` out of the file.
:::

### PostgreSQL schemas

SeedKit reads the `public` schema by default. To use another one, pass `--schema tenant_a`, or set it in the file:

```toml
[database]
schema = "tenant_a"
```

The flag takes precedence over the file. MySQL uses the database named in the URL, and SQLite has a single schema.

## Precedence

When a setting is given in more than one place, the most specific one wins:

| Setting | Wins | Then | Then |
| --- | --- | --- | --- |
| Rows for a table | `--table-rows` | `[tables.<name>] rows` | `--rows`, then `[generate] rows`, then 100 |
| Seed | `--seed` | `[generate] seed` | a random seed, recorded in the lock |
| Locale | `--locale` | `[generate] locale` | English |
| Tables | `--include` / `--exclude` | `[generate] include` / `exclude` | all tables |

A [scenario](/guides/relational-test-fixtures.md) selected with `--scenario` sets row counts for the tables it sizes, and those take precedence over everything above.

## Checking the file

SeedKit rejects unknown settings before generating any rows. For example, `row = 3` under `[generate]` is an error. Use `rows = 3` instead.

For invalid column settings, the error names the column and explains what to change.

```text
Error: Configuration error: Column 'products.color': weights has 4 entries but values has 5 entries. They must be the same length.
```

A column or table that doesn't exist in the schema is a warning rather than an error, so one config file can serve several branches of a schema.

```text
Warning: seedkit.toml: [columns."users.nickname"] references column 'nickname' which does not exist in table 'users'
```
