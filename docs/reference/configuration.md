---
myst:
  html_meta:
    description: "Every key SeedKit reads from seedkit.toml."
---

# seedkit.toml

SeedKit reads `seedkit.toml` from the current directory. All top-level sections are optional. Command-line flags take precedence over the file. See [Configuration file](/guides/configuration.md) for an example and [Editor support](/guides/configuration.md#editor-support) for autocomplete and inline validation.

## `[database]`

| Key | Type | Meaning |
| --- | --- | --- |
| `url` | string | Connection URL, used when `--db`, `DATABASE_URL`, and `.env` don't provide one. |
| `schema` | string | PostgreSQL schema to read. Default: `public`. |

## `[source]` and `[fixtures.<name>]`

Set `from = "prisma"` or `from = "drizzle"` to read a project's models. The optional `schema` is the path to a Prisma 5–7 schema file or directory, a [Prisma 8 preview](/guides/seed-prisma.md#prisma-8-contracts) config or a Drizzle Kit config such as `drizzle.config.ts`. Paths are relative to the project. Fixtures use model names or TypeScript table exports for the root, relation names for child paths and field names for first-row pins. See [Drizzle fixtures](/guides/seed-drizzle.md) for a TypeScript example.

```toml
[source]
from = "prisma"
schema = "prisma/schema.prisma"

[generate]
fixture = "blog"

[fixtures.blog]
root = "User"
rows = 3
with = { posts = 4, "posts.comments" = 2 }
pin = { email = "owner@example.com", role = "OWNER" }
```

Choose a fixture with `--fixture blog` or use the default. An explicit `--rows` overrides the fixture count. An explicit `--root`, `--scenario`, `--include`, `--exclude`, `--table-rows` or `--subset` replaces the default fixture. With either source, SeedKit warns if you also supply `--db` for schema input. Replay reads the saved counts and fields from the lock. See [Prisma fixtures](/guides/seed-prisma.md).

## `[generate]`

| Key | Type | Meaning |
| --- | --- | --- |
| `rows` | integer | Rows per table. Default: 100. |
| `as_of` | string | Reference date in UTC (`"2025-01-01"`) or RFC 3339 timestamp with a time zone. `--as-of` overrides it. Replay uses the lock. |
| `seed` | integer | Random seed. Default: random, recorded in the lock. |
| `locale` | string | `en`, `ar_SA`, `cy_GB`, `de_DE`, `fr_FR`, `it_IT`, `ja_JP`, `pt_BR`, `pt_PT`, `zh_CN`, or `zh_TW`. See [Locales](/guides/localized-fake-data.md). |
| `ai` | boolean | Classify unrecognized columns with an LLM, as `--ai` does. |
| `fixture` | string | Default named fixture for fresh runs. |
| `include` | array of strings | Only generate these tables. |
| `exclude` | array of strings | Skip these tables. |

## `[tables.<name>]`

| Key | Type | Meaning |
| --- | --- | --- |
| `rows` | integer | Rows for this table. Overrides `[generate] rows` and `--rows`. |

```toml
[tables.orders]
rows = 5000
```

## `[columns."<table>.<column>"]`

Set at most one of `values`, `pattern`, and `range`. `semantic` and `null_rate` combine with any of them. See [Column generators](/guides/column-generators.md).

| Key | Type | Meaning |
| --- | --- | --- |
| `values` | nonempty array | Pick from these values. Strings, integers, floats, and booleans keep their type. |
| `weights` | array of numbers | Relative weight of each value. Same length as `values`. |
| `pattern` | string | Template: `#` digit, `?` uppercase letter, `{row}` or `{row:N}` row number, `\` escape. |
| `range` | `[min, max]` | Number between `min` and `max`, inclusive. Whole numbers for integer columns. |
| `semantic` | string | A [semantic type](/reference/semantic-types.md) name, such as `"CompanyName"`. |
| `null_rate` | number, 0 to 1 | Chance of `NULL` in a nullable column. Default: 0.05, or 0.8 for soft-delete columns. |

```toml
[columns."orders.number"]
pattern = "INV-{row:06}"

[columns."order_items.quantity"]
range = [1, 5]
null_rate = 0
```

## `[graph]`

| Key | Type | Meaning |
| --- | --- | --- |
| `break_cycle_at` | array of `"table.column"` | Nullable foreign keys to break first when resolving circular references. SeedKit inserts `NULL` and assigns a parent in a later `UPDATE`. |

```toml
[graph]
break_cycle_at = ["users.invited_by_id", "comments.parent_id"]
```

Every column in a deferred foreign key must allow `NULL`. A hint that points to a required key stops generation and names the column. You can set `null_rate` on a deferred column. Remove any `values`, `pattern`, or `range` override on that column, or choose another key to break the cycle.

## `[scenarios.<name>]`

Named fixtures selected with `--scenario <name>`. See [Scenarios](/guides/relational-test-fixtures.md).

| Key | Type | Meaning |
| --- | --- | --- |
| `rows` | table of `table = count` | Total rows for these tables. |
| `per_parent` | table of `"table.fk_column" = count` | Child rows per parent row. |
| `scope."<table>.<column>"` | table with `via`, `parent_scope`, `target_scope` | Keep a reference inside the same parent. |
| `records.<table>` | array of tables | Field values pinned on the table's first rows. |

```toml
[scenarios.workspace.rows]
workspaces = 2

[scenarios.workspace.per_parent]
"members.workspace_id" = 3
"tasks.project_id" = 5

[[scenarios.workspace.records.workspaces]]
name = "Acme"
```

## `[[existing_parents]]`

Foreign keys whose values come from rows already in the database. See [Seeding existing rows](/guides/existing-rows.md).

| Key | Type | Meaning |
| --- | --- | --- |
| `table` | string | The child table. |
| `columns` | array of strings | The child's foreign key columns, in constraint order. |

```toml
[[existing_parents]]
table = "users"
columns = ["role_id"]
```

## Removed keys

| Key | Status |
| --- | --- |
| `custom` | Rejected since 2.1. Use `values`, `pattern`, `range`, or `semantic`. |
