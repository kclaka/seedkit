---
og:description: &summary "Mockaroo designs test data files in the browser. SeedKit reads your database schema and fills every table locally. Compare limits, relationships and workflows."
myst:
  html_meta:
    description: *summary
---

# SeedKit vs Mockaroo

[Mockaroo](https://www.mockaroo.com/) is a browser app for designing test data files and mock APIs, one schema at a time. SeedKit is a command-line tool that reads the schema your database already has and fills every table at once.

::::{container} compare-grid
:::{admonition} Choose SeedKit if
:class: verdict verdict-seedkit

- the schema already lives in PostgreSQL, MySQL, or SQLite
- tables reference each other through foreign keys
- data should be generated on your machine or in CI, with no row limit
:::

:::{admonition} Keep Mockaroo if
:class: verdict

- there's no database yet and you're designing the data
- values depend on each other through formulas
- you need a mock HTTP API, or Excel and XML files
:::
::::

## At a glance

| | Mockaroo | SeedKit |
| --- | --- | --- |
| Where it runs | mockaroo.com; Enterprise plans can self-host it | Your machine or CI, as one binary |
| Fields | Defined in the schema editor, or derived from example CSV, JSON, or XML | Read from your database or a schema file |
| Relationships | Upload the parent's file as a [dataset](https://www.mockaroo.com/help/list), then pick a Dataset Column | Follows foreign keys |
| Constraints | Choose types and lists that match each column | Reads unique, `CHECK`, enum, and length rules |
| Rows | 1,000 per file free, 100,000 on the $60/year plan ([pricing](https://www.mockaroo.com/pricing)) | No limit |
| Custom logic | Ruby [formulas](https://www.mockaroo.com/help/formulas) | Lists, ranges, and patterns per column; no formulas |
| Mock HTTP API | [Yes](https://www.mockaroo.com/docs) | No |
| Output | CSV, JSON, SQL, Excel, and more | SQL, PostgreSQL `COPY`, JSON, CSV, or direct inserts |

Limits and prices are from Mockaroo's pricing page in December 2026.

## Five related tables

Take the project tracker from the [Faker comparison](/compare/faker.md#the-same-schema-both-ways): users, workspaces, memberships, projects, and tasks, saved as `schema.sql`.

### In Mockaroo

Build one schema per table and download the tables parents first:

1. Create `users` with an ID, email, name, and timestamp field. Download it as CSV.
2. Upload `users.csv` as a dataset. Create `workspaces`, set `owner_id` to **Dataset Column** on the users ID, and download it.
3. Repeat for `memberships`, `projects`, and `tasks`, uploading each parent first. Set `role` and `status` to **Custom List** with the values from the `CHECK` constraints, and make sure no membership repeats a user and workspace pair.
4. Load the five files into the database in the same order.

That's five schemas and three dataset uploads. When a migration changes a column, update the schema that holds it and download again.

### In SeedKit

[Install SeedKit](/start/installation.md). This works from the schema file alone, without a running database.

```sh
seedkit generate --schema-file schema.sql --dialect sqlite --rows 50 \
  --table-rows workspaces=5,tasks=200 --seed 42 --output seed.sql
sqlite3 app.db < schema.sql
sqlite3 app.db < seed.sql
```

`seed.sql` inserts the tables parents first in one transaction, with unique emails, slugs, and membership pairs, and roles and statuses from the `CHECK` lists. For files instead, `--format csv --output exports/` writes one CSV per table. After a migration, run the same command again.

## Reuse IDs that already exist

Suppose the database already has customers `7` and `42`, and you want orders that reference them.

In Mockaroo, upload a CSV of the customer IDs as a dataset and set `customer_id` to **Dataset Column**. If the list changes, refresh the dataset through the [API](https://www.mockaroo.com/docs).

In SeedKit, name the foreign key as an [existing parent](/guides/existing-rows.md), and SeedKit reads the IDs from the database itself. To try it, save these two files in an empty directory:

```{code-block} sql
:caption: shop.sql

CREATE TABLE customers (id INTEGER PRIMARY KEY, code TEXT);
INSERT INTO customers VALUES (7, 'ACME'), (42, 'DEMO');

CREATE TABLE orders (
  id INTEGER PRIMARY KEY,
  customer_id INTEGER NOT NULL REFERENCES customers(id),
  status TEXT NOT NULL CHECK (status IN ('paid', 'pending'))
);
```

```{code-block} toml
:caption: seedkit.toml

[[existing_parents]]
table = "orders"
columns = ["customer_id"]
```

```sh
sqlite3 shop.db < shop.sql
seedkit generate --db sqlite://shop.db --include orders \
  --rows 5 --seed 42 --format csv --output exports/
```

Here is `exports/orders.csv` from SeedKit 2.2.0. Exporting doesn't change the database: it still has two customers and no orders.

```text
customer_id,status
42,pending
7,paid
42,paid
7,pending
42,pending
```

Existing parents need a live connection. With only a file of IDs, set `values = [7, 42]` on `orders.customer_id` instead. See [column generators](/guides/column-generators.md).

## What doesn't carry over

Mockaroo's [scenarios](https://www.mockaroo.com/help/scenarios) and formulas let one field shape another, for example a laptop priced differently from a cable. SeedKit sets one `range` per column, so that distinction is lost. SeedKit [scenarios](/guides/scenarios.md) control relationships instead, such as three orders per customer.

Keep Mockaroo for conditional values and [mock HTTP endpoints](https://www.mockaroo.com/docs). If your recurring job is regenerating related tables after a migration, start with a [generation plan](/reference/cli/plan.md).
