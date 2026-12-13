---
og:description: &summary "Compare Mockaroo and SeedKit for CSV exports, mock APIs and relational test data. See how to generate orders that reference existing customer IDs."
myst:
  html_meta:
    description: *summary
---

# SeedKit vs Mockaroo

Use [Mockaroo](https://www.mockaroo.com/) to design a file in a browser or give a frontend a mock API. Choose SeedKit when PostgreSQL, MySQL or SQLite already defines the fields and relationships you need.

| Task | Mockaroo | SeedKit |
| --- | --- | --- |
| Export | Download Excel or CSV | Write a CSV per table |
| Reuse IDs | Upload a dataset | Read keys from the database |
| Item prices | Vary prices by category | Set one range for the column |
| Mock API | Define responses and errors | Export JSON for a separate server |

## Generate orders for existing customers

Suppose your test database has customers `7` and `42`. A random number between 7 and 42 will usually point to nobody. Both tools can use the actual keys. The difference is how you supply them.

### In Mockaroo

Save this as `customers.csv`. This example uses a [two-column dataset](https://www.mockaroo.com/help/list) so Mockaroo reads the header and lets you pick the ID column by name.

```text
id,code
7,ACME
42,DEMO
```

1. Upload `customers.csv` under [Datasets](https://www.mockaroo.com/datasets).
2. In the order schema, set `customer_id` to **Dataset Column** and select the `id` column from that dataset.
3. Set `status` to **Custom List** with `paid` and `pending`, then download five rows as CSV.

This [dataset workflow](https://www.mockaroo.com/help) works even if you only have a file of IDs. If the list changes, you can refresh it through the [dataset API](https://www.mockaroo.com/docs).

### In SeedKit

Try the same task locally with [SeedKit](/start/installation.md) and the SQLite CLI. Start in an empty directory and save these two files.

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

The [existing parent](/guides/existing-rows.md) entry names the foreign key on the child table. SeedKit follows it to find the customer IDs. It also reads the allowed statuses from the check constraint.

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

Here is `exports/orders.csv` from SeedKit 2.2.0. The database still has two customers and zero orders.

```text
customer_id,status
42,pending
7,paid
42,paid
7,pending
42,pending
```

The directory output gives each table its own header. To insert the orders instead, use [direct output](/guides/output-formats.md#direct-insert). Existing parents require a live connection. If you only have the two IDs, you can also set `values = [7, 42]` on `orders.customer_id` in place of `[[existing_parents]]`.

## Which rules can you carry over?

Mockaroo's [scenarios](https://www.mockaroo.com/help/scenarios) let one field influence the distribution of another. For example, a laptop can have a different price range from a cable. A single SeedKit `range` would lose that distinction.

SeedKit [scenarios](/guides/scenarios.md) control relationships, such as three orders per customer. Keep Mockaroo for conditional formulas or [mock HTTP endpoints](https://www.mockaroo.com/docs). If your recurring task is to regenerate related tables after a migration, start with a [generation plan](/reference/cli/plan.md).
