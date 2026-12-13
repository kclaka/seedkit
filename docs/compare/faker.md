---
og:description: &summary "Compare a Python Faker script with SeedKit on the same SQLite database. Generate unique customers, link orders and check the results with one query."
myst:
  html_meta:
    description: *summary
---

# SeedKit vs Faker scripts

Use Faker to build inputs for your application's signup flow. Use SeedKit to populate related tables in PostgreSQL, MySQL or SQLite after a migration. You can use both in the same test suite.

| Task | Faker script | SeedKit |
| --- | --- | --- |
| Email | Call a provider | Infer the type from the column name |
| Orders | Pass the customer ID to each insert | Follow the foreign key |
| Signup | Call your app's code | Direct inserts skip app logic |
| Replay | Pin the version, seed and call order | Commit and replay the lock file |

## The same fixture two ways

Give each of ten customers three orders. Every email must be unique, and every order must have an allowed status. Save this as `shop.sql` in an empty directory. You can try either approach independently.

```{code-block} sql
:caption: shop.sql

CREATE TABLE customers (
  id INTEGER PRIMARY KEY,
  email TEXT NOT NULL UNIQUE
);

CREATE TABLE orders (
  id INTEGER PRIMARY KEY,
  customer_id INTEGER NOT NULL REFERENCES customers(id),
  status TEXT NOT NULL CHECK (status IN ('paid', 'pending'))
);
```

### With Python Faker

Install [Faker](https://faker.readthedocs.io/en/master/) with `python -m pip install Faker`. This script uses Python's built-in SQLite driver to get the ID assigned to each customer.

```{code-block} python
:caption: seed.py

import sqlite3
from pathlib import Path
from faker import Faker

fake = Faker()
fake.seed_instance(42)

with sqlite3.connect("faker.db") as db:
    db.execute("PRAGMA foreign_keys = ON")
    db.executescript(Path("shop.sql").read_text())
    for _ in range(10):
        customer = db.execute(
            "INSERT INTO customers (email) VALUES (?)",
            (fake.unique.email(),),
        )
        for _ in range(3):
            status = fake.random_element(("paid", "pending"))
            db.execute(
                "INSERT INTO orders (customer_id, status) VALUES (?, ?)",
                (customer.lastrowid, status),
            )
```

Run `python seed.py`. The generator remembers which emails it has returned. It can't see existing rows in your database. In JavaScript, [Faker's uniqueness guide](https://fakerjs.dev/guide/unique) covers generating a batch of distinct values and handling collisions.

### With SeedKit

[Install SeedKit](/start/installation.md) and use the SQLite CLI to create the same tables in a fresh database. A [scenario](/guides/scenarios.md) specifies the counts. SeedKit reads the email constraint, foreign key and status choices from the database.

```{code-block} toml
:caption: seedkit.toml

[scenarios.shop.rows]
customers = 10

[scenarios.shop.per_parent]
"orders.customer_id" = 3
```

```sh
sqlite3 seedkit.db < shop.sql
seedkit generate --db sqlite://seedkit.db --scenario shop \
  --seed 42 --output direct
```

## Check the result

Open either database with `sqlite3 faker.db` or `sqlite3 seedkit.db` and run this query. The left join includes customers with zero orders, so a missing relationship can't hide behind a correct total.

```sql
SELECT COUNT(*) AS customers, SUM(n) AS orders,
       MIN(n) AS fewest, MAX(n) AS most
FROM (
  SELECT c.id, COUNT(o.id) AS n
  FROM customers c LEFT JOIN orders o ON o.customer_id = c.id
  GROUP BY c.id
);
```

Both return `10|30|3|3`. The individual emails and statuses will differ.

## What changes after a migration?

If you replace `pending` with `awaiting_payment`, the Python script still chooses from its old list. Update that list or source it from your application's enum.

SeedKit reads the new [status constraint](/reference/databases.md#constraints) on a fresh run. If you kept the [lock file](/guides/lock-files.md) from this example, run `seedkit check --db sqlite://seedkit.db` after the migration. It reports the old and new checks before you regenerate any data.

For a checkout test, you could seed the catalog once with SeedKit, then use Faker to build the one request that should trigger a declined payment. The application still processes the transaction.
