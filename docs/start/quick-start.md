---
seo_title: "Quick start: seed your first database — SeedKit"
myst:
  html_meta:
    description: "Inspect a schema, preview generated rows, and seed a database in a few commands."
---

# Quick start

This walkthrough seeds a small store database with four tables: `users`, `products`, `orders`, and `order_items`. Swap in your own database URL and the steps are the same.

```{code-block} sql
:caption: schema.sql

CREATE TYPE order_status AS ENUM ('pending', 'paid', 'shipped', 'cancelled');

CREATE TABLE users (
  id          SERIAL PRIMARY KEY,
  email       VARCHAR(255) NOT NULL UNIQUE,
  first_name  VARCHAR(100) NOT NULL,
  last_name   VARCHAR(100) NOT NULL,
  city        VARCHAR(100),
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE products (
  id     SERIAL PRIMARY KEY,
  sku    VARCHAR(20) NOT NULL UNIQUE,
  name   VARCHAR(200) NOT NULL,
  price  NUMERIC(10,2) NOT NULL CHECK (price > 0)
);

CREATE TABLE orders (
  id          SERIAL PRIMARY KEY,
  user_id     INTEGER NOT NULL REFERENCES users(id),
  status      order_status NOT NULL DEFAULT 'pending',
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE order_items (
  id          SERIAL PRIMARY KEY,
  order_id    INTEGER NOT NULL REFERENCES orders(id),
  product_id  INTEGER NOT NULL REFERENCES products(id),
  quantity    INTEGER NOT NULL CHECK (quantity > 0)
);
```

## Tell SeedKit where the database is

Pass `--db` to each command, or set it once. SeedKit looks in this order and uses the first URL it finds:

1. the `--db` flag
2. the `DATABASE_URL` environment variable
3. a `.env` file in the current directory
4. `url` under `[database]` in [`seedkit.toml`](/guides/configuration.md)

```sh
export DATABASE_URL=postgres://localhost/store
```

## See how SeedKit reads the schema

`introspect` lists every table with its keys and the kind of data SeedKit will generate for each column.

```sh
seedkit introspect
```

```text
━━━ users ━━━
+------------+-------------+----------+----+----+---------------+
| Column     | Type        | Nullable | PK | FK | Semantic      |
+===============================================================+
| id         | integer     | NO       | PK |    | AutoIncrement |
| email      | varchar     | NO       |    |    | Email         |
| first_name | varchar     | NO       |    |    | FirstName     |
| last_name  | varchar     | NO       |    |    | LastName      |
| city       | varchar     | YES      |    |    | City          |
| created_at | timestamptz | NO       |    |    | CreatedAt     |
+------------+-------------+----------+----+----+---------------+
```

If a column gets the wrong type, fix it in `seedkit.toml` with a [column generator](/guides/column-generators.md).

## Check the plan

Use [`plan`](/reference/cli/plan.md) to see the insertion order, row counts, dependencies, and potential constraint failures. With four selected tables, this plans 400 rows without generating them.

```sh
seedkit plan --rows 100 --seed 42 --as-of 2025-01-01
```

## Preview a few rows

[`preview`](/reference/cli/preview.md) shows the planned counts and prints up to five rows per table by default. It writes nothing.

```sh
seedkit preview --seed 42 --as-of 2025-01-01
```

```text
━━━ orders (100 rows) ━━━
+---------+-----------+---------------------+
| user_id | status    | created_at          |
+===========================================+
| 16      | shipped   | 2024-11-12 10:15:00 |
|---------+-----------+---------------------|
| 2       | paid      | 2024-12-10 19:28:00 |
|---------+-----------+---------------------|
| 74      | paid      | 2024-01-15 23:24:00 |
|---------+-----------+---------------------|
| 14      | shipped   | 2024-11-09 00:13:00 |
|---------+-----------+---------------------|
| 51      | cancelled | 2024-01-18 20:50:00 |
+---------+-----------+---------------------+
```

Without `--rows`, SeedKit plans 100 rows per table. Every `user_id` points at one of the 100 generated users, and every `status` is one of the enum's labels. Generated keys such as `id` are left to the database, so they don't appear.

## Generate the data

Write a SQL file and load it:

```sh
seedkit generate --rows 1000 --output seed.sql
psql store < seed.sql
```

Or insert straight into the database in one transaction:

```sh
seedkit generate --rows 1000 --output direct
```

Need more of some tables? Set counts per table:

```sh
seedkit generate --rows 200 --table-rows orders=1000,order_items=4000 --output direct
```

## Commit the lock file

Each successful `generate` run writes `seedkit.lock` with the seed, the settings, and a snapshot of the schema. Commit it, and anyone on the team gets the same rows:

```sh
seedkit generate --from-lock --output seed.sql
```


## Next steps

- Shape values per column with [column generators](/guides/column-generators.md).
- Inspect the deletion counts with [`seedkit reset --dry-run`](/guides/reset-and-reseed-database.md) before starting over.
- Learn what the lock file guarantees in [Lock files](/guides/reproducible-seed-data.md).
