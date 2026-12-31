---
myst:
  html_meta:
    description: "The five stages SeedKit runs to turn a schema into rows the database accepts."
---

# How it works

Every `generate`, `preview`, and `reset` runs the same five stages in order. Knowing them makes it easier to see why a value came out the way it did, and which setting changes it.

## 1. Read the schema

SeedKit connects to the database and reads its catalog: tables, columns and their types, primary keys, foreign keys, unique constraints and indexes, check constraints, enum types, defaults, and generated columns. With [`--schema-file`](/guides/generate-data-from-sql-schema.md), it parses `CREATE TABLE` statements instead and builds the same picture.

## 2. Order the tables

Foreign keys form a dependency graph: `order_items` depends on `orders`, which depends on `users`. SeedKit sorts the graph so that every parent table is filled before the tables that reference it.

Real schemas often have cycles. An employee has a department, and a department has a head who is an employee. SeedKit finds cycles with Tarjan's algorithm and breaks each one at a single foreign key, choosing in this order:

1. a nullable column you listed under [`break_cycle_at`](/reference/configuration.md#graph)
2. another nullable foreign key

The broken column is inserted as `NULL`, and once both rows exist, an `UPDATE` sets it:

```sql
-- Table: employees
INSERT INTO "public"."employees" ("name", "email", "department_id", "manager_id") VALUES ...

-- Table: departments
INSERT INTO "public"."departments" ("name", "head_id", "budget") VALUES ...

-- Deferred foreign key updates (cycle resolution)
UPDATE "public"."employees" SET "department_id" = 2, "manager_id" = 2 WHERE "id" = 1;
```

SeedKit needs a nullable edge to break the cycle. A deferrable foreign key still enforces `NOT NULL` at insertion time. When no nullable edge exists, generation stops before writing any rows.

For a unique self-reference, SeedKit pairs each row with the next one and wraps around at the end. A single row keeps `NULL`. This avoids direct self-links but can still form a cycle. If a deferred assignment violates uniqueness, SeedKit tries other parents and leaves the key `NULL` when it runs out of retries.

## 3. Classify the columns

SeedKit picks a [semantic type](/reference/semantic-types.md) from each column's name and database type. A native `TIME` column gets clock times. When the storage type is less specific, SeedKit uses names and table context. With the `semantics-v5` generator, `due_date TEXT` gets dates, `projects.name` gets project names, and `users.name` gets people's names. SeedKit 2.2.0 needs [column settings](/guides/column-generators.md) for the first two.

You can change the result in three ways:

- Set `semantic`, `values`, `pattern`, or `range` for a column in [`seedkit.toml`](/guides/column-generators.md). [Deferred foreign keys](/reference/configuration.md#graph) must start as `NULL`.
- Pass [`--ai`](/guides/ai-classification.md) to have an LLM classify the columns the naming rules couldn't place.
- Pass [`--subset`](/guides/production-like-test-data.md) with a profile sampled from production, so numbers and categories follow real distributions.

Run [`seedkit introspect`](/reference/cli/introspect.md) to see the result for every column.

## 4. Generate rows

SeedKit fills the tables in order, one row at a time. For each column it:

- picks a parent key for foreign keys, from rows generated earlier in the run
- skips values already used in a unique column or unique index
- keeps to `CHECK` lists and ranges, enum labels, and the column's maximum length
- makes the column `NULL` 5% of the time when it's nullable (80% for soft-delete columns like `deleted_at`), unless you set [`null_rate`](/guides/column-generators.md#null-rate)
- leaves out auto-increment keys and generated columns, so the database fills them

A unique foreign key takes parent IDs in order. For a partial unique index, SeedKit can reuse parent IDs once it has paired every parent, provided the index allows it. If SeedKit cannot evaluate the index's `WHERE` clause, it enforces uniqueness on every row.

If you exclude a local parent table, supply known IDs with `values` or load keys from [existing rows](/guides/existing-rows.md). Otherwise SeedKit leaves a nullable reference empty and stops on a required reference.

SeedKit retries rows that fail supported numeric and temporal comparisons between two columns, written with `<`, `>`, `<=` or `>=`, and minimum lengths such as `CHECK (char_length(code) >= 3)` or `CHECK (name <> '')`. That includes a comparison guarded by `IS NULL` on one of its columns, such as `CHECK (left_on IS NULL OR hired_on < left_on)`, which allows an empty end date and otherwise keeps the dates in order. The database checks text ordering using its own collation, including a comparison through a cast that can change the order, such as `CAST(a AS TEXT) < CAST(b AS TEXT)` or a timestamp cast to a date, and any other `OR` condition. [`seedkit plan`](/reference/cli/plan.md) lists tables with checks that only the database validates.

Some columns are generated as a group so they agree with each other:

| Group | What stays consistent |
| --- | --- |
| Person | First name, last name, full name, email, and username come from one identity. |
| Address | Street, city, state, ZIP code, and country describe one place. |
| Coordinates | Latitude and longitude are generated together as one plausible point. |
| Timestamps | `created_at` ≤ `updated_at` ≤ `deleted_at`. |
| Date ranges | `start_date` < `end_date`. |

Randomness comes from the seed. Each table, row, and column gets its own random stream derived from it, so adding an unrelated column to a table doesn't change the values in the columns that were already there.

## 5. Write the output

The rows go to a [SQL file, COPY file, JSON, CSV](/guides/output-formats.md), or straight into the database. SQL and COPY exports are wrapped in one transaction, and direct inserts run in one transaction, so a failure leaves the database as it was.

Serial and identity keys are left for the database to assign, and child rows refer to them by the number an empty table would give each row. A JSON or CSV export can [include those keys](/guides/output-formats.md#keys-the-database-assigns) so it reads correctly without a database.

Finally SeedKit writes [`seedkit.lock`](/guides/reproducible-seed-data.md), which records everything needed to produce the same rows again.

To see how this differs from a hand-written seed script, read [SeedKit vs Faker](/compare/seedkit-vs-faker.md).
