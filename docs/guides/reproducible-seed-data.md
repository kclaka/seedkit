---
seo_title: "Reproducible seed data with a lock file — SeedKit"
myst:
  html_meta:
    description: "Reproduce the exact same dataset on any machine with seedkit.lock."
---

# Lock files

Every `seedkit generate` writes a `seedkit.lock` file. Like `package-lock.json`, it pins everything that affects the output, so the same command gives the same rows on a teammate's laptop, in CI, and next month.

```sh
seedkit generate --rows 100 --output seed.sql     # writes seedkit.lock
git add seedkit.lock

# Later, anywhere:
seedkit generate --from-lock --output seed.sql    # identical seed.sql
```

## Repeat a fresh run

A fixed seed repeats the random choices. To repeat the dates and timestamps too, set a reference time.

```sh
seedkit generate --seed 42 --as-of 2025-01-01 --output seed.sql
```

SeedKit treats a date as midnight UTC. You can also supply a timestamp with an explicit offset. For example, `2024-12-31T19:00:00-05:00` gives the same reference time as `2025-01-01`. Generated dates can fall before or after that time. Database defaults and triggers still use the database clock.

The lock records the UTC reference time in `base_time`. Replay restores it automatically, so omit `--as-of` with `--from-lock`. To make fresh runs repeatable across the team, commit both settings in `seedkit.toml`.

```toml
[generate]
seed = 42
as_of = "2025-01-01"
```

If the only difference would be the lock's creation timestamp, SeedKit leaves the existing file untouched. Changing the fixture, seed or reference date still updates the lock.

## What it records

- the random seed and the generator version
- the default row count, table overrides, included and excluded tables, the locale, and cycle break points
- the column generators from `seedkit.toml`
- the selected [scenario](/guides/relational-test-fixtures.md), in full
- the classifications returned by [`--ai`](/guides/ai-classification.md), so replay doesn't call the API
- the path and SHA-256 digest of a [`--subset`](/guides/production-like-test-data.md) profile
- a fingerprint of [existing parent keys](/guides/existing-rows.md)
- a reference time, so timestamps like `created_at` come out the same
- a schema snapshot, its structural hash and fingerprints of column defaults and generated expressions

```{code-block} json
:caption: seedkit.lock

{
  "lock_version": 1,
  "schema_hash": "969d15a52c514272f82d81e680ad5e5a22c78e606c987336d47bd0c23b9f63b3",
  "seed": 42,
  "generator_version": "fields-v2",
  "seedkit_version": "2.9.0",
  "config": {
    "default_row_count": 100,
    "table_row_overrides": {},
    "ai_enabled": false,
    "include_tables": [],
    "exclude_tables": [],
    "break_cycle_at": []
  },
  "schema_snapshot": { "...": "..." }
}
```

## Replaying

`--from-lock` uses the lock's settings in place of flags and `seedkit.toml`. It works with `generate`, `seed`, `plan`, `preview`, and `reset`. The alias `--locked` does the same thing. Flags that would change the data, such as `--rows`, `--seed`, `--include`, or `--locale`, can't be combined with it. You still choose where the output goes with `--output`, and how it is written with `--format`, `--copy` and [`--include-keys`](/guides/output-formats.md#keys-the-database-assigns). The lock doesn't record those, because they don't change the generated values.

If the schema has changed since the lock was written, replay stops:

```text
Error: Schema has changed since seedkit.lock was created.
Schema drift detected:
  ~ items.price: default_changed (default expression changed)

After reviewing the changes, run `seedkit generate --from-lock --force` to update the lock.
```

Run [`seedkit check`](/reference/cli/check.md) to see what changed. `--force` replays the lock's seed and settings against the current schema, and the lock is rewritten with the new schema snapshot, so the next replay passes:

```sh
seedkit generate --from-lock --force --output seed.sql
```

For direct seeding, `seedkit seed --locked --force` **inserts rows** and updates the lock on success. Check the target database and review the schema changes before using it.

Locks with `lock_version: 1` compare default and generated expressions separately from the structural schema hash. This keeps existing AI classification cache keys stable. SeedKit stores fingerprints of the expressions so the lock doesn't contain literal defaults.

Locks without `lock_version` can only check the properties they originally recorded. A successful replay upgrades the lock. Older versions of SeedKit ignore the fingerprints and drop them if they rewrite the lock.

## Stable values as the schema grows

Each table, row, and column draws from its own random stream. Adding an unrelated column doesn't change the values already generated for the other columns, so fixtures that tests depend on stay put. Columns generated as a group, such as a person's name and email, share a stream.

Locks written before SeedKit introduced per-column streams replay with the original sequential generator, so their output doesn't change either.

## Generation rules

`lock_version` describes the file format. `generator_version` selects the rules for planning and generating rows. Replaying a lock keeps its generator even when SeedKit updates the file format.

SeedKit 2.3.0 introduces the `semantics-v5` generator. It respects native SQL types when inferring values and gives unrecognized unique text columns distinct keys. It also recognizes more text dates and contact fields, separates billing and shipping addresses, orders start and end times, and generates project names and task titles. In PostgreSQL, it leaves nullable sequence columns out of inserts so `nextval()` can run. Older locks retain their original classifications and can still write an explicit `NULL` into those columns. Generate a fresh lock to pick up the fixes.

The `constraints-v4` generator applies null rates to deferred foreign keys, retries supported checks, and uses whole numbers for integer columns. Earlier generators keep their original random draws, numeric providers, rounding, and deferred update order. To adopt the new rules, generate a fresh lock without `--from-lock`.

SeedKit keeps the earlier generator when the new rules leave the classifications and generation strategies unchanged. For example, an ordinary `created_at TIMESTAMP` still works with `fields-v2`. SeedKit 2.2.0 cannot read `semantics-v5` locks. Upgrade everyone who replays a lock before committing one with a new generator version.

SeedKit rejects an unsafe cycle configuration before export even on replay. If the error names a deferred key with a `values`, `pattern`, or `range` override, remove the override or choose another [cycle break point](/reference/configuration.md#graph) and generate a fresh lock.

## Replaying sampled row counts

The lock records the inputs to [sampled ratios](/guides/production-like-test-data.md#row-counts), so the generator version determines how SeedKit calculates each table's size.

Locks from SeedKit 2.1.2 and earlier (`fields-v2`, `sequential-v1`, or no generator version) keep the original calculation. Each ratio uses the parent's configured count or the default. With a default of 10, two teams per organization and three members per team, replay still creates 20 teams and 30 members.

Generators from `ratios-v3` onward scale each table using its parent’s final row count. The same example creates 20 teams and 60 members. To adopt these rules, generate a new lock with `--subset` and omit `--from-lock`.

## Numeric domains and field streams

New plans that need bounded numeric generation, configured ranges, unique numeric, enum or sampled fields, or a column comparison guarded by `IS NULL` or written through a cast that can change the order can write `domains-v6` locks. Use the same SeedKit version across your team. Earlier releases cannot read this generator name. Older locks leave guarded comparisons to the database and compare the stored values of a cast comparison, so they replay the same rows and keep their schema hash. In a PostgreSQL schema file, `domains-v6` also reads an unquoted name in a `CHECK` as PostgreSQL does, so `B` means the column `b` even when the table has a quoted `"B"`. Older locks keep their original reading.

SeedKit 2.8.0 introduces the `checks-v7` generator. New plans write `checks-v7` locks when they need one of its rules: a column comparison that allows equal values, such as `CHECK (discount <= price)`; a minimum length written as `length(name) >= 3`, `3 <= length(name)` or `name <> ''`; or a PostgreSQL `bit`, `bit varying` or `time with time zone` column or a MySQL `YEAR` column. SeedKit 2.7.0 and earlier cannot read this generator name. Locks from those releases leave these checks to the database and keep the values they generated before, so they replay the same rows and keep their schema hash.

SeedKit 2.9.0 introduces the `names-v8` generator. It gives product tables product names such as "Compact Steel Lamp" for `products.name`, `items.title` and `product_name`, and draws a `city` column that has no state or postal code beside it from the same city list as a full address. It also gives a PostgreSQL `BIT(n)` or `BIT VARYING(n)` column read from a schema file, and an array of either from any source, bit strings of the declared length. It leaves a column whose [type has no generator](/reference/databases.md#types-without-a-generator), such as a PostGIS `geometry` or a MySQL `POINT`, to the database. New plans write `names-v8` locks only when a selected table has one of those columns. SeedKit 2.8.0 and earlier cannot read this generator name. Their locks keep the title, composed city name, boolean or placeholder word they generated before, so they replay the same rows and keep their schema hash.

The `identifiers-v9` generator, added after SeedKit 2.9.0, recognizes four more kinds of text column: `gender`, `ssn`, `iban` and card numbers such as `credit_card`. It also reads `percent`, `weight` and `salary` in longer numeric column names such as `percent_off`, `weight_kg` and `base_salary`, and keeps a value such as a price or a salary inside the precision its column declares. New plans write `identifiers-v9` locks only when a selected table has one of these columns. SeedKit 2.9.0 and earlier cannot read this generator name. Their locks keep the placeholder words and unbounded numbers they generated for these columns, so they replay the same rows and keep their schema hash.

For an automatically generated single-column integer key, SeedKit chooses a starting position from the seed and walks the legal range without replacement. A nullable field consumes a position only when it has a value. A configured range must contain a value the column can store. For instance, an integer cannot fit between `1.2` and `1.8`.

MySQL snapshots record integer signedness when available. SeedKit can read older snapshots without this information. Generated `BIGINT UNSIGNED` keys are limited to the nonnegative portion of the signed 64-bit range.

V6 derives a random key per column or related group and separates rows and retries. A unique range or enum starts at a position derived from the seed, table and column. Two columns with a small set of values can still start at the same position by chance. Existing locks keep their original generators. Generate a fresh lock to adopt the new behavior.

## Merge conflicts

Don't resolve a conflict in `seedkit.lock` by hand. Take one side, then replay it against the merged schema to record the new snapshot:

```sh
git checkout --ours seedkit.lock
seedkit generate --from-lock --force --output /dev/null
```
