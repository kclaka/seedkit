# Changelog

Notable changes to SeedKit. Earlier releases are described on the [GitHub releases page](https://github.com/kclaka/seedkit/releases).

## Unreleased

### Realistic values

- **Gender, SSN, IBAN and card numbers:** text columns named `gender` or `sex`, `ssn`, `iban`, and `credit_card`, `card_number` or `cc_number` used to get lorem words. They now get `female`, `male` or `non-binary`; a Social Security number such as `905-50-4267`; an IBAN with a valid checksum; and a 16-digit card number that passes the Luhn check. All are deliberately fake: the SSN is in the range that is never issued, the IBAN's bank code doesn't exist, and the card number is on a test prefix. The new `Gender`, `Ssn`, `Iban` and `CreditCardNumber` semantic types can also be set on any column in `seedkit.toml`. ([#121](https://github.com/kclaka/seedkit/issues/121))

- **Percentages, weights and salaries:** a numeric column is read by the word in its name wherever a prefix or suffix puts it. `percent_off`, `discount_pct` and `tax_percent` stay between 0 and 100, where `percent_off INT` used to get values such as 7393. `weight_kg` and `net_weight` get weights up to 100 instead of thousands. `salary`, `base_salary` and `annual_income` get round figures between 20,000 and 250,000 through the new `Salary` semantic type, instead of numbers under 100. ([#123](https://github.com/kclaka/seedkit/issues/123))

### Bug fixes

- **Values that overflow their column:** a price, salary, height or other named numeric value is kept inside the precision its column declares. A `price NUMERIC(3,1)` column used to get values up to 997.96, which the database rejected with a numeric overflow. A salary in `NUMERIC(7,2)` now stays under 100,000.

### Compatibility

- **Old locks:** lock files from earlier releases keep their generator version, schema hash and output.
- **New locks:** fresh plans with one of these columns write `identifiers-v9` locks. Earlier releases can't read these locks, so upgrade teammates and CI together.
- **Library API (`seedkit-core`):** `SemanticType::{Gender, Ssn, Iban, CreditCardNumber, Salary}` and `GeneratorVersion::IdentifiersV9` are new variants, and `IdentifiersV9` is now `GeneratorVersion::default()`.

## 2.9.0 — 2027-01-01

SeedKit 2.9.0 makes generated data read better and makes exports and failures easier to work with. Product tables get product names, a lone `city` column gets a real city, JSON and CSV exports can carry the keys their rows reference, and a column type SeedKit can't generate is reported instead of failing in the database. Existing lock files replay byte for byte. The changes are in [#139](https://github.com/kclaka/seedkit/pull/139), [#140](https://github.com/kclaka/seedkit/pull/140), [#141](https://github.com/kclaka/seedkit/pull/141) and [#142](https://github.com/kclaka/seedkit/pull/142).

### Realistic values

- **Product names:** `name` and `title` in tables such as `products`, `items` and `catalog`, and columns called `product_name` or `item_name`, get names like "Compact Steel Lamp". They used to get lorem titles such as "Sit consectetur aliquam". The new `ProductName` semantic type can also be set on any column in `seedkit.toml`. ([#137](https://github.com/kclaka/seedkit/issues/137))
- **Cities:** a `city` column without a state or postal code beside it gets a real city, such as Chicago or Seattle, from the list SeedKit already used for full addresses. It used to get composed names such as "Natalie ville". A locale with its own cities, a unique city column and a column configured in `seedkit.toml` are unchanged. ([#137](https://github.com/kclaka/seedkit/issues/137))

### Features

- **`--include-keys`:** JSON and CSV exports can carry the keys the database assigns. Without them a child row's `author_id` pointed at an `id` the file didn't contain, so the file couldn't be joined on its own. The keys are numbered as an empty database assigns them, which is what the references already use. Exports without the flag are unchanged, and SQL exports and direct inserts still leave the keys to the database. The [playground](https://seedkit.org/playground/) shows them in its Rows and JSON tabs. ([#116](https://github.com/kclaka/seedkit/issues/116))
- **Playground:** the [playground](https://seedkit.org/playground/) runs 2.9.0. Its shop example gives each product a name, and the Rows and JSON tabs show each table's key so you can follow a reference.

### Bug fixes

- **Types without a generator:** a PostGIS `geometry`, a pgvector `vector`, an `hstore`, a PostgreSQL `box` or `polygon`, or a MySQL spatial column such as `POINT` used to get a word, and the database rejected the insert with an error that didn't name the cause. A nullable column now gets `NULL`, one with a default is left to its default, and a required one blocks `seedkit plan` and stops `generate` before any output, naming the column and how to fill it. `seedkit plan` lists the columns it leaves alone. Set `values` in `seedkit.toml` to fill them. ([#118](https://github.com/kclaka/seedkit/issues/118))
- **PostgreSQL bit strings in schema files:** with `--schema-file`, a `BIT(8)` column gets eight bits and `BIT VARYING(5)` gets one to five. SeedKit used to record `BIT` as a boolean there and write `TRUE`, which PostgreSQL rejects, and gave a varying string a single bit. A live database already worked. `seedkit introspect` shows these columns as `bit(8)` and `bit varying(5)` instead of `boolean`, and `seedkit check` reports a changed length as drift for locks that recorded one. ([#117](https://github.com/kclaka/seedkit/issues/117))
- **Arrays of bit strings:** `BIT(4)[]` and `BIT VARYING(3)[]` columns, from a schema file or a live database, get bit strings of the declared length. They used to get booleans, which PostgreSQL rejects, or an empty array.

### Compatibility

- **Old locks:** lock files from earlier releases keep their generator version, schema hash and output.
- **New locks:** fresh plans with one of these columns write `names-v8` locks. Earlier releases can't read these locks, so upgrade teammates and CI together.
- **Library API (`seedkit-core`):** `GenerationStrategy::Unsupported` is a new variant. `Column::bit_length` is a new public field. `SemanticType::ProductName` and `GeneratorVersion::NamesV8` are new variants, and `NamesV8` is now `GeneratorVersion::default()`.

## 2.8.0 — 2026-12-22

SeedKit 2.8.0 adds a browser playground and fixes the failures found by testing 2.7.0 against deliberately awkward PostgreSQL, MySQL and SQLite schemas. Existing lock files replay byte for byte. The fixes are in [#114](https://github.com/kclaka/seedkit/pull/114) and the playground in [#136](https://github.com/kclaka/seedkit/pull/136).

### Bug fixes

#### CHECK constraints

- **Orders that allow equal values:** `CHECK (discount <= price)` and `CHECK (ends_on >= starts_on)` between two columns are honored, with or without `IS NULL` guards. Earlier releases only read `<` and `>` and left these to the database, which rejected about half the rows.
- **Minimum lengths:** `length(name) >= 3`, `3 <= length(name)`, `3 < length(name)` and `name <> ''` are honored like `length(name) > 2`.

#### Column types

- PostgreSQL `bit(n)` and `bit varying` columns in a live database get bit strings, and `time with time zone` gets a time. MySQL `YEAR` gets a year. These columns used to receive a boolean or a word that the database rejected. A PostgreSQL `BIT` column read from a schema file is still treated as a boolean.
- MySQL `ENUM` and `SET` labels that hold an apostrophe, a backslash or a comma are read correctly. A label such as `o'brien` used to be written back with its quote doubled twice.

#### Tables

- **PostgreSQL partitions** are seeded through their parent table. Each partition used to be planned as a table of its own, which doubled the rows and failed when a row fell outside the partition's bounds. Rows must still fall inside some partition, so add a default partition or set the partition key's values in `seedkit.toml`. `seedkit reset` counts and replaces a partitioned table's rows through the parent as well, and a partition can no longer be included or excluded by name.
- **SQLite virtual tables** (FTS5, R-Tree) and the shadow tables that hold their index are no longer seeded.

#### Planning and errors

- `seedkit plan` blocks a composite key that cannot hold the requested rows, such as a junction table asked for more rows than its parents can pair. Before, the plan passed and `seedkit generate` failed after 50 retries.
- An unreachable PostgreSQL or MySQL server is reported at once with its address. Before, SeedKit waited 30 seconds and reported that the connection pool timed out.

### Features

- **Playground:** [seedkit.org/playground](https://seedkit.org/playground/) runs SeedKit in the browser as WebAssembly. Paste `CREATE TABLE` statements for PostgreSQL, MySQL or SQLite, see the generated rows, SQL and JSON, and share a link that reproduces them. The schema never leaves the page.
- `seedkit init` works without Prisma or Drizzle. It reads the database named by `DATABASE_URL` and writes a starter `seedkit.toml` listing each table with a row count to adjust.

### Compatibility

- **Old locks:** lock files from earlier releases keep their generator version, schema hash and output.
- **New locks:** fresh plans that need the new CHECK forms or column types write `checks-v7` locks. Earlier releases can't read these locks, so upgrade teammates and CI together.
- **Schema drift:** a lock made for a PostgreSQL database with partitions, a SQLite database with virtual tables, or a MySQL `ENUM` whose labels hold quotes, backslashes or commas reports drift once, because SeedKit now reads those schemas differently. Review it and run `seedkit generate --from-lock --force`.
- **Library features (`seedkit-core`):** live database access and AI classification are behind a `database` feature that is on by default. With `default-features = false` the crate reads schema files, plans, generates and exports only, and compiles to `wasm32-unknown-unknown`.
- **Library API (`seedkit-core`):** `CheckConstraint::extended` and `ParsedCheck::ColumnLessThan`'s `or_equal` are new public fields, and `GeneratorVersion::ChecksV7` is a new variant.

## 2.7.0 — 2026-12-14

SeedKit 2.7.0 generates and loads data in about half the time and a fraction of the memory. It also fixes several cases where generated rows broke the schema's own constraints. Existing lock files replay byte for byte.

### Performance

Measured against 2.6.0 on Apple Silicon with the same seed and build settings. The exports from both versions are byte-identical SQL.

| Workload | 2.6.0 | 2.7.0 |
|---|---|---|
| 1,000,000 rows across 5 related tables, with unique emails and foreign keys | 3.14 s, 548 MiB | 1.52 s, 66 MiB |
| 1,000,000 rows in one table of four integers | 2.27 s, 657 MiB | 1.07 s, 14 MiB |
| 100,000 rows in one mixed-type table | 0.82 s, 162 MiB | 0.45 s, 16 MiB |
| `--output direct` into PostgreSQL, 9,000 rows in each of two tables that reference each other through serial keys | 13.4 s | 3.1 s |

- **Streaming:** SeedKit no longer holds the whole dataset in memory. Exports and direct inserts generate and write 1,000 rows at a time, and a direct load keeps one batch queued between generation and the database. Memory stays roughly flat as row counts grow. Circular references, scenarios, CSV directories and `seedkit reset` still build the full dataset. ([#108](https://github.com/kclaka/seedkit/pull/108))
- **Less work per value:** SHA-256 uses the CPU's hardware instructions where available. Column, constraint and relationship details are worked out once per table instead of once per value. Uniqueness checks use compact typed keys, and weighted value lists are precomputed. New `domains-v6` plans also use a cheaper random stream for each field. ([#104](https://github.com/kclaka/seedkit/pull/104), [#106](https://github.com/kclaka/seedkit/pull/106), [#109](https://github.com/kclaka/seedkit/pull/109))
- **Faster writers:** SQL, CSV and JSON values are written straight to buffered output. ([#107](https://github.com/kclaka/seedkit/pull/107))
- **Faster PostgreSQL loads:** when child rows need the keys PostgreSQL assigns to their parents, the parents are inserted 32 per statement instead of one at a time. `--output direct --copy` loads eligible tables with `COPY FROM STDIN` in a single transaction. One-off statements no longer churn the prepared statement cache. ([#107](https://github.com/kclaka/seedkit/pull/107))
- **Lighter sampling:** `seedkit sample` reads one consistent snapshot per table, computes numeric statistics 32 columns per query, and reuses the table's row count instead of recounting it for every column. ([#105](https://github.com/kclaka/seedkit/pull/105))

### Bug fixes

#### Unique values

- A unique integer column without a sequence failed with "retries exhausted" after about 10,000 rows. That includes an `INTEGER PRIMARY KEY` in a PostgreSQL or MySQL schema and any `INTEGER UNIQUE` column. SeedKit now steps through the column's legal range without repeats, and `seedkit plan` blocks a run that asks for more distinct values than the column can hold. ([#104](https://github.com/kclaka/seedkit/pull/104))
- Unique integers for inferred roles such as quantity, rating and age use their column's full range, as do MySQL `MEDIUMINT` and unsigned columns. ([#109](https://github.com/kclaka/seedkit/pull/109))
- A unique enum column could receive a value outside the enum, such as `unknown`, which the database rejected. ([#104](https://github.com/kclaka/seedkit/pull/104))

#### CHECK constraints

All of these were fixed in [#111](https://github.com/kclaka/seedkit/pull/111).

- **NULL guards:** a comparison guarded by `IS NULL` on one of its own columns is honored, such as `CHECK (left_on IS NULL OR hired_on < left_on)`. The end date can be empty; otherwise it comes after the start date. ([#110](https://github.com/kclaka/seedkit/issues/110))
- **Casts:** a comparison through a cast that can reorder values is left to the database instead of being enforced as a numeric order. Examples are a cast to text, a timestamp cast to a date or time, NUMERIC to INTEGER, and MySQL's `UNSIGNED`.
- **Honest warnings:** `seedkit plan` warns whenever SeedKit can't check a constraint itself, such as a DATE compared with a TIMESTAMP, or columns filled from configured text values. Before, it could report a clean schema while generating rows the database rejected.
- **PostgreSQL names:** in PostgreSQL schema files, an unquoted name in a `CHECK` refers to the column PostgreSQL resolves it to. `B` means `b` even when the table also has a quoted `"B"`. Guards match names the way each database does.

#### Output

- **Safer files:** output goes to a temporary file that replaces the destination only after the last batch is written, so a failed run no longer leaves a partial file. New files respect your umask, and a replaced file keeps its permissions. ([#108](https://github.com/kclaka/seedkit/pull/108))
- **CSV cycles:** single-file CSV exports include the final foreign keys of circular relationships. Earlier releases left them empty. ([#107](https://github.com/kclaka/seedkit/pull/107))
- **Cycle updates in exports:** SQL and COPY exports apply the plan's sequence offset to the updates that complete circular relationships. An update without a target row now fails instead of being written. ([#107](https://github.com/kclaka/seedkit/pull/107))
- **Progress:** the direct-insert progress bar no longer freezes after a table whose row count isn't a multiple of 100, and completion messages now appear. ([#105](https://github.com/kclaka/seedkit/pull/105))

#### Sampling and error messages

- **Sampling errors:** `seedkit sample` stops with an error naming the table and column when a query fails. Before, it silently left those columns out of the profile. Profiles are written in a stable order and replaced atomically, and SQLite variance is computed around the mean for accuracy. ([#105](https://github.com/kclaka/seedkit/pull/105))
- **Credentials:** error messages remove credentials, query strings such as `?password=…`, and fragments from database URLs. Direct-insert errors no longer show SQL values. ([#105](https://github.com/kclaka/seedkit/pull/105))

### Compatibility

- **Old locks:** lock files from earlier releases keep their generator version and replay byte for byte with the same schema hash.
- **New locks:** fresh plans that need the new rules write `domains-v6` locks. That means bounded numeric domains, unique numeric, enum or sampled fields, or the CHECK forms above. Earlier releases can't read these locks, so upgrade teammates and CI together.
- **Disk space:** large exports to stdout are staged in a temporary file first. Allow disk space for it.
- **Library API (`seedkit-core`):**
  - `Column::mysql_unsigned`, `CheckConstraint::released`, and `ParsedCheck::ColumnLessThan`'s `null_guard` and `reordering_cast` are new public fields. Code that builds these types, or matches `ColumnLessThan { left, right }` without `..`, needs updating.
  - Plan builders accept named inputs; the positional functions remain.
  - Scenario and existing-parent resolution return `SeedKitError`.
