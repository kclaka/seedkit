---
myst:
  html_meta:
    description: "Control the values of any column with value lists, patterns, ranges, semantic types, and NULL rates."
---

# Column generators

SeedKit picks a generator for each column from its name and type. When that guess isn't what you want, set the column's generator in `seedkit.toml` under `[columns."table.column"]`. Config always takes precedence over the naming rules and over [`--ai`](/guides/ai-classification.md).

```{code-block} toml
:caption: seedkit.toml

[columns."products.sku"]
pattern = "??-####"

[columns."products.name"]
semantic = "CompanyName"

[columns."products.price"]
range = [5, 50]
```

```text
━━━ products (100 rows) ━━━
+---------+--------------------------------+-------+
| sku     | name                           | price |
+==================================================+
| SK-0172 | Raynor and Ernser LLC          | 5.81  |
| ST-7295 | Rodriguez and Koelpin and Sons | 31.59 |
| YC-5871 | Bauch and Ondricka Inc         | 40.17 |
| SQ-5420 | Kassulke and Goyette Group     | 11.83 |
+---------+--------------------------------+-------+
```

A column takes one of `values`, `pattern`, or `range`. You can add `semantic` and `null_rate` alongside any of them.

## Value lists

`values` needs at least one entry. To set every row of a nullable column to `NULL`, use `null_rate = 1`. Add `weights` of the same length as `values` to make some values more common. Weights are relative, so they don't need to add up to 1.

```toml
[columns."orders.status"]
values = ["paid", "shipped", "cancelled"]
weights = [0.6, 0.3, 0.1]

[columns."users.quota"]
values = [2, 5, 10]

[columns."users.is_admin"]
values = [true, false]
weights = [1, 9]
```

Values keep their TOML type, so numbers stay numbers and booleans stay booleans in SQL, JSON, and lock replay. Strings must fit the column: on an enum column, each value must be one of the enum's labels.

## Patterns

`pattern` builds text from a template:

| Token | Becomes |
| --- | --- |
| `#` | a random digit |
| `?` | a random uppercase letter |
| `{row}` | the row number, starting at 1 |
| `{row:N}` | the row number, zero-padded to N digits |
| `\` | makes the next character literal, as in `\#` |

```toml
[columns."orders.number"]
pattern = "INV-{row:06}"      # INV-000001, INV-000002, ...

[columns."products.sku"]
pattern = "??-####"           # SK-0172

[columns."users.email"]
pattern = "user{row:04}@example.com"
```

`{row}` makes every value different, which is handy for unique columns. Patterns made only of `#` and `?` can repeat, so give a unique column enough characters for the row count.

To print a literal `#`, escape it with a backslash. Single quotes keep TOML from interpreting the backslash.

:::{code-block} toml
[columns."orders.number"]
pattern = '\#{row:04}'       # #0001, #0002, ...
:::

## Ranges

For a single-column integer primary key or unique key, SeedKit chooses a seeded starting point and advances through the legal values without repeating them. A name such as `rating` suggests typical values. Use a database `CHECK` or a configured `range` to enforce a hard limit. For example, a unique rating between 1 and 5 can hold five non-NULL rows. `seedkit plan` reports when a requested count exceeds the available values.

`range = [min, max]` picks a number between `min` and `max`, inclusive. Integer columns get whole numbers. Decimal columns get as many decimal places as the column's scale, or 2 if it has none.

```toml
[columns."order_items.quantity"]
range = [1, 5]

[columns."products.price"]
range = [4.99, 199.99]
```

## Semantic types

`semantic` picks one of SeedKit's built-in generators by name, replacing the one the naming rules chose. Use it when a column's name hides what it holds:

```toml
[columns."accounts.employer"]
semantic = "CompanyName"

[columns."events.where"]
semantic = "City"
```

The [semantic types reference](/reference/semantic-types.md) lists each type with example values. [Set up autocomplete](/guides/configuration.md#editor-support) to see the names as you type.

## NULL rate

Nullable columns are `NULL` 5% of the time, or 80% for soft-delete columns like `deleted_at`. Set `null_rate` from 0 to 1 to change that:

```toml
[columns."users.bio"]
null_rate = 0.4      # 40% of users have no bio

[columns."users.phone"]
null_rate = 0        # every user has a phone number
```

`null_rate` has no effect on `NOT NULL` columns or primary keys.

## Lock files and replay

The lock file records each column's generator, so `seedkit generate --from-lock` gives the same values even after `seedkit.toml` changes. To pick up new settings, generate without `--from-lock`.

:::{note}
Earlier versions accepted `custom = "./script.js"`, but generation failed partway through. SeedKit 2.1 rejects it when reading the file and suggests `values`, `pattern`, `range`, or `semantic` instead.
:::
