---
seo_title: "Production-like test data without copying rows — SeedKit"
myst:
  html_meta:
    description: "Sample statistics from production so generated data follows real distributions, without copying rows."
---

# Production sampling

Uniform random data hides problems that real data shows: one customer with 4,000 orders, a status that's almost always `active`, prices clustered under $20. `seedkit sample` measures those patterns, and `--subset` makes generated data follow them. No rows are copied.

```sh
# 1. Measure. A read-only replica is the safest target.
seedkit sample --db postgres://readonly@replica:5432/myapp

# 2. Generate data with the same shape.
seedkit generate --rows 1000 --subset seedkit.distributions.json --output seed.sql
```

SeedKit reads each table in a separate transaction. It groups up to 32 numeric columns per aggregate query and reuses the row count for label frequencies. An all-NULL numeric column has no distribution. If a query fails, sampling stops and leaves the previous profile in place. Check read permissions and numeric types for the named columns before retrying.

Profiles use stable column ordering. Replay still checks the exact file bytes, so keep the recorded profile alongside the lock instead of reformatting it.

## What gets sampled

`sample` writes `seedkit.distributions.json` with aggregates only:

| Profile | Contents |
| --- | --- |
| Numeric | Minimum, maximum, mean, and standard deviation of each numeric column |
| Categorical | How often each label appears in enum columns, and in text columns you allow |
| Foreign key ratios | Child rows per parent, such as 3.2 orders per user |

SeedKit skips text columns by default. With `--allow-text`, the profile stores the original labels and their frequencies. SeedKit blocks some column names such as `email` and `phone`, but the filter can miss personal data. For example, allowing `users.name` saves names verbatim. Only allow columns whose values are safe to share.

```sh
seedkit sample --tables users,orders \
  --allow-text orders.status \
  --categorical-limit 100 \
  -o profiles.json
```

| Option | Default | Meaning |
| --- | --- | --- |
| `--tables` | all | Only sample these tables |
| `--allow-text TABLE.COLUMN` | none | Record the labels of a text column. Repeatable. |
| `--categorical-limit` | 50 | Most distinct values kept per column |
| `--min-rows` | 10 | Skip tables with fewer rows |
| `-o`, `--output` | `seedkit.distributions.json` | Where to write the profile |

## Using a profile

`--subset` works with `generate`, `preview`, and `reset`. Columns with a profile follow it, and everything else uses its usual generator.

The lock file records the profile's path and SHA-256 digest. Keep the profile in the repository next to the lock, and `--from-lock` reads it and checks that it hasn't changed.

Profiles saved by older versions may contain literal text values. Run `sample` again to apply the current rules.

## Row counts

SeedKit scales a child table from its parent's final count, rounding to the nearest whole row at each step. For example, with two teams per organization and three members per team, a [scenario](/guides/relational-test-fixtures.md) that sets `orgs = 3` gives you 6 teams and 18 members.

Scenario counts (`rows` and `per_parent`) take priority over table overrides, which take priority over ratios. SeedKit uses the first foreign key with a sampled ratio whose parent it has already planned. It skips self-references and parents outside the plan. [Older locks](/guides/reproducible-seed-data.md#replaying-sampled-row-counts) keep their original calculation.

Ratios multiply down a chain. Use [`preview`](/reference/cli/preview.md) to check the planned counts. If a ratio would produce more than 1,000,000 rows for one table, `generate` and `reset` stop before generating rows. Reduce the parent count or set the table size explicitly, for example with `--table-rows comments=50000`.
