---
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

## What it records

- the random seed and the generator version
- row counts, included and excluded tables, the locale, and cycle break points
- the column generators from `seedkit.toml`
- the selected [scenario](/guides/scenarios.md), in full
- the classifications returned by [`--ai`](/guides/ai-classification.md), so replay doesn't call the API
- the path and SHA-256 digest of a [`--subset`](/guides/sampling.md) profile
- a fingerprint of [existing parent keys](/guides/existing-rows.md)
- a reference time, so timestamps like `created_at` come out the same
- a snapshot of the schema and its hash

```{code-block} json
:caption: seedkit.lock

{
  "schema_hash": "969d15a52c514272f82d81e680ad5e5a22c78e606c987336d47bd0c23b9f63b3",
  "seed": 42,
  "generator_version": "fields-v2",
  "seedkit_version": "2.1.2",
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

`--from-lock` uses the lock's settings in place of flags and `seedkit.toml`. It works with `generate`, `preview`, and `reset`. Flags that would change the data, such as `--rows`, `--seed`, `--include`, or `--locale`, can't be combined with it. You still choose where the output goes with `--output`.

If the schema has changed since the lock was written, replay stops:

```text
Error: Schema has changed since seedkit.lock was created.
Lock hash: 969d15a52c514272
Current:   1758f64fb83e6db4

Run with --force to regenerate, or delete seedkit.lock and run fresh.
```

Run [`seedkit check`](/reference/cli/check.md) to see what changed. `--force` replays the lock's seed and settings against the current schema, and the lock is rewritten with the new schema snapshot, so the next replay passes:

```sh
seedkit generate --from-lock --force --output seed.sql
```

New snapshots include fingerprints of default and generated expressions. Older locks can only check the properties they originally recorded. A successful replay writes the fingerprints for future checks.

## Stable values as the schema grows

Each table, row, and column draws from its own random stream. Adding an unrelated column doesn't change the values already generated for the other columns, so fixtures that tests depend on stay put. Columns generated as a group, such as a person's name and email, share a stream.

Locks written before SeedKit introduced per-column streams replay with the original sequential generator, so their output doesn't change either.

## Merge conflicts

Don't resolve a conflict in `seedkit.lock` by hand. Take one side, then replay it against the merged schema to record the new snapshot:

```sh
git checkout --ours seedkit.lock
seedkit generate --from-lock --force --output /dev/null
```
