---
myst:
  html_meta:
    description: "Measure production distributions so generated data can follow them."
---

# seedkit sample

```text
seedkit sample [OPTIONS]
```

Reads aggregate statistics from a database and writes them to a profile for `generate --subset`. Only aggregates are stored, never rows. See [Production sampling](/guides/production-like-test-data.md).

```sh
seedkit sample --db postgres://readonly@replica:5432/myapp
seedkit sample --tables users,orders --allow-text orders.status -o profiles.json
```

## Options

| Option | Meaning |
| --- | --- |
| `--db URL` | Database connection URL. A read-only replica is recommended. Falls back to `DATABASE_URL`, `.env`, then `seedkit.toml`. |
| `--schema NAME` | PostgreSQL schema to read. Default: `public`. |
| `-o`, `--output PATH` | Where to write the profile. Default: `seedkit.distributions.json`. |
| `--tables TABLE,...` | Only sample these tables. |
| `--allow-text TABLE.COLUMN` | Record the labels of this text column. Repeat for more columns. Some names such as `email` are blocked. Other columns such as `users.name` can expose their original values. |
| `--categorical-limit N` | Most distinct values kept per categorical column. Default: 50. |
| `--min-rows N` | Skip tables with fewer rows. Default: 10. |

`sample` needs a live connection, so it doesn't take `--schema-file`.
