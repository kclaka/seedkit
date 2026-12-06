---
myst:
  html_meta:
    description: "Show a few generated rows per table without writing anything."
---

# seedkit preview

```text
seedkit preview [OPTIONS]
```

Runs the same plan as `generate`, with the same configuration and table selection, and prints a few rows of each table. It doesn't write to the database or touch `seedkit.lock`.

```sh
seedkit preview
seedkit preview --include users --limit 10
seedkit preview --from-lock
seedkit preview --scenario workspace
```

```text
━━━ users (100 rows) ━━━
+----------------------------+------------+-----------+---------------+
| email                      | first_name | last_name | city          |
+=====================================================================+
| peggie.goodwin@example.com | Peggie     | Goodwin   | Perry stad    |
| nya.prohaska.1@example.com | Nya        | Prohaska  | Okuneva burgh |
| afton.green.2@example.com  | Afton      | Green     | Ziemann berg  |
+----------------------------+------------+-----------+---------------+
```

The count in the heading is how many rows `generate` would create.

## Options

`preview` takes every option of [`generate`](/reference/cli/generate.md) except the output options (`--output`, `--format`, and `--copy`), plus:

| Option | Meaning |
| --- | --- |
| `--limit N` | Rows to show per table. Default: `--rows` if given, otherwise 5. |
