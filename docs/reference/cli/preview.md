---
myst:
  html_meta:
    description: "Show a few generated rows per table without writing anything."
---

# seedkit preview

```text
seedkit preview [OPTIONS]
```

Uses the same configuration and table selection as `generate` and prints a few rows of each table. It doesn't write to the database or touch `seedkit.lock`.

```sh
seedkit preview
seedkit preview --include users --limit 10
seedkit preview --from-lock
seedkit preview --scenario workspace
seedkit preview --from drizzle --root users --rows 3 --with articles=4
seedkit preview --from prisma --root User --rows 3 --with posts=4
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

The heading shows the full planned count. To keep memory use manageable, `preview` generates at most 1,000 rows per table. When a table exceeds that limit, SeedKit prints a notice. References drawn from a smaller pool of parent rows can differ from a full run.

## Options

`preview` takes every option of [`generate`](/reference/cli/generate.md) except the output options (`--output`, `--format`, and `--copy`), plus:

| Option | Meaning |
| --- | --- |
| `--limit N` | Show up to N rows per table, capped at 1,000. Defaults to `--rows` if given, otherwise 5. |
