---
myst:
  html_meta:
    description: "Empty the generated tables and reseed them in one transaction with seedkit reset."
---

# Resetting a database

During development a database drifts away from its seed data as you click around and run migrations. `seedkit reset` puts it back: it deletes the rows in the tables SeedKit generates and inserts fresh ones, all in one transaction.

(mysql-reset-permissions)=
:::{admonition} MySQL permissions
:class: warning

`seedkit reset` reads `INFORMATION_SCHEMA.INNODB_FOREIGN` to check for foreign keys from other databases. If your MySQL server requires `PROCESS` to read this table, the account running `reset` needs that privilege **even when no other database references the selected tables**.

If SeedKit can't read the table, it stops before deleting any rows. `--yes` skips only the confirmation prompt. `seedkit generate` doesn't perform this check.
:::

```sh
seedkit reset --rows 50
```

```text
This deletes every row in 3 tables and reseeds them:
  users, posts, comments
Continue? [y/N] y
✓ Reset 3 tables with 150 rows
```

`reset` takes the same options as [`generate`](/reference/cli/generate.md), including `--include`, `--exclude`, `--table-rows`, `--scenario`, `--locale`, and `--from-lock`. It always writes to the database, so it has no `--output`.

## Restore a known dataset

With a committed [lock file](/guides/lock-files.md), `reset --from-lock` brings back exactly the same rows each time. That makes it a good first step for manual testing or a demo:

```sh
seedkit reset --from-lock --yes
```

## Confirmation

`reset` lists the tables and asks before deleting anything. In scripts and CI there's no one to answer, so pass `--yes`. Without a terminal and without `--yes`, it stops:

```text
Error: seedkit reset deletes every row in 3 tables (users, audit, posts) before reseeding them. Pass --yes to confirm.
```

## Tables outside the reset

If a table you're not resetting references one you are, deleting the referenced rows would fail or cascade into data you meant to keep. `reset` checks for this before touching anything:

```text
Error: seedkit reset would delete rows that tables outside the reset reference:
  audit.user_id references users
Include those tables in the reset, or exclude the tables they reference.
```

On PostgreSQL, a parent reset also clears its partitions and inherited tables. SeedKit stops if any descendant is outside the reset.

On MySQL, SeedKit checks for references from other databases because the usual schema listing can hide tables the account can't access.

When using `[[existing_parents]]`, keep the source table outside the reset. Resetting it could assign a previously sampled key to a different row.

## What happens to keys

| Database | How rows are removed | Auto-increment counters |
| --- | --- | --- |
| PostgreSQL | `TRUNCATE ... RESTART IDENTITY`, without `CASCADE` | Restart at 1 |
| SQLite | `DELETE`, children first | `AUTOINCREMENT` counters restart at 1 |
| MySQL | `DELETE`, children first | Kept. Resetting them would end the transaction early. |

Self-referencing and circular foreign keys are cleared before the deletes, so tables with cycles reset cleanly.

If any step fails, the transaction rolls back and the database keeps its previous rows.

:::{caution}
`reset` deletes data. Point it only at development and test databases.
:::
