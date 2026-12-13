---
seo_title: "Reset and reseed a database in one transaction — SeedKit"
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

`reset` takes the same options as [`generate`](/reference/cli/generate.md), including `--include`, `--exclude`, `--table-rows`, `--scenario`, `--locale`, and `--from-lock`. It needs a live database and has no `--output` option.

## Inspect a reset first

Run the same command with `--dry-run` to count the rows that would be deleted and show the number of rows going back into each table. The report lists the tables in insertion order and names the tables left alone in the selected schema.

```sh
seedkit reset --dry-run --exclude audit --table-rows users=3,orders=12 --seed 42 --as-of 2025-01-01
```

In a SQLite database with two users, one order and an independent audit table, the report looks like this.

```text
Reset dry run · 2 tables · delete 3 rows · insert 15 rows
DELETE children first and restart AUTOINCREMENT counters. No changes made.
Seed 42 · as of 2025-01-01T00:00:00Z
1. users — delete 2, insert 3
2. orders — delete 1, insert 12
   user_id -> users.id (generated)
Preserved tables — audit
```

**A selected table with zero planned rows would still be emptied.** If a child would use configured keys in that table, the dry run reports a blocker. Use `--exclude` to preserve the parent rows.

A dry run never prompts, generates rows, calls an AI model, or writes a lock file. It needs `SELECT` access to the selected tables. Each count releases its read locks before the next count begins. Large tables can take time to count, and concurrent writes can change the data between counts.

- PostgreSQL counts each partition separately to avoid double counting. If row-level security applies, the report marks that table's count as unknown and lists a blocker. Other counts remain visible. A filtered count could understate how many rows `TRUNCATE` would remove.
- MySQL requires the same [catalog access](mysql-reset-permissions) as a real reset.

A blocker such as an incoming foreign key from an excluded table gives a nonzero exit status. A dry run does not execute triggers or verify every generated value. Counts can change before you run the reset, so SeedKit repeats its scope checks when you apply it.

## Restore a known dataset

With a committed [lock file](/guides/reproducible-seed-data.md), `reset --from-lock` brings back exactly the same rows each time. That makes it a good first step for manual testing or a demo:

```sh
seedkit reset --from-lock --dry-run --format json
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
