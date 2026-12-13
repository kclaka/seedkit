---
myst:
  html_meta:
    description: "Empty the generated tables and reseed them in one transaction."
---

# seedkit reset

```text
seedkit reset [OPTIONS]
```

Deletes every row in the selected tables and inserts newly generated rows, in one transaction. Asks for confirmation first. See [Resetting a database](/guides/reset-and-reseed-database.md) for the details.

```sh
seedkit reset --dry-run --rows 50
seedkit reset --rows 50
seedkit reset --exclude audit_logs --yes
seedkit reset --from-lock --dry-run --format json
seedkit reset --from-lock --yes
```

## Options

`reset` accepts the generation and replay options of [`generate`](/reference/cli/generate.md). It requires a live connection. The following options control inspection and confirmation.

| Option | Meaning |
| --- | --- |
| `--dry-run` | Show current deletion counts, planned insertions, preserved tables, and safety checks without making changes or prompting. |
| `--format FORMAT` | Use `text` (default) or `json` with `--dry-run` only. |
| `-y`, `--yes` | Skip the confirmation prompt for a real reset. Required for writes without a terminal. Never overrides `--dry-run`. |

A dry run adds `delete_rows` to each table in the [plan report](/reference/cli/plan.md), plus `total_delete_rows` and `reset_method` at the top level. The `rows` and `total_rows` fields describe the replacements. Check the exit status before applying the reset.

If a table cannot be counted, JSON omits that table's `delete_rows` and the overall `total_delete_rows`. Read `errors` for the reason. A missing count is unknown and must never be treated as zero.

You cannot use `--schema-file`, `--output`, or `--copy` with `reset`.

## Errors

| Message | Cause |
| --- | --- |
| `Pass --yes to confirm.` | No terminal to ask, and `--yes` wasn't given. |
| `Cannot count all rows ... with row security active` | PostgreSQL applies row-level security to the current account. A dry run needs visibility into all rows of each selected table. |
| `cannot verify incoming references in INNODB_FOREIGN` | SeedKit couldn't read the MySQL foreign key catalog and stopped before deleting any rows. If MySQL requires `PROCESS`, run `reset` with an account that has [the required privilege](mysql-reset-permissions). |
| `would delete rows that tables outside the reset reference` | A table you're not resetting has a foreign key into one you are. Include it, or exclude the table it references. |
| `Reset cancelled.` | You answered no at the prompt. Nothing was changed. |
