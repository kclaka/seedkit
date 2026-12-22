---
myst:
  html_meta:
    description: "Write a starter seedkit.toml for a Drizzle or Prisma project, or for the tables of the database in DATABASE_URL."
---

# seedkit init

```text
seedkit init [OPTIONS]
```

Run this from a trusted project containing `package.json` and local [Prisma](/guides/seed-prisma.md) or [Drizzle](/guides/seed-drizzle.md) dependencies. Project discovery can execute TypeScript or JavaScript even during a dry run.

```sh
npx seedkit init --dry-run
npx seedkit init --root User
```

| Option | Meaning |
| --- | --- |
| `--from` | Choose `prisma` or `drizzle` if both are present. |
| `--drizzle-config PATH` | Use a custom Drizzle Kit configuration for the new fixture. |
| `--root MODEL` | Choose the starter model. By default SeedKit favors models with more child relations and fewer parent dependencies. |
| `--prisma-schema PATH` | Choose a schema file or directory for Prisma 5–7 or a config file for the [Prisma 8 preview](/guides/seed-prisma.md#prisma-8-contracts). |
| `--dry-run` | Print the proposed fixture, table counts, commands and files without applying edits. |
| `-y`, `--yes` | Apply changes without a prompt. Required for writes without a terminal. Incompatible with `--dry-run`. |

## Files and commands

- **`seedkit.toml`** stores the schema path, a default fixture called `demo`, seed `42` and the setup date in UTC as `[generate] as_of`. Commit this file to reproduce timestamps on fresh databases. SeedKit leaves the lock untouched when only its creation time would change. The starter uses three root rows and up to four child relations across two levels. SeedKit generates the starter in memory to verify it.
- **Drizzle projects** and the **Prisma 8 preview** get a `db:seed` script in `package.json` that runs `seedkit seed`. Project configuration and schema files stay unchanged. An existing script keeps its original behavior.
- **The Prisma 5–7 seed command** runs `npx --no-install seedkit seed`. SeedKit adds `migrations.seed` to a simple Prisma configuration or creates `prisma.config.ts` for Prisma 7. Projects on Prisma 5 or 6 without a configuration file use `prisma.seed` in `package.json`.
- **Prisma 5–7 projects** also get a `db:refresh` script when SeedKit is the seed command and the script name is free. It runs `prisma migrate reset` on Prisma 5 and 6. On Prisma 7 it runs `prisma migrate reset && prisma db seed`. Running this script **destroys the contents of the development database**.

Setup does not run migrations, connect to the database or write `seedkit.lock`. Run `npx seedkit preview` to inspect the fixture. After migrating your development database, run `npm run db:seed` for Drizzle or the Prisma 8 preview, or `npx prisma db seed` for Prisma 5–7 to insert it.

## Projects without Prisma or Drizzle

In a directory with no Prisma or Drizzle project, `seedkit init` reads the database named by `DATABASE_URL`, from the environment or a `.env` file, and writes a starter `seedkit.toml`:

```sh
seedkit init --dry-run
seedkit init --yes
```

```toml
[generate]
rows = 100
seed = 42

# Give a table its own row count by uncommenting its section.
# [tables.orders]
# rows = 100
# [tables.users]
# rows = 100
```

The file lists every table, commented out, so each one is ready to be given its own row count. The connection URL stays in the environment or `.env` and is never written to the file. This setup connects to the database to read its tables. It writes no rows and no `seedkit.lock`.

Run `seedkit preview` to inspect a few rows and `seedkit plan` to check the insertion order, then `seedkit seed` to insert them. Passing `--from`, `--root`, `--prisma-schema` or `--drizzle-config` always selects the Prisma or Drizzle setup above.

## Existing projects

SeedKit keeps existing seed commands and refresh scripts. With a custom seed command, run `npx seedkit seed` separately. For computed Prisma configuration, set `migrations.seed` yourself if you want Prisma to call SeedKit.

An existing `seedkit.toml` is preserved. It must already specify a source and a default fixture for setup to continue. Edit that file directly to change the schema path or root model. Repeating `npx seedkit init` on an unchanged setup leaves the files alone.
