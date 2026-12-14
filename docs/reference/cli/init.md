---
myst:
  html_meta:
    description: "Configure a Prisma project with a starter SeedKit fixture, prisma db seed and a development refresh script."
---

# seedkit init

```text
seedkit init [OPTIONS]
```

Run this in a [Prisma project](/guides/seed-prisma.md) containing `package.json` and a local installation of Prisma 5, 6 or 7. Use a trusted project. Prisma's configuration can execute TypeScript or JavaScript during discovery, including during a dry run.

```sh
npx seedkit init --dry-run
npx seedkit init --root User
```

| Option | Meaning |
| --- | --- |
| `--root MODEL` | Choose the starter model. By default SeedKit favors models with more child relations and fewer parent dependencies. |
| `--prisma-schema PATH` | Choose the schema file or directory for the new fixture. |
| `--dry-run` | Print the proposed fixture, table counts, commands and files without applying edits. |
| `-y`, `--yes` | Apply changes without a prompt. Required for writes without a terminal. Incompatible with `--dry-run`. |

## Files and commands

- **`seedkit.toml`** stores the schema path, a default fixture called `demo`, seed `42` and the setup date in UTC as `[generate] as_of`. Commit this file to reproduce timestamps on fresh databases. SeedKit leaves the lock untouched when only its creation time would change. The starter uses three root rows and up to four child relations across two levels. SeedKit generates the starter in memory to verify it.
- **Prisma's seed command** runs `npx --no-install seedkit seed`. SeedKit adds `migrations.seed` to a simple Prisma configuration or creates `prisma.config.ts` for Prisma 7. Projects on Prisma 5 or 6 without a configuration file use `prisma.seed` in `package.json`.
- **`package.json`** gets a `db:refresh` script when SeedKit is the seed command and the script name is free. It runs `prisma migrate reset` on Prisma 5 and 6. On Prisma 7 it runs `prisma migrate reset && prisma db seed`. Running this script **destroys the contents of the development database**.

Setup does not run migrations, connect to the database or write `seedkit.lock`. Run `npx seedkit preview` to inspect the fixture. After migrating your development database, run `npx prisma db seed` to insert it.

## Existing projects

SeedKit keeps existing seed commands and refresh scripts. With a custom seed command, run `npx seedkit seed` separately. For computed Prisma configuration, set `migrations.seed` yourself if you want Prisma to call SeedKit.

An existing `seedkit.toml` is preserved. It must already specify a Prisma source and a default fixture for setup to continue. Edit that file directly to change the schema path or root model. Repeating `npx seedkit init` on an unchanged setup leaves the files alone.
