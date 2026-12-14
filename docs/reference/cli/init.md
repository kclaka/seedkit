---
myst:
  html_meta:
    description: "Configure a Drizzle or Prisma project with a starter SeedKit fixture and a seed command."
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

## Existing projects

SeedKit keeps existing seed commands and refresh scripts. With a custom seed command, run `npx seedkit seed` separately. For computed Prisma configuration, set `migrations.seed` yourself if you want Prisma to call SeedKit.

An existing `seedkit.toml` is preserved. It must already specify a source and a default fixture for setup to continue. Edit that file directly to change the schema path or root model. Repeating `npx seedkit init` on an unchanged setup leaves the files alone.
