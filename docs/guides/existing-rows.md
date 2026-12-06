---
myst:
  html_meta:
    description: "Add child rows that reference parents already in the database, such as users with existing roles."
---

# Seeding existing rows

Sometimes the parent rows already exist and shouldn't be generated. Roles come from a migration, or `auth.users` belongs to another service. `[[existing_parents]]` tells SeedKit to take a foreign key's values from rows already in the database.

```{code-block} toml
:caption: seedkit.toml

[[existing_parents]]
table = "users"
columns = ["role_id"]
```

```sh
seedkit generate --include users --output direct
```

SeedKit reads only the referenced keys from `roles` and gives each new user one of them. Other foreign keys still point at newly generated parents. If another relationship needs new roles, those new rows can sit alongside the existing ones.

For a composite foreign key, list every child column in constraint order. Each child row takes the complete key from one parent row.

## Across PostgreSQL schemas

SeedKit writes only to the schema selected with `--schema` (`public` by default). When a table references another schema, configure that reference as an existing parent. For example, when `public.profiles.id` references `auth.users.id`:

```toml
[[existing_parents]]
table = "profiles"
columns = ["id"]
```

SeedKit reads the keys from `auth.users` and writes only to `public`.

Without an existing-parent entry, a nullable cross-schema reference is set to `NULL`, and a required one stops generation with an error before any output.

## Safety checks

- An empty parent pool stops generation before output.
- Preview and file exports use the same selection as direct inserts.
- The lock file records a fingerprint of the parent keys. If they change, `--from-lock` stops and asks for `--force`.

Existing parents need a live connection, so they don't work with `--schema-file`.
