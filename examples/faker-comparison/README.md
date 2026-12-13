# Faker script vs SeedKit

Both approaches fill the same five SQLite tables: 50 users, 5 workspaces, 50 memberships, 50 projects, and 200 tasks. [The schema](schema.sql) has a unique email and slug, one membership per user and workspace, and two `CHECK` lists. [The Faker script](seed.py) is 57 lines of Python. With SeedKit 2.2.0, use the [settings below](#seedkit-220) before running the command. A build from this revision recognizes the text dates and project names automatically.

With Python, [Faker](https://faker.readthedocs.io/) (tested with 40.69.0), [SeedKit](https://seedkit.org/start/installation/) built from this revision, and the SQLite CLI installed, run this from the repository root. The subshell keeps the databases and lock file out of your project.

```sh
(
  set -e
  work=$(mktemp -d)
  cp examples/faker-comparison/schema.sql examples/faker-comparison/seed.py "$work/"
  cd "$work"

  python seed.py

  sqlite3 seedkit.db < schema.sql
  seedkit generate --db sqlite://seedkit.db --rows 50 \
    --table-rows workspaces=5,tasks=200 --seed 42 --output direct

  for db in faker.db seedkit.db; do
    sqlite3 "$db" "PRAGMA foreign_key_check;
      SELECT (SELECT COUNT(*) FROM users), (SELECT COUNT(*) FROM workspaces),
             (SELECT COUNT(*) FROM memberships), (SELECT COUNT(*) FROM projects),
             (SELECT COUNT(*) FROM tasks);
      SELECT COUNT(*) FROM tasks WHERE due_date IS NOT NULL AND date(due_date) IS NULL;"
  done
)
```

Both databases print `50|5|50|50|200` followed by `0` unparseable dates. SQLite stores `due_date` as text here. `PRAGMA foreign_key_check` prints nothing when every reference points at an existing row.

## SeedKit 2.2.0

Save this as `seedkit.toml` in the temporary directory after `cd "$work"` and before running `seedkit generate`. It tells SeedKit to generate dates for the SQLite text column and distinct labels for projects.

```toml
[columns."tasks.due_date"]
semantic = "DateOnly"

[columns."projects.name"]
pattern = "Project {row:03}"
```

## After a migration

Add a required column to `tasks` in your copy of `schema.sql`, after `status`:

```sql
  priority TEXT NOT NULL CHECK (priority IN ('low', 'normal', 'high')),
```

Then rebuild both databases from the new schema:

- `rm faker.db && python seed.py` stops with `sqlite3.IntegrityError: NOT NULL constraint failed: tasks.priority` until the script is updated.
- `rm seedkit.db && sqlite3 seedkit.db < schema.sql`, then `seedkit check --db sqlite://seedkit.db` reports the new column. The same `seedkit generate` command as before fills it from its `CHECK` list.
