---
og:description: &summary "A Faker seed script and SeedKit fill the same five related tables in SQLite. Compare the code you maintain, and what happens when a migration adds a column."
myst:
  html_meta:
    description: *summary
---

# SeedKit vs Faker scripts

Faker makes single values: a name, an email, a sentence. A seed script built on Faker also has to know every table, insert them in the right order, keep keys unique, and change with every migration. SeedKit reads all of that from the schema.

::::{container} compare-grid
:::{admonition} Choose SeedKit if
:class: verdict verdict-seedkit

- you seed several related tables
- the schema changes often
- every machine and CI run should get the same rows
:::

:::{admonition} Keep Faker if
:class: verdict

- you need values inside application code or a unit test
- rows must go through your app's logic, such as password hashing
- you only fill one or two tables
:::
::::

## At a glance

| | Faker script | SeedKit |
| --- | --- | --- |
| Tables and columns | You list them in code | Read from the database or a schema file |
| Insert order and foreign keys | You pass IDs from parent to child | Follows the foreign keys, including circular ones |
| Unique values | [`fake.unique`](https://faker.readthedocs.io/en/master/#unique-values) remembers values from this run, not rows already in the table | Reads unique columns and indexes |
| Allowed values | Copied from the schema into your script | Read from `CHECK` constraints and enums |
| After a migration | The script fails or goes stale | Rerun the same command; `seedkit check` lists what changed |
| Same rows next time | Same seed, same call order, and Faker [pinned to the patch version](https://faker.readthedocs.io/en/master/#seeding-the-generator) | Same seed, or replay the lock file |
| Your app's own logic | Yes, it's your code | No, rows are inserted directly |

## The same schema, both ways

The example is a small project tracker: users, workspaces, memberships, projects, and tasks. It has a unique email and slug, one membership per user and workspace, and two `CHECK` lists. Save it as `schema.sql` in an empty directory.

```{code-block} sql
:caption: schema.sql

CREATE TABLE users (
  id INTEGER PRIMARY KEY,
  email TEXT NOT NULL UNIQUE,
  name TEXT NOT NULL,
  created_at TEXT NOT NULL
);

CREATE TABLE workspaces (
  id INTEGER PRIMARY KEY,
  slug TEXT NOT NULL UNIQUE,
  owner_id INTEGER NOT NULL REFERENCES users(id)
);

CREATE TABLE memberships (
  user_id INTEGER NOT NULL REFERENCES users(id),
  workspace_id INTEGER NOT NULL REFERENCES workspaces(id),
  role TEXT NOT NULL CHECK (role IN ('admin', 'member', 'guest')),
  PRIMARY KEY (user_id, workspace_id)
);

CREATE TABLE projects (
  id INTEGER PRIMARY KEY,
  workspace_id INTEGER NOT NULL REFERENCES workspaces(id),
  name TEXT NOT NULL
);

CREATE TABLE tasks (
  id INTEGER PRIMARY KEY,
  project_id INTEGER NOT NULL REFERENCES projects(id),
  assignee_id INTEGER REFERENCES users(id),
  title TEXT NOT NULL,
  status TEXT NOT NULL CHECK (status IN ('todo', 'doing', 'done')),
  due_date DATE
);
```

Both versions below write 50 users, 5 workspaces, 50 memberships, 50 projects, and 200 tasks.

::::{container} compare-grid
:::{admonition} Faker script
:class: verdict

**57 lines of Python** that repeat the schema: every column, the insert order, the unique pairs, and both `CHECK` lists.
:::

:::{admonition} SeedKit
:class: verdict verdict-seedkit

**One command** and no configuration file. The schema is the only description.
:::
::::

### With Faker

Install Faker with `python -m pip install Faker`, then save and run this script with `python seed.py`.

```{code-block} python
:caption: seed.py

import sqlite3
from pathlib import Path
from faker import Faker

fake = Faker()
Faker.seed(42)

db = sqlite3.connect("faker.db")
db.execute("PRAGMA foreign_keys = ON")
db.executescript(Path("schema.sql").read_text())

user_ids = []
for _ in range(50):
    cur = db.execute(
        "INSERT INTO users (email, name, created_at) VALUES (?, ?, ?)",
        (fake.unique.email(), fake.name(), str(fake.date_time_this_year())),
    )
    user_ids.append(cur.lastrowid)

workspace_ids = []
for _ in range(5):
    cur = db.execute(
        "INSERT INTO workspaces (slug, owner_id) VALUES (?, ?)",
        (fake.unique.slug(), fake.random_element(user_ids)),
    )
    workspace_ids.append(cur.lastrowid)

# A user can join each workspace only once.
pairs = [(u, w) for u in user_ids for w in workspace_ids]
for user_id, workspace_id in fake.random.sample(pairs, 50):
    db.execute(
        "INSERT INTO memberships (user_id, workspace_id, role) VALUES (?, ?, ?)",
        (user_id, workspace_id, fake.random_element(["admin", "member", "guest"])),
    )

project_ids = []
for _ in range(50):
    cur = db.execute(
        "INSERT INTO projects (workspace_id, name) VALUES (?, ?)",
        (fake.random_element(workspace_ids), fake.catch_phrase()),
    )
    project_ids.append(cur.lastrowid)

for _ in range(200):
    db.execute(
        "INSERT INTO tasks (project_id, assignee_id, title, status, due_date)"
        " VALUES (?, ?, ?, ?, ?)",
        (
            fake.random_element(project_ids),
            fake.random_element(user_ids + [None]),
            fake.sentence(nb_words=4),
            fake.random_element(["todo", "doing", "done"]),
            str(fake.date_this_year()),
        ),
    )

db.commit()
```

### With SeedKit

[Install SeedKit](/start/installation.md), create the tables, and generate. `--table-rows` sets the counts that differ from `--rows`.

```sh
sqlite3 seedkit.db < schema.sql
seedkit generate --db sqlite://seedkit.db --rows 50 \
  --table-rows workspaces=5,tasks=200 --seed 42 --output direct
```

SeedKit fills the tables parents first, keeps every email, slug, and membership pair unique, and picks roles and statuses from the `CHECK` lists. Column names choose the kind of value, so `email` gets email addresses and `due_date` gets dates.

### Check both databases

Run this against `faker.db` and `seedkit.db` with `sqlite3 <file> < check.sql`.

```{code-block} sql
:caption: check.sql

PRAGMA foreign_key_check;
SELECT (SELECT COUNT(*) FROM users), (SELECT COUNT(*) FROM workspaces),
       (SELECT COUNT(*) FROM memberships), (SELECT COUNT(*) FROM projects),
       (SELECT COUNT(*) FROM tasks);
```

Both print `50|5|50|50|200`. `PRAGMA foreign_key_check` prints nothing, which means every reference points at an existing row.

## Then a migration adds a column

Tasks get a required priority. Add this line to `tasks` in `schema.sql`, after `status`:

```sql
  priority TEXT NOT NULL CHECK (priority IN ('low', 'normal', 'high')),
```

Rebuild both databases from the new schema and seed them again.

::::{container} compare-grid
:::{admonition} Faker script
:class: verdict

```text
$ rm faker.db && python seed.py
...
sqlite3.IntegrityError: NOT NULL constraint failed: tasks.priority
```

The script stops at the first task. Someone has to add the column to the `INSERT` and copy the new list into the script.
:::

:::{admonition} SeedKit
:class: verdict verdict-seedkit

```text
$ seedkit check --db sqlite://seedkit.db
Schema drift detected:
  + column: tasks.priority
  ~ tasks: check_added (...)
```

The same `generate` command as before fills `priority` from its `CHECK` list. No files change.
:::
::::

[`seedkit check`](/reference/cli/check.md) compares the database with the snapshot in [`seedkit.lock`](/guides/lock-files.md) and exits with `1` when they differ, so CI can flag a migration before the seed data goes stale. See [Continuous integration](/guides/ci.md).

## Using both

The tools fit together in a test suite. Seed the database with SeedKit, then use Faker inside a test to build the one input that test is about, such as a signup form with a long name. That input goes through your application code, and the rest of the data is already in place.
