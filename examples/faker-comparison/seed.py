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
