---
seo_title: "Relational test fixtures from your schema — SeedKit"
myst:
  html_meta:
    description: "Describe a relational fixture, like two workspaces with members and projects, and generate it by name."
---

# Scenarios

Random rows are fine for load testing, but tests and demos usually need a shape: two workspaces, three members each, every task assigned to someone in its own workspace. A scenario describes that shape in `seedkit.toml`, and `--scenario` selects it.

```sh
seedkit preview --scenario workspace
seedkit generate --scenario workspace --output direct
```

## Counts per parent

```{code-block} toml
:caption: seedkit.toml

[scenarios.workspace.rows]
workspaces = 2

[scenarios.workspace.per_parent]
"members.workspace_id" = 3
"projects.workspace_id" = 2
"tasks.project_id" = 5
```

This creates 2 workspaces, 3 members and 2 projects in each, and 5 tasks in each project: 6 members, 4 projects, and 20 tasks in all.

- `rows` sets a table's total row count.
- `per_parent` sets how many child rows each parent gets, keyed by the child's foreign key column.

Scenario counts take precedence over `--rows`, `--table-rows`, and `[tables]` for the tables they size. Other tables keep their usual counts.

## Keeping references inside a parent

Without help, a task's `assignee_id` could point at a member of any workspace. A `scope` keeps it inside the task's own workspace:

```toml
[scenarios.workspace.scope."tasks.assignee_id"]
via = "project_id"             # follow the task to its project
parent_scope = "workspace_id"  # the project's workspace
target_scope = "workspace_id"  # must match the member's workspace
```

Both scope columns must reference the same table and key. If a workspace needs an assignee but has no eligible member, generation stops before writing anything.

`per_parent` and `scope` work with single-column foreign keys.

## Pinned records

Tests often need specific rows, like an admin account with a known username. `records` pins fields on the first rows of a table, in the order you list them:

```toml
[scenarios.accounts.rows]
users = 10

[[scenarios.accounts.records.users]]
username = "owner"
is_admin = true
quota = 25

[[scenarios.accounts.records.users]]
username = "paused-user"
status = "suspended"
```

The first two users get these values, and their other columns, along with the remaining eight users, are generated as usual. Records count toward the table's row total.

Use scalar fields and natural keys in records. Set relationships with `per_parent` and `scope` rather than writing foreign key values.

Strings, integers, booleans, and finite floats keep their type in SQL, JSON, and lock replay.

## Replay

The lock file stores the whole scenario definition, so `--from-lock` reproduces the fixture even after `seedkit.toml` changes.

Moving from Snaplet Seed? See how to [translate a `seed.ts` fixture into a scenario](/compare/snaplet-alternative.md) and replay it in CI.
