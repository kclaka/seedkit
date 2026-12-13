# Seed a SQLite shop

This example creates 500 users and 500 orders. Every order references a user, has a status of `paid`, `pending` or `shipped`, and has a total between 5 and 999.

With [SeedKit](https://seedkit.org/start/installation/) 2.2 or later and the SQLite CLI installed, run this from the repository root. The subshell keeps the database, lock file and connection setting separate from your project.

```sh
(
  set -e
  work=$(mktemp -d)
  cp examples/sqlite/*.sql "$work/"
  cd "$work"
  export DATABASE_URL=sqlite://shop.db

  sqlite3 -echo shop.db < schema.sql
  seedkit plan --rows 500 --seed 42
  seedkit generate --rows 500 --seed 42 -o direct
  sqlite3 shop.db < orders.sql
  seedkit check
)
```

[The schema](schema.sql) defines the foreign key and checks. [The query](orders.sql) joins the first five orders to their customers. The final command compares the database schema with `seedkit.lock`.

## Record the demo

Run `vhs examples/sqlite/readme.tape` from the repository root with [VHS](https://github.com/charmbracelet/vhs) 2, FFmpeg and Fira Code installed. The [recording script](readme.tape) writes [demo.gif](demo.gif).
