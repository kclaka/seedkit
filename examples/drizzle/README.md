# Seed a Drizzle project with SQLite

This example uses the development version of SeedKit. You need Rust, Node.js 22.14 or newer, npm and the `sqlite3` shell. Start at the repository root with a fresh copy of this example.

```sh
cargo build -p seedkit
export PATH="$PWD/target/debug:$PATH"
cd examples/drizzle
npm install
npx drizzle-kit export | sqlite3 local.db
seedkit init --dry-run
seedkit init
seedkit plan
npm run db:seed
```

Confirm the proposed edits when prompted. SeedKit adds a `db:seed` script and writes a starter fixture in `seedkit.toml`. You should get 3 accounts, 9 articles and 18 comments.

The TypeScript export `users` maps to `accounts` and its `email` property maps to `login`. The `articles` relation exists only in TypeScript. The link from comments to articles uses a database foreign key. Check both with one query.

```sh
sqlite3 -header -column local.db '
  SELECT u.login, count(DISTINCT a.id) AS articles, count(c.id) AS comments
  FROM accounts u
  JOIN articles a ON a.author_id = u.id
  JOIN comments c ON c.post_id = a.id
  GROUP BY u.id;'
```

Each account should have three articles and six comments. Try a different fixture without writing to the database.

```sh
seedkit preview --root users --rows 2 --with articles=4,articles.comments=2 \
  --pin email=owner@example.com
```

Run `seedkit reset --locked --dry-run` to inspect the saved fixture. In this disposable database, `seedkit reset --locked` deletes all rows in the three tables and inserts the saved fixture again after confirmation.
