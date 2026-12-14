# A Prisma fixture for a blog

Create one owner and two members. Each user gets four posts and each post gets two comments. The example uses a local SQLite file, Prisma 7 and Node.js 24.

From the repository root, build the CLI and install Prisma in the example directory.

```sh
cargo build -p seedkit
cd examples/prisma
npm install --no-save --no-package-lock prisma@7
```

Look at the fixture options and check the size before generating.

```sh
../../target/debug/seedkit introspect --from prisma
../../target/debug/seedkit plan --from prisma --root User --rows 3 --with posts=4,posts.comments=2
```

Write the fixture and load it into a fresh `demo.db`. The example's `prisma.config.ts` tells `prisma db seed` to execute `seed.sql`.

```sh
../../target/debug/seedkit generate --from prisma --root User --rows 3 \
  --with posts=4,posts.comments=2 \
  --pin email=owner@example.com --pin role=OWNER \
  --seed 42 --as-of 2025-01-01 --output seed.sql
npx prisma db push
npx prisma db seed
```

The schema maps `User.email` to `users.login`. The configuration gives everyone the member role except the first user, whose role is pinned. Check the result with the SQLite CLI.

```sh
sqlite3 demo.db 'SELECT login, role, COUNT(DISTINCT posts.id), COUNT(comments.id)
FROM users JOIN posts ON users.id = posts.author_id
JOIN comments ON posts.id = comments.post_id
GROUP BY users.id ORDER BY login;'
```

Expect three rows, each with 4 posts and 8 comments. Only `owner@example.com` should have the `owner` role.

Replay into a second file to check determinism. Loading the same SQL twice into a populated database would violate the primary keys.

```sh
../../target/debug/seedkit generate --from prisma --from-lock --output replay.sql
cmp seed.sql replay.sql
```
