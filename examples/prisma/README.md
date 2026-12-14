# Seed a Prisma blog

The `blog` fixture in [seedkit.toml](seedkit.toml) creates 3 users, 12 posts and 24 comments. The `small` fixture creates one user and one post. Both use the models in [schema.prisma](schema.prisma). The seed and reference date in `seedkit.toml` keep generated values and timestamps stable across fresh databases.

## Try the development build

Use Node.js 24 and Rust. From the repository root, build SeedKit and put the binary on your shell's path so Prisma can run it.

```sh
cargo build -p seedkit
export PATH="$PWD/target/debug:$PATH"
cd examples/prisma
npm install --no-package-lock
```

## Preview both fixtures

The example already includes the configuration and seed command. You can run these steps before creating a database.

```sh
seedkit plan
seedkit preview --fixture small
```

## Insert the blog

On a fresh checkout, create the local SQLite tables and insert the default fixture. The [Prisma configuration](prisma.config.ts) runs `seedkit seed` against `demo.db`.

```sh
npx prisma db push
npx prisma db seed
```

Check the result with the SQLite CLI. Prisma maps `User.email` to `users.login`. Every user should have 4 posts and 8 comments. Only `owner@example.com` should have the `owner` role.

```sh
sqlite3 demo.db 'SELECT login, role, COUNT(DISTINCT posts.id), COUNT(comments.id)
FROM users JOIN posts ON users.id = posts.author_id
JOIN comments ON posts.id = comments.post_id
GROUP BY users.id ORDER BY login;'
```

## Replay the same data

Check the schema and inspect the replacement before confirming. The last command clears all rows from the selected example tables and loads the saved fixture again.

```sh
seedkit check
seedkit reset --locked --dry-run
seedkit reset --locked
```

For a reviewable export, run `seedkit generate --locked --output seed.sql`. See the [Prisma guide](https://seedkit.org/guides/seed-prisma/) for npm installation and `npx seedkit init` in your own project.
