---
myst:
  html_meta:
    description: "Draw the foreign key dependency graph as Mermaid or Graphviz DOT."
---

# seedkit graph

```text
seedkit graph [OPTIONS]
```

Prints the tables and the foreign keys between them. An arrow points from a table to the table it references, labeled with the foreign key column.

```sh
seedkit graph > schema.mmd
seedkit graph --format dot | dot -Tsvg > schema.svg
```

## Mermaid

The default. Paste it into a Markdown file on GitHub or GitLab and it renders as a diagram.

```text
graph TD
    order_items[order_items]
    orders[orders]
    products[products]
    users[users]

    order_items -->|order_id| orders
    order_items -->|product_id| products
    orders -->|user_id| users
```

## DOT

For Graphviz:

```text
digraph dependencies {
    rankdir=TB;
    node [shape=box, style=rounded];

    "order_items" -> "orders" [label="order_id"];
    "order_items" -> "products" [label="product_id"];
    "orders" -> "users" [label="user_id"];
}
```

## Options

| Option | Meaning |
| --- | --- |
| `--db URL` | Database connection URL. Falls back to `DATABASE_URL`, `.env`, then `seedkit.toml`. |
| `--schema NAME` | PostgreSQL schema to read. Default: `public`. |
| `--from drizzle` | Run the local [Drizzle configuration and schema modules](/guides/seed-drizzle.md) to read tables and relations. Use trusted projects only. |
| `--drizzle-config PATH` | Custom Drizzle Kit config. Requires `--from drizzle`. |
| `--from prisma` | Read local [Prisma models](/guides/seed-prisma.md) without connecting to the database. |
| `--prisma-schema PATH` | Custom Prisma 5–7 schema file or directory, or config for the [Prisma 8 preview](/guides/seed-prisma.md#prisma-8-contracts). Requires `--from prisma`. |
| `--schema-file PATH` | Read a SQL file instead of connecting. |
| `--dialect DIALECT` | `postgres`, `mysql`, or `sqlite`. Required with `--schema-file`. |
| `--format FORMAT` | `mermaid` (default) or `dot`. |
