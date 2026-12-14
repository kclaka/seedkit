---
seo_title: "Install SeedKit with pip, npm, Cargo, or a binary"
myst:
  html_meta:
    description: "Install the SeedKit CLI with pip, npm, Cargo, or a prebuilt binary."
---

# Installation

SeedKit is a single native binary. Every method below installs the same `seedkit` command, so use whichever package manager your project already has.

::::{tab-set}
:sync-group: installer

:::{tab-item} npm
:sync: npm

```sh
npm install -g @seed-kit/cli
```

Or run it without installing:

```sh
npx @seed-kit/cli --help
```

npm installs only the binary for your platform. For [Drizzle](/guides/seed-drizzle.md) or [Prisma](/guides/seed-prisma.md) projects, install SeedKit locally with `npm install -D @seed-kit/cli` and run `npx seedkit init` from the project directory.
:::

:::{tab-item} pip
:sync: pip

```sh
pip install seedkit
```

To keep it out of your project's environment, use pipx:

```sh
pipx install seedkit
```

Wheels are published for Linux (x64 and ARM64), macOS (Intel and Apple silicon), and Windows (x64). No Rust toolchain is needed.
:::

:::{tab-item} Cargo
:sync: cargo

`cargo install` builds SeedKit from source, which needs Rust 1.91 or later.

```sh
cargo install seedkit
```

To build the latest code on `main` instead:

```sh
cargo install --git https://github.com/kclaka/seedkit seedkit
```

The library behind the CLI is published separately as [`seedkit-core`](https://crates.io/crates/seedkit-core).
:::

:::{tab-item} Binary
:sync: binary

Download the archive for your platform from [GitHub Releases](https://github.com/kclaka/seedkit/releases/latest):

| Platform | Archive |
| --- | --- |
| Linux x64 | `seedkit-x86_64-unknown-linux-musl.tar.gz` |
| Linux ARM64 | `seedkit-aarch64-unknown-linux-musl.tar.gz` |
| macOS Apple silicon | `seedkit-aarch64-apple-darwin.tar.gz` |
| macOS Intel | `seedkit-x86_64-apple-darwin.tar.gz` |
| Windows x64 | `seedkit-x86_64-pc-windows-msvc.zip` |

The Linux builds are statically linked, so they run on any distribution, including Alpine.

```sh
tar -xzf seedkit-aarch64-apple-darwin.tar.gz
sudo mv seedkit /usr/local/bin/
```
:::
::::

## From a clone

```sh
git clone https://github.com/kclaka/seedkit.git
cd seedkit
cargo install --path crates/seedkit-cli
```

## Check the install

```console
$ seedkit --version
seedkit 2.5.0
```

## Supported databases

SeedKit connects to PostgreSQL, MySQL, and SQLite with URLs like these:

```text
postgres://user:password@localhost:5432/myapp
mysql://user:password@localhost:3306/myapp
sqlite://app.db
```

No database running? SeedKit can also read a [schema file](/guides/generate-data-from-sql-schema.md) of `CREATE TABLE` statements.

Next, follow the [quick start](/start/quick-start.md).
