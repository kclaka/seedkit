# Contributing to SeedKit

Thanks for your interest in contributing to SeedKit!

## Prerequisites

- [Rust](https://rustup.rs/) 1.91 or later (the `rust-version` in `Cargo.toml`)
- [Docker](https://docs.docker.com/get-docker/) (for integration tests)

## Development Setup

```bash
git clone https://github.com/kclaka/seedkit.git
cd seedkit
cargo build
cargo test
```

## Running Tests

### Unit Tests

```bash
cargo test
```

### Integration Tests (requires Docker)

```bash
docker-compose -f docker/docker-compose.test.yml up -d
cargo test --test '*'
docker-compose -f docker/docker-compose.test.yml down
```

### Prisma fixtures

CI uses Node.js 24 and a local Prisma install. To exercise the Prisma CLI and SQLite imports locally, run the following from the repository root.

```bash
export TEST_PRISMA_DIR="$(mktemp -d)"
npm install --prefix "$TEST_PRISMA_DIR" --no-fund --no-audit prisma@7.10.1
cargo test -p seedkit --test prisma
```

Without `TEST_PRISMA_DIR`, the CLI argument checks still run and the two tests that require Prisma skip their database work.

## Code Style

- Run `cargo fmt --all` before committing
- Run `cargo clippy --all-targets` and fix any warnings
- Write tests for new functionality (TDD preferred)
- Use `thiserror` for error types with actionable context (include table name, column name, row index)

## Project Structure

```
crates/
  seedkit-core/     # Library: schema, graph, classify, generate, output
  seedkit-cli/      # Binary: CLI commands (generate, introspect, preview, check, graph)
  seedkit-testutil/  # Shared test fixtures
```

## Where to Start

Issues labeled [`good first issue`](https://github.com/kclaka/seedkit/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22) are small and self-contained. New semantic types and locales are good first changes: the rules live in `crates/seedkit-core/src/classify/rules.rs` and the values in `crates/seedkit-core/src/generate/providers.rs`.

A change to the values SeedKit generates must not change what existing lock files replay. New rules belong to a new `generator_version`. [Reproducible seed data](https://seedkit.org/guides/reproducible-seed-data/) explains how the versions work, and `crates/seedkit-cli/tests/guarded_checks.rs` shows how a test pins a released version's output.

This project follows a [Code of Conduct](CODE_OF_CONDUCT.md).

## Pull Request Process

1. Fork the repo and create a feature branch
2. Write tests for your changes
3. Ensure `cargo test`, `cargo fmt --check`, and `cargo clippy --all-targets` pass
4. Open a PR with a clear description of what changed and why
