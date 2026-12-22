<!-- Thanks for the pull request. CONTRIBUTING.md covers the setup and how to run the database tests. -->

## What changes and why

<!-- The problem this solves. Link the issue with "Closes #123" if there is one. -->

## How it was tested

<!-- New or changed tests, and which databases you ran them against. -->

## Checklist

- [ ] `cargo test`, `cargo fmt --all --check` and `cargo clippy --all-targets` pass
- [ ] A test fails without the change and passes with it
- [ ] If generated values change, lock files from released versions still replay the same rows (see `generator_version` in [Reproducible seed data](https://seedkit.org/guides/reproducible-seed-data/))
- [ ] Docs and `CHANGELOG.md` are updated for anything a user would notice
