# SeedKit docs

The documentation site, built with [Sphinx](https://www.sphinx-doc.org/) and the [Furo](https://pradyunsg.me/furo/) theme. Pages are [MyST Markdown](https://myst-parser.readthedocs.io/).

```sh
python3 -m venv .venv
.venv/bin/pip install -r docs/requirements.txt
.venv/bin/sphinx-build -W -b dirhtml -d docs/_build/doctrees docs docs/_build/html
python3 -m http.server -d docs/_build/html 8000   # http://localhost:8000
```

`-W` turns warnings into errors, so a broken link between pages, a missing heading anchor, or a code block that doesn't parse fails the build.

- Pages live in `start/`, `guides/`, `compare/`, and `reference/`. The table of contents is the `toctree` in `index.md`.
- The directory build lists source pages in `sitemap.xml` and points to it from `robots.txt`. It also writes `llms.txt`, an index of the pages for AI assistants, and `llms-full.txt` with every page's Markdown, in sidebar order. Comparison pages link to the other tools' documentation so you can verify their behavior when updating examples.
- A page's URL comes from its file path, so name files after what people search for, such as `guides/seed-database-in-ci.md`. When you rename or move a page, add its old path to `_redirects`, with and without the trailing slash, so existing links keep working.
- Titles read "<heading> — SeedKit". To give search results a more descriptive title than the heading, set `seo_title` in the page's front matter; it replaces the whole `<title>`.
- Link between pages with root paths to the source file, such as `[Locales](/guides/localized-fake-data.md)` or `/guides/column-generators.md#null-rate`. Sphinx checks them.
- The version shown comes from the workspace `Cargo.toml`.
- `_templates/page.html` holds the page title rules, the footer credit and the page metadata (author, structured data). Furo doesn't support overriding `layout.html`. `_templates/sponsor.html` is the sidebar block. `_static/custom.css` has the few changes to Furo, using its color variables so they work in light and dark mode.
- Install commands use [sphinx-design](https://sphinx-design.readthedocs.io/) tabs with `:sync-group: installer`, so a reader's choice of npm, pip, Cargo or a binary carries across pages. Reuse the same `:sync:` keys for new install tabs.
- The announcement banner and the "Edit this page" links are set in `html_theme_options` in `conf.py`. Update the banner when a release changes what's new.
- `_static/og.png` is the preview card for shared links. Its source is `og/card.html`; regenerate it with a headless browser screenshot at 1200×630 (see the comment in that file).
- `seedkit.schema.json` is served at the site root for TOML editors. Update it when changing `seedkit.toml` options. Run `cargo test -p seedkit-core --test config_schema` to check the keys and completions against Rust. Run `.venv/bin/pip install jsonschema` and `.venv/bin/python docs/test_schema.py` to check the examples.

## Playground

`playground.md` runs SeedKit in the browser. `crates/seedkit-wasm` wraps the schema-file pipeline of `seedkit-core`, built without its `database` feature, and `_static/playground/playground.js` drives the page.

Cloudflare builds the site with Python only, so the compiled module is committed: `_static/playground/seedkit_wasm.js` and `seedkit_wasm_bg.wasm`. Rebuild and commit them when a release changes what the playground should show:

```sh
rustup target add wasm32-unknown-unknown
cargo install wasm-bindgen-cli --version <the wasm-bindgen version in Cargo.lock> --locked
./scripts/build-playground.sh
```

The page states that the command line gives the same rows for the same schema, seed and date. That holds while the committed module and the released binary are built from the same generator, so rebuild the module as part of each release. To check, generate SQL for an example in the page and with `seedkit generate --schema-file`, then compare the files below their header comment.

The examples in `playground.js` are chosen so the generated values read well. Check the Rows tab after changing one.

## Deploying

The site is served by Cloudflare Workers as static assets, configured in `wrangler.jsonc`: there is no Worker code. Paths like `/guides/configuration/` serve that page's `index.html`, `/guides/configuration` redirects to the trailing-slash URL, and missing paths get `404.html` with a 404 status. A build step in `conf.py` writes `404.html` and an `.assetsignore` that keeps Sphinx's build files out of the upload.

Cloudflare **Workers Builds** builds and deploys the site from `main`. The Worker is connected to this repository with these settings:

| Setting | Value |
| --- | --- |
| Worker name | `seedkit-docs` (must match `name` in `wrangler.jsonc`) |
| Production branch | `main` |
| Root directory | `docs` |
| Build command | `pip install -r requirements.txt && sphinx-build -W -b dirhtml -d _build/doctrees . _build/html` |
| Deploy command | `npx wrangler@4.166.0 deploy` |
| Build watch paths | include `docs/*` and `Cargo.toml` |
| Environment variable | `PYTHON_VERSION` = `3.13` |

`.github/workflows/docs.yml` runs the same build on pull requests that touch `docs/`, so a broken page fails the PR before it reaches `main`.

To try the Worker locally after a build:

```sh
cd docs && npx wrangler@4.166.0 dev
```

### The seedkit.org domain

`seedkit.org` is declared as a custom domain in `wrangler.jsonc`, so each deploy attaches it to the Worker; Cloudflare creates the DNS record and certificate. To serve `www.seedkit.org` too, add it to `routes` the same way and add a redirect rule to `https://seedkit.org`.

The site URL used in link previews and metadata is `https://seedkit.org/` (`site_url` in `conf.py`).
