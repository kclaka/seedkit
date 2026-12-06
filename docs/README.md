# SeedKit docs

The documentation site, built with [Sphinx](https://www.sphinx-doc.org/) and the Alabaster theme. Pages are [MyST Markdown](https://myst-parser.readthedocs.io/).

```sh
python3 -m venv .venv
.venv/bin/pip install -r docs/requirements.txt
.venv/bin/sphinx-build -W -b dirhtml docs docs/_build/html
python3 -m http.server -d docs/_build/html 8000   # http://localhost:8000
```

`-W` turns warnings into errors, so a broken link between pages, a missing heading anchor, or a code block that doesn't parse fails the build.

- Pages live in `start/`, `guides/`, and `reference/`. The table of contents is the `toctree` in `index.md`.
- Link between pages with root paths to the source file, such as `[Locales](/guides/locales.md)` or `/guides/column-generators.md#null-rate`. Sphinx checks them.
- The version shown comes from the workspace `Cargo.toml`.
- `_templates/` holds the footer credit, the sponsor sidebar block, and the page metadata (author, structured data). `_static/custom.css` has the few changes to Alabaster.
- `_static/og.png` is the preview card for shared links. Its source is `og/card.html`; regenerate it with a headless browser screenshot at 1200×630 (see the comment in that file).

## Deploying

`.github/workflows/docs.yml` builds the site on pull requests that touch `docs/` and deploys it to GitHub Pages from `main`. Enable it once under **Settings → Pages → Source: GitHub Actions**.

The site is served at `https://kclaka.github.io/seedkit/` until a custom domain is set up. Sphinx writes relative links, so the same build works at any path. To move to a domain:

1. Add a `CNAME` file containing the domain to `docs/_static/` and list it in `html_extra_path` in `conf.py`.
2. In the workflow, set `DOCS_SITE_URL` to `https://<domain>/`.
3. Point the domain's DNS at GitHub Pages and set it under **Settings → Pages**.
