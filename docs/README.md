# SeedKit docs

The documentation site, built with [Starlight](https://starlight.astro.build).

```sh
cd docs
npm install
npm run dev          # http://localhost:4321
npm run build        # static site in dist/
npm run check-links  # after a build: every internal link and #anchor resolves
```

Pages are Markdown and MDX files in `src/content/docs/`. The sidebar is set in `astro.config.mjs`. Link between pages with root paths such as `/guides/locales/`; a small rehype plugin adds the base path when the site is served from a subdirectory.

## Deploying

`.github/workflows/docs.yml` builds the site on pull requests that touch `docs/` and deploys it to GitHub Pages from `main`. Enable it once under **Settings → Pages → Source: GitHub Actions**.

The site is served at `https://kclaka.github.io/seedkit/` until a custom domain is set up. To move to a domain:

1. Add the domain to `docs/public/CNAME`.
2. In the workflow, set `DOCS_SITE` to `https://<domain>` and `DOCS_BASE` to `/`.
3. Point the domain's DNS at GitHub Pages and set it under **Settings → Pages**.
