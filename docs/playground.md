---
hide-toc: true
seo_title: &title "SeedKit playground — generate test data from CREATE TABLE in your browser"
og:title: *title
og:description: &summary "Paste CREATE TABLE statements and see related, constraint-safe rows for PostgreSQL, MySQL or SQLite. Runs in your browser. Nothing to install and nothing is uploaded."
myst:
  html_meta:
    description: *summary
---

# Playground

Paste `CREATE TABLE` statements and see the rows SeedKit generates for them. SeedKit runs in this page as WebAssembly, so your schema stays in your browser.

```{raw} html
<link rel="stylesheet" href="/_static/playground/playground.css">
<div class="pg" id="playground">
  <div class="pg-controls">
    <label>Example
      <select id="pg-example" aria-label="Load an example schema"></select>
    </label>
    <label>Database
      <select id="pg-dialect">
        <option value="postgres">PostgreSQL</option>
        <option value="mysql">MySQL</option>
        <option value="sqlite">SQLite</option>
      </select>
    </label>
    <label>Rows per table
      <input id="pg-rows" type="number" min="1" max="500" value="10" inputmode="numeric">
    </label>
    <label>Seed
      <input id="pg-seed" type="number" min="0" max="4294967295" value="42" inputmode="numeric">
    </label>
    <label>As of
      <input id="pg-asof" type="date">
    </label>
  </div>
  <label class="pg-schema-label" for="pg-schema">Schema</label>
  <textarea id="pg-schema" class="pg-schema" wrap="off" spellcheck="false" autocapitalize="off" autocomplete="off" rows="14"></textarea>
  <div class="pg-actions">
    <button type="button" id="pg-run" class="pg-primary">Generate</button>
    <button type="button" id="pg-share">Copy link</button>
    <span id="pg-status" class="pg-status" role="status" aria-live="polite">Loading SeedKit…</span>
  </div>
  <div id="pg-error" class="pg-error" role="alert" hidden></div>
  <div class="pg-tabs" role="tablist" aria-label="Generated data">
    <button type="button" role="tab" id="pg-tab-rows" aria-controls="pg-panel-rows" aria-selected="true">Rows</button>
    <button type="button" role="tab" id="pg-tab-sql" aria-controls="pg-panel-sql" aria-selected="false" tabindex="-1">SQL</button>
    <button type="button" role="tab" id="pg-tab-json" aria-controls="pg-panel-json" aria-selected="false" tabindex="-1">JSON</button>
    <button type="button" id="pg-copy" class="pg-copy" hidden>Copy</button>
  </div>
  <div id="pg-panel-rows" role="tabpanel" aria-labelledby="pg-tab-rows" class="pg-panel"></div>
  <div id="pg-panel-sql" role="tabpanel" aria-labelledby="pg-tab-sql" class="pg-panel" hidden><pre tabindex="0"></pre></div>
  <div id="pg-panel-json" role="tabpanel" aria-labelledby="pg-tab-json" class="pg-panel" hidden><pre tabindex="0"></pre></div>
  <noscript>The playground needs JavaScript and WebAssembly. The <a href="/start/quick-start/">quick start</a> shows the same thing on the command line.</noscript>
</div>
<script type="module" src="/_static/playground/playground.js"></script>
```

## Get the same rows on your machine

The seed and the date decide the rows. The command line tool gives the same ones for this schema:

```{raw} html
<div class="highlight-sh notranslate" id="pg-command"><div class="highlight"><pre>seedkit generate --schema-file schema.sql --dialect postgres --rows 10 --seed 42 --output seed.sql</pre></div></div>
```

[Install SeedKit](/start/installation.md) to point it at a real database with `--db`, insert the rows directly, and commit a [lock file](/guides/reproducible-seed-data.md) so teammates and CI replay them.

## What to try

- **Change a constraint.** Add a value to a `CHECK (status IN (...))` list, or tighten a range, and watch the column follow.
- **Break the order.** Make two tables reference each other. SeedKit inserts one side with a `NULL` and completes it with an `UPDATE`, which you can see in the SQL tab.
- **Rename a column.** `email`, `city`, `price_cents` and `created_at` each get values that fit the name. The [semantic types](/reference/semantic-types.md) page lists what SeedKit recognizes.
- **Follow a reference.** The Rows and JSON tabs show each table's `id`, numbered as an empty database assigns it, so you can see which customer an order belongs to. The SQL tab leaves those keys to the database. On the command line, `--include-keys` writes them into JSON and CSV exports.
- **Share it.** *Copy link* puts the schema and settings in the URL, so the link opens with the same rows.

The playground reads schemas the way [`--schema-file`](/guides/generate-data-from-sql-schema.md) does and generates up to 500 rows per table. Column settings from [`seedkit.toml`](/guides/configuration.md), [Prisma](/guides/seed-prisma.md) and [Drizzle](/guides/seed-drizzle.md) input, and live databases need the installed tool.
