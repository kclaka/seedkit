// The seedkit.org playground. SeedKit's schema-file pipeline runs here as
// WebAssembly (crates/seedkit-wasm); nothing is sent to a server.
import init, { generate, version } from "./seedkit_wasm.js";

const EXAMPLES = [
  {
    name: "Shop: customers, orders and line items",
    dialect: "postgres",
    ddl: `CREATE TABLE customers (
    id SERIAL PRIMARY KEY,
    email TEXT NOT NULL UNIQUE,
    first_name TEXT NOT NULL,
    last_name TEXT NOT NULL,
    city TEXT NOT NULL,
    state TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);

CREATE TABLE products (
    id SERIAL PRIMARY KEY,
    sku TEXT NOT NULL UNIQUE,
    name TEXT NOT NULL,
    color TEXT NOT NULL CHECK (color IN ('black', 'white', 'green')),
    price_cents INTEGER NOT NULL CHECK (price_cents BETWEEN 500 AND 20000),
    in_stock BOOLEAN NOT NULL
);

CREATE TABLE orders (
    id SERIAL PRIMARY KEY,
    customer_id INTEGER NOT NULL REFERENCES customers(id),
    status TEXT NOT NULL CHECK (status IN ('pending', 'paid', 'shipped')),
    placed_at TIMESTAMPTZ NOT NULL,
    shipped_at TIMESTAMPTZ,
    CHECK (shipped_at IS NULL OR placed_at < shipped_at)
);

CREATE TABLE order_items (
    order_id INTEGER NOT NULL REFERENCES orders(id),
    product_id INTEGER NOT NULL REFERENCES products(id),
    quantity INTEGER NOT NULL CHECK (quantity BETWEEN 1 AND 5),
    PRIMARY KEY (order_id, product_id)
);`,
  },
  {
    name: "Blog: posts and threaded comments",
    dialect: "postgres",
    ddl: `CREATE TABLE authors (
    id SERIAL PRIMARY KEY,
    username VARCHAR(30) NOT NULL UNIQUE,
    email TEXT NOT NULL UNIQUE,
    bio TEXT
);

CREATE TABLE posts (
    id SERIAL PRIMARY KEY,
    author_id INTEGER NOT NULL REFERENCES authors(id),
    title TEXT NOT NULL CHECK (char_length(title) >= 5),
    slug TEXT NOT NULL UNIQUE,
    body TEXT NOT NULL,
    published_at TIMESTAMPTZ
);

-- A reply points at another comment on the same table.
CREATE TABLE comments (
    id SERIAL PRIMARY KEY,
    post_id INTEGER NOT NULL REFERENCES posts(id),
    author_id INTEGER NOT NULL REFERENCES authors(id),
    parent_id INTEGER REFERENCES comments(id),
    body TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
);`,
  },
  {
    name: "Circular references: departments and their managers",
    dialect: "postgres",
    ddl: `-- Each employee belongs to a department, and each department has a
-- manager who is an employee. See the UPDATE statements in the SQL tab.
CREATE TABLE departments (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL,
    manager_id INTEGER
);

CREATE TABLE employees (
    id SERIAL PRIMARY KEY,
    department_id INTEGER NOT NULL REFERENCES departments(id),
    full_name TEXT NOT NULL,
    email TEXT NOT NULL UNIQUE,
    hired_on DATE NOT NULL,
    left_on DATE,
    CHECK (left_on IS NULL OR left_on >= hired_on)
);

ALTER TABLE departments
    ADD FOREIGN KEY (manager_id) REFERENCES employees(id);`,
  },
  {
    name: "MySQL: subscriptions with ENUM",
    dialect: "mysql",
    ddl: `CREATE TABLE accounts (
    id INT AUTO_INCREMENT PRIMARY KEY,
    company VARCHAR(80) NOT NULL,
    plan ENUM('free', 'team', 'enterprise') NOT NULL,
    seats SMALLINT UNSIGNED NOT NULL,
    founded YEAR NOT NULL,
    CHECK (seats BETWEEN 1 AND 250)
);

CREATE TABLE invoices (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    account_id INT NOT NULL,
    amount DECIMAL(8,2) NOT NULL,
    issued_on DATE NOT NULL,
    due_on DATE NOT NULL,
    paid TINYINT(1) NOT NULL DEFAULT 0,
    CHECK (amount > 0),
    CHECK (due_on >= issued_on),
    FOREIGN KEY (account_id) REFERENCES accounts(id)
);`,
  },
  {
    name: "SQLite: a to-do app",
    dialect: "sqlite",
    ddl: `CREATE TABLE projects (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    color TEXT CHECK (color IN ('red', 'green', 'blue'))
);

CREATE TABLE tasks (
    id INTEGER PRIMARY KEY,
    project_id INTEGER NOT NULL REFERENCES projects(id),
    title TEXT NOT NULL,
    priority INTEGER NOT NULL CHECK (priority BETWEEN 1 AND 3),
    done BOOLEAN NOT NULL DEFAULT 0,
    due_date TEXT,
    created_at TEXT NOT NULL
);`,
  },
];

// The most rows drawn per table. The SQL and JSON tabs hold all of them.
const SHOWN_ROWS = 100;
const $ = (id) => document.getElementById(id);
const el = {
  example: $("pg-example"),
  dialect: $("pg-dialect"),
  rows: $("pg-rows"),
  seed: $("pg-seed"),
  asOf: $("pg-asof"),
  schema: $("pg-schema"),
  run: $("pg-run"),
  share: $("pg-share"),
  status: $("pg-status"),
  error: $("pg-error"),
  copy: $("pg-copy"),
  // sphinx-copybutton gives the <pre> its own id, so look it up by its box.
  command: $("pg-command").querySelector("pre"),
};
const tabs = ["rows", "sql", "json"].map((name) => ({
  name,
  tab: $(`pg-tab-${name}`),
  panel: $(`pg-panel-${name}`),
}));
let output = null;

// --- Sharing: the schema and settings live in the URL fragment. -----------

const toBase64Url = (bytes) =>
  btoa(String.fromCharCode(...bytes))
    .replaceAll("+", "-")
    .replaceAll("/", "_")
    .replace(/=+$/, "");

const fromBase64Url = (text) =>
  Uint8Array.from(atob(text.replaceAll("-", "+").replaceAll("_", "/")), (c) =>
    c.charCodeAt(0),
  );

async function pipe(bytes, stream) {
  const piped = new Blob([bytes]).stream().pipeThrough(stream);
  return new Uint8Array(await new Response(piped).arrayBuffer());
}

// "z." marks a deflated schema and "u." a plain one, for browsers without
// CompressionStream.
async function encodeSchema(ddl) {
  const bytes = new TextEncoder().encode(ddl);
  if (typeof CompressionStream === "function") {
    return "z." + toBase64Url(await pipe(bytes, new CompressionStream("deflate-raw")));
  }
  return "u." + toBase64Url(bytes);
}

async function decodeSchema(text) {
  const bytes = fromBase64Url(text.slice(2));
  const plain = text.startsWith("z.")
    ? await pipe(bytes, new DecompressionStream("deflate-raw"))
    : bytes;
  return new TextDecoder().decode(plain);
}

async function link() {
  const state = new URLSearchParams({
    d: el.dialect.value,
    r: el.rows.value,
    s: el.seed.value,
    a: el.asOf.value,
    q: await encodeSchema(el.schema.value),
  });
  return `${location.origin}${location.pathname}#${state}`;
}

async function restore() {
  const state = new URLSearchParams(location.hash.slice(1));
  if (!state.has("q")) return false;
  try {
    el.schema.value = await decodeSchema(state.get("q"));
  } catch {
    return false;
  }
  if ([...el.dialect.options].some((o) => o.value === state.get("d"))) {
    el.dialect.value = state.get("d");
  }
  if (/^\d+$/.test(state.get("r") ?? "")) el.rows.value = state.get("r");
  if (/^\d+$/.test(state.get("s") ?? "")) el.seed.value = state.get("s");
  if (/^\d{4}-\d{2}-\d{2}$/.test(state.get("a") ?? "")) el.asOf.value = state.get("a");
  el.example.value = "";
  return true;
}

// --- Rendering. Every generated value goes in as text, never as HTML. -----

function cell(value) {
  const td = document.createElement("td");
  if (value === null) {
    td.textContent = "NULL";
    td.className = "pg-null";
  } else if (typeof value === "object") {
    td.textContent = JSON.stringify(value);
  } else {
    td.textContent = String(value);
    if (typeof value === "number") td.className = "pg-number";
  }
  td.title = td.textContent;
  return td;
}

function renderTable(name, rows, total) {
  const section = document.createElement("section");
  section.className = "pg-table";
  const heading = document.createElement("h3");
  heading.textContent = name + " ";
  const count = document.createElement("small");
  count.textContent = `${total} ${total === 1 ? "row" : "rows"}`;
  heading.append(count);
  section.append(heading);

  const columns = Object.keys(rows[0] ?? {});
  if (columns.length === 0) {
    const note = document.createElement("p");
    note.className = "pg-note";
    note.textContent = "Every column is filled in by the database.";
    section.append(note);
    return section;
  }
  const table = document.createElement("table");
  const head = table.createTHead().insertRow();
  for (const column of columns) {
    const th = document.createElement("th");
    th.scope = "col";
    th.textContent = column;
    head.append(th);
  }
  const body = table.createTBody();
  for (const row of rows.slice(0, SHOWN_ROWS)) {
    const tr = body.insertRow();
    for (const column of columns) tr.append(cell(row[column] ?? null));
  }
  const scroll = document.createElement("div");
  scroll.className = "pg-scroll";
  scroll.tabIndex = 0;
  scroll.setAttribute("role", "region");
  scroll.setAttribute("aria-label", `Rows generated for ${name}`);
  scroll.append(table);
  section.append(scroll);
  if (total > SHOWN_ROWS) {
    const note = document.createElement("p");
    note.className = "pg-note";
    note.textContent = `Showing the first ${SHOWN_ROWS}. The SQL and JSON tabs have all ${total}.`;
    section.append(note);
  }
  return section;
}

function render(result) {
  const data = JSON.parse(result.json);
  // Circular references start as NULL and are completed by UPDATE
  // statements. Show the rows as they end up.
  const updates = data._deferred_updates ?? [];
  for (const update of updates) {
    const row = data[update.table]?.[update.row_index];
    if (row) row[update.column] = update.value;
  }
  const panel = tabs[0].panel;
  panel.replaceChildren(
    ...result.tables.map((t) => renderTable(t.name, data[t.name] ?? [], t.rows)),
  );
  if (updates.length > 0) {
    const note = document.createElement("p");
    note.className = "pg-note";
    note.textContent = `${updates.length} circular references are filled in by UPDATE statements after the inserts. The SQL tab shows them.`;
    panel.prepend(note);
  }
  tabs[1].panel.querySelector("pre").textContent = result.sql;
  tabs[2].panel.querySelector("pre").textContent = result.json;
}

function showCommand() {
  const asOf = el.asOf.value ? ` --as-of ${el.asOf.value}` : "";
  el.command.textContent =
    `seedkit generate --schema-file schema.sql --dialect ${el.dialect.value} ` +
    `--rows ${el.rows.value || 10} --seed ${el.seed.value || 0}${asOf} --output seed.sql`;
}

function run() {
  showCommand();
  const started = performance.now();
  try {
    const result = JSON.parse(
      generate(
        el.schema.value,
        el.dialect.value,
        Number(el.rows.value),
        Number(el.seed.value),
        el.asOf.value,
      ),
    );
    output = result;
    render(result);
    el.error.hidden = true;
    const rows = result.tables.reduce((sum, t) => sum + t.rows, 0);
    const ms = Math.max(1, Math.round(performance.now() - started));
    el.status.textContent =
      `${rows.toLocaleString()} rows across ${result.tables.length} ` +
      `${result.tables.length === 1 ? "table" : "tables"} in ${ms} ms · SeedKit ${version()}`;
  } catch (error) {
    // A Rust panic surfaces as a RuntimeError without a useful message.
    const message =
      error instanceof WebAssembly.RuntimeError
        ? "SeedKit hit an internal error on this schema. Reload the page, and please report the schema at https://github.com/kclaka/seedkit/issues."
        : String(error.message ?? error);
    el.error.textContent = message;
    el.error.hidden = false;
    el.status.textContent = "No rows generated.";
  }
}

// --- Controls. -------------------------------------------------------------

function select(name, focus = false) {
  for (const t of tabs) {
    const on = t.name === name;
    t.tab.setAttribute("aria-selected", String(on));
    t.tab.tabIndex = on ? 0 : -1;
    t.panel.hidden = !on;
    if (on && focus) t.tab.focus();
  }
  el.copy.hidden = name === "rows";
  el.copy.dataset.tab = name;
}

async function copy(button, text, blocked = "Copy failed") {
  const label = button.dataset.label ?? (button.dataset.label = button.textContent);
  try {
    await navigator.clipboard.writeText(text);
    button.textContent = "Copied";
  } catch {
    button.textContent = blocked;
  }
  setTimeout(() => (button.textContent = label), 2000);
}

function loadExample(index) {
  const example = EXAMPLES[index];
  if (!example) return;
  el.schema.value = example.ddl;
  el.dialect.value = example.dialect;
}

let pending;
const soon = () => {
  clearTimeout(pending);
  pending = setTimeout(run, 350);
};

async function start() {
  const custom = new Option("Your own schema", "");
  custom.hidden = true;
  el.example.append(custom, ...EXAMPLES.map((e, i) => new Option(e.name, String(i))));
  el.asOf.value = new Date().toISOString().slice(0, 10);
  if (!(await restore())) {
    el.example.value = "0";
    loadExample(0);
  }
  showCommand();

  el.run.disabled = true;
  try {
    await init();
  } catch (error) {
    el.status.textContent = "";
    el.error.textContent = `SeedKit could not start in this browser: ${error.message ?? error}`;
    el.error.hidden = false;
    return;
  }
  el.run.disabled = false;
  run();

  el.run.addEventListener("click", run);
  el.schema.addEventListener("input", () => {
    el.example.value = "";
    soon();
  });
  for (const input of [el.dialect, el.rows, el.seed, el.asOf]) {
    input.addEventListener("input", soon);
  }
  el.example.addEventListener("change", () => {
    loadExample(Number(el.example.value));
    run();
  });
  el.share.addEventListener("click", async () => {
    const url = await link();
    // The address bar holds the link even when the clipboard is blocked.
    history.replaceState(null, "", url);
    copy(el.share, url, "Link is in the address bar");
  });
  el.copy.addEventListener("click", () => {
    if (output) copy(el.copy, output[el.copy.dataset.tab]);
  });
  // Ctrl or Cmd + Enter generates from inside the editor.
  el.schema.addEventListener("keydown", (event) => {
    if (event.key === "Enter" && (event.metaKey || event.ctrlKey)) {
      event.preventDefault();
      clearTimeout(pending);
      run();
    }
  });
  tabs.forEach((t, i) => {
    t.tab.addEventListener("click", () => select(t.name));
    t.tab.addEventListener("keydown", (event) => {
      const step = { ArrowRight: 1, ArrowLeft: -1 }[event.key];
      if (!step) return;
      event.preventDefault();
      select(tabs[(i + step + tabs.length) % tabs.length].name, true);
    });
  });
}

start();
