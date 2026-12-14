// Read project modules once. Drizzle Kit owns SQL generation and the ORM
// supplies application links that are deliberately absent from migrations.
const fs = require("node:fs");
const path = require("node:path");
const [configPath, namespace] = process.argv.slice(1);
let problem = "Install drizzle-kit 0.31.11 and drizzle-orm 0.45.4 locally and use Node.js 22.14 or newer.";

function check(condition, message) {
  if (!condition) {
    problem = message;
    throw Error();
  }
}

function modules(patterns) {
  const exports = Object.create(null);
  const files = new Set();
  for (const pattern of [patterns].flat()) {
    check(typeof pattern === "string", "Set schema to a file, directory or glob in the Drizzle config.");
    const matches = fs.globSync(pattern, {exclude: ["**/node_modules/**"]});
    check(matches.length, "A Drizzle schema path did not match any files. Run from the project root.");
    for (const file of matches) {
      if (fs.statSync(file).isDirectory()) {
        for (const entry of fs.readdirSync(file)) files.add(path.resolve(file, entry));
      } else files.add(path.resolve(file));
    }
  }
  for (const file of [...files].sort()) {
    if (!/\.[cm]?[jt]s$/.test(file) || /\.d\.[cm]?ts$/.test(file)) continue;
    for (const [key, value] of Object.entries(require(file))) {
      check(!Object.hasOwn(exports, key) || value === exports[key],
        "Duplicate Drizzle export " + key + ". Use a single schema entry point with unique names.");
      exports[key] = value;
    }
  }
  return exports;
}

function modelsFor(orm, schema, snapshot, config) {
  const { tables, tableNamesMap } = orm.extractTablesRelationalConfig(schema, orm.createTableRelationsHelpers);
  const { CasingCache } = require("drizzle-orm/casing");
  const casing = new CasingCache(config.casing);
  const models = Object.create(null);
  const links = new Map();
  const types = { string: "String", number: "Float", boolean: "Boolean", bigint: "BigInt" };
  const pg = config.dialect === "postgresql";
  const byColumn = new Map();
  for (const [name, table] of Object.entries(tables)) {
    const qualified = orm.getTableUniqueName(schema[name]);
    check(tableNamesMap[qualified] === name, "Export each Drizzle table under just one name.");
    const fields = Object.create(null);
    const sql = snapshot.tables[pg ? qualified : table.dbName];
    models[name] = {
      table: table.dbName, schema: pg ? table.schema ?? "public" : undefined, fields,
      foreign_key_count: sql && Object.keys(sql.foreignKeys).length,
    };
    const keys = new Map();
    byColumn.set(name, keys);
    for (const [key, col] of Object.entries(table.columns)) {
      const column = casing.getColumnCasing(col);
      const labels = col.enumValues?.length ? Object.fromEntries(col.enumValues.map(v => [v,v])) : undefined;
      const integer = col.dataType === "number" && /^(?:tinyint|smallint|mediumint|int|integer|serial|bigint)\b/i.test(col.getSQLType());
      fields[key] = {
        column, type: integer ? "BigInt" : types[col.dataType] ?? col.dataType,
        list: col.dataType === "array", labels,
      };
      keys.set(column, key);
    }
  }

  // Index the owning side first. A relationName disambiguates multiple
  // paths between the same tables, e.g. author and reviewer.
  function add(child, parent, keys, references, name, alias) {
    check(models[child] && models[parent] && keys.length && keys.length === references.length
        && keys.every(k => k != null) && references.every(k => k != null),
      "Export both tables and all columns used in a Drizzle relationship.");
    check(models[child].schema === models[parent].schema, "Cross-schema Drizzle relationships are unsupported.");
    const pair = JSON.stringify([child,parent]);
    if (!links.has(pair)) links.set(pair, new Map());
    const edges = links.get(pair);
    const signature = JSON.stringify([keys, references]);
    if (edges.has(signature)) return;
    const relation = child + "." + (name ?? keys.join(","));
    const field = name ?? "$fk:" + signature + parent;
    const fields = models[child].fields;
    check(!Object.hasOwn(fields,field), "Drizzle relation conflicts with a column on " + child + "." + field);
    fields[field] = {column: field, type: parent, list: false, relation, keys, references};
    const key = keys.length === 1 && tables[child].columns[keys[0]];
    edges.set(signature, {child, parent, alias, relation, unique: key.primary || key.isUnique});
  }
  for (const [child, table] of Object.entries(tables)) {
    for (const [name, rel] of Object.entries(table.relations)) {
      if (!rel.config?.fields) continue;
      const parent = tableNamesMap[orm.getTableUniqueName(rel.referencedTable)];
      function property(table, col) {
        const key = byColumn.get(table)?.get(casing.getColumnCasing(col));
        return tables[table]?.columns[key] === col ? key : undefined;
      }
      add(child, parent, rel.config.fields.map(c => property(child, c)),
        rel.config.references.map(c => property(parent, c)), name, rel.relationName);
    }
  }
  // Tables with only .references() also get a fixture path when unambiguous.
  for (const table of Object.values(snapshot.tables)) {
    const child = tableNamesMap[(table.schema || "public") + "." + table.name];
    check(child, "Use named table exports from your Drizzle schema.");
    for (const fk of Object.values(table.foreignKeys)) {
      const parent = tableNamesMap[(fk.schemaTo || "public") + "." + fk.tableTo];
      add(child, parent, fk.columnsFrom.map(c => byColumn.get(child)?.get(c)),
        fk.columnsTo.map(c => byColumn.get(parent)?.get(c)));
    }
  }
  function inverse(edge, name, list) {
    const fields = models[edge.parent].fields;
    check(!Object.hasOwn(fields,name), "Duplicate Drizzle field " + edge.parent + "." + name);
    fields[name] = {column: name, type: edge.child, list, relation: edge.relation};
    edge.paired = true;
  }
  for (const [parent, table] of Object.entries(tables)) {
    for (const [name, rel] of Object.entries(table.relations)) {
      if (rel.config?.fields) continue;
      const child = tableNamesMap[orm.getTableUniqueName(rel.referencedTable)];
      const edges = links.get(JSON.stringify([child,parent]));
      const matches = [...(edges?.values() ?? [])].filter(edge => !rel.relationName || edge.alias === rel.relationName);
      check(matches.length === 1, "Cannot resolve " + parent + "." + name + ". Export its one() definition and use matching relationName values for multiple paths.");
      inverse(matches[0], name, orm.is(rel, orm.Many));
    }
  }
  for (const edges of links.values()) {
    const [edge] = edges.values();
    if (edges.size === 1 && !edge.paired && !Object.hasOwn(models[edge.parent].fields,edge.child)) {
      inverse(edge, edge.child, !edge.unique);
    }
  }
  return models;
}

async function read() {
  const kit = require("drizzle-kit/api");
  const orm = require("drizzle-orm");
  const local = require("node:module").createRequire(require.resolve("drizzle-kit/api"));
  local("tsx/cjs/api").register();
  check(fs.globSync, problem);
  problem = "Could not evaluate the Drizzle config. Check imports and required environment variables.";
  const mod = require(path.resolve(configPath));
  const config = mod.default ?? mod;
  const provider = config.dialect;
  const prefix = {postgresql: "", sqlite: "SQLite", mysql: "MySQL"}[provider];
  check(typeof prefix === "string", "Choose the postgresql, mysql or sqlite dialect.");
  check(config.tablesFilter == null,
    "Use a Drizzle config without tablesFilter and point schema at the tables to include.");
  check(!config.schemaFilter || [config.schemaFilter].flat().includes(namespace),
    "Select a schema from the Drizzle schemaFilter using --schema.");
  problem = "Could not load the Drizzle schema. Check the schema paths, imports and exports.";
  const schema = modules(config.schema);
  problem = "Drizzle Kit could not export this schema. Check the dialect and table definitions.";
  const generate = kit["generate" + prefix + "DrizzleJson"];
  const args = provider === "postgresql" ? [undefined, [namespace], config.casing] : [undefined, config.casing];
  const snapshot = await generate(schema, ...args);
  check(Object.keys(snapshot.tables).length, "No Drizzle tables found. Check schema exports, dialect and --schema.");
  const sql = await kit["generate" + prefix + "Migration"](await generate({}), snapshot);
  const models = modelsFor(orm, schema, snapshot, config);
  const metadata = {source: "drizzle", provider, models, migration_table: config.migrations?.table,
    literal_url: config.dbCredentials?.url};
  return {sql: sql.join("\n"), metadata};
}

// Never forward project exceptions. They can contain resolved credentials.
read().then(result => console.log("\n" + JSON.stringify(result))).catch(() => {
  console.log("\n" + JSON.stringify({error: problem}));
  process.exitCode = 1;
});
