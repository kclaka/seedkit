// A private Prisma generator. Keep only model metadata absent from the SQL
// export. The working copy stays in the private temporary directory. Never
// copy a resolved environment secret into metadata or the schema snapshot.
const { createInterface } = require("node:readline");
const { writeFileSync } = require("node:fs");
const { join } = require("node:path");

function primaryColumn(model) {
  const id = model.fields.find(field => field.isId);
  return id?.dbName ?? id?.name;
}

function metadata({ datasources, dmmf: { datamodel } }) {
  const enums = new Map(datamodel.enums.map(e =>
    [e.name, Object.fromEntries(e.values.map(v => [v.name, v.dbName ?? v.name]))]
  ));
  const models = Object.fromEntries(datamodel.models.map(model => [
    model.name, {
      table: model.dbName ?? model.name,
      schema: model.schema,
      primary: primaryColumn(model),
      fields: Object.fromEntries(model.fields.map(f => [f.name, {
        column: f.dbName ?? f.name,
        type: f.type,
        list: f.isList,
        relation: f.relationName,
        keys: f.relationFromFields,
        references: f.relationToFields,
        updated: f.isUpdatedAt,
        labels: f.kind === "enum" ? enums.get(f.type) : undefined,
        id: ["uuid", "cuid", "ulid", "nanoid"].includes(f.default?.name)
          ? [f.default.name, f.default.args[0] ?? null] : undefined,
      }])),
    },
  ]));
  const { provider, url, directUrl } = datasources[0];
  const source = directUrl ?? url;
  const literal = source?.fromEnvVar ? undefined : source?.value;
  return {
    source: "prisma", provider, models,
    url_env: source?.fromEnvVar,
    // Retain the explicit direct connection or the local SQLite path. Normal
    // server URLs still require env() or an explicit --db.
    literal_url: directUrl || literal?.startsWith("file:") ? literal : undefined,
    proxy: literal?.startsWith("prisma+postgres:") || literal?.startsWith("prisma:"),
  };
}

createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (method === "generate") {
    writeFileSync(join(__dirname, "metadata.json"), JSON.stringify(metadata(params)));
  }
  const result = method === "getManifest" ? { manifest: { defaultOutput: "." } } : {};
  // Prisma's generator protocol uses stderr for JSON-RPC replies.
  console.error(JSON.stringify({ jsonrpc: "2.0", id, result }));
});
