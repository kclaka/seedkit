// A private Prisma generator. Keep only model metadata absent from the SQL
// export. Never persist datasource URLs, environment values or literal defaults.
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
  const { provider, url } = datasources[0];
  return {
    provider, models,
    url_env: url?.fromEnvVar,
    sqlite_file: provider === "sqlite" && url?.value?.startsWith("file:") ? url.value.slice(5) : undefined,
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
