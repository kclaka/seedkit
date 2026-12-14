// Prisma 8 replaces the generator protocol with contracts. Resolve the
// current source in memory, then ask its SQL target to plan from empty.
// No connection, generated artifacts or migration directory are needed.
const path = require("node:path");
const [input, namespace] = process.argv.slice(1);
let problem = "Install the Prisma 8 CLI and matching ORM packages in this project.";

function check(ok, message) {
  if (!ok) {
    problem = message;
    throw Error();
  }
}

function scalar(codec) {
  const type = codec?.split("/").pop().split("@")[0];
  if (/^(?:tinyint|smallint|mediumint|integer|int|int[248]|bigint|serial)$/.test(type)) return "BigInt";
  if (/^(?:float[48]?|real|double|decimal|numeric)$/.test(type)) return "Float";
  if (/^(?:bool|boolean)$/.test(type)) return "Boolean";
  if (/^(?:text|varchar|char|uuid|enum|string)$/.test(type)) return "String";
  return type ?? "unknown";
}

function modelsFor(contract, ns) {
  const entries = contract.storage.namespaces[ns]?.entries;
  const definitions = contract.domain.namespaces[ns]?.models;
  check(entries?.table && definitions, "No models in the selected namespace. Check --schema.");
  const defaults = new Map();
  for (const {ref, onCreate, onUpdate} of contract.execution?.mutations?.defaults ?? []) {
    if (ref.namespace === ns) defaults.set(JSON.stringify([ref.entry,ref.field]), {onCreate,onUpdate});
  }
  const ids = {uuidv4: ["uuid",4], uuidv7: ["uuid",7], cuid: ["cuid",1], cuid2: ["cuid",2], ulid: ["ulid",null]};
  const models = Object.create(null);
  for (const [name, model] of Object.entries(definitions)) {
    const table = model.storage.table;
    const storage = entries.table[table];
    const fields = Object.create(null);
    models[name] = { table, fields, foreign_key_count: storage.foreignKeys.length };
    for (const [key, field] of Object.entries(model.fields)) {
      const column = model.storage.fields[key]?.column;
      if (!column) continue;
      const col = storage.columns[column];
      const values = entries.valueSet?.[col.valueSet?.entityName]?.values;
      const labels = values && Object.fromEntries(values.map(v => [v,v]));
      const mutation = defaults.get(JSON.stringify([table,column]));
      fields[key] = {
        column, type: scalar(col.codecId), list: field.many, labels,
        updated: mutation?.onUpdate?.id === "timestampNow", id: ids[mutation?.onCreate?.id],
      };
    }
    for (const [key, rel] of Object.entries(model.relations ?? {})) {
      check(rel.to.namespace === ns, "Cross-namespace Prisma 8 relations are unsupported.");
      if (!rel.on?.localFields) continue;
      const {localFields, targetFields} = rel.on;
      const target = definitions[rel.to.model];
      const columns = localFields.map(k => model.storage.fields[k].column);
      const owns = rel.cardinality === "N:1" || (rel.cardinality === "1:1" &&
        storage.foreignKeys.some(fk => fk.target.tableName === target.storage.table &&
          fk.source.columns.length === columns.length && fk.source.columns.every((c,i) => columns[i] === c)));
      const relation = owns ? name + "." + localFields.join(",") : rel.to.model + "." + targetFields.join(",");
      fields[key] = {column: key, type: rel.to.model, list: rel.cardinality === "1:N", relation,
        keys: owns ? localFields : [], references: owns ? targetFields : []};
    }
  }
  return models;
}

async function read() {
  const {createRequire} = require("node:module");
  const project = createRequire(path.resolve(input));
  const local = createRequire(project.resolve("prisma/package.json"));
  const { loadConfig } = local("@prisma/orm-toolchain/config-loader");
  const { loadContractSource } = local("@prisma/orm-toolchain/cli/control-api");
  const { createControlStack } = local("@prisma/orm-framework/components/control");
  problem = "Cannot load Prisma 8 configuration. Check prisma.config.ts, orm and required environment variables.";
  const legacy = input.endsWith(".prisma");
  const loaded = await loadConfig(path.resolve(legacy ? "prisma.config.ts" : input));
  check(loaded.ok, problem);
  const {config, diagnostics} = loaded.value;
  // After prisma init the config is valid but has no ORM descriptors yet.
  // Inspect structured diagnostics, never the project's source or error text.
  const missingOrm = !config.contract && ["target", "adapter", "family"].every(
    key => !config[key] && diagnostics.some(d => d.meta?.field === key)
  );
  check(!missingOrm, "No ORM configured. Run `npx prisma orm init` first.");
  check(!diagnostics.some(d => d.severity === "error"), problem);
  if (legacy) {
    check(config.contract.source.inputs.includes(path.resolve(input)),
      "This schema is not the configured Prisma 8 contract. Point [source] schema at prisma.config.ts.");
  }
  const provider = {postgres:"postgresql", mysql:"mysql", sqlite:"sqlite"}[config.target.id];
  check(provider, "Choose a PostgreSQL, MySQL or SQLite Prisma 8 contract.");
  problem = "Cannot read the Prisma 8 contract. Check it with prisma contract emit. Native .prisma files need the // use prisma-8 directive.";
  const source = await loadContractSource(config);
  check(source.ok, problem);
  const {contract} = source.value;
  check(contract.target === config.target.id && contract.domain?.namespaces && contract.storage?.namespaces,
    "Unsupported Prisma 8 contract. Check the target and ORM package versions.");
  // Do not overlook incoming application-only relations during reset.
  check(Object.keys(contract.domain.namespaces).length === 1,
    "SeedKit currently supports Prisma 8 contracts with a single namespace.");
  const ns = provider === "postgresql" ? namespace : config.target.defaultNamespaceId;
  const reserved = provider === "sqlite" ? ["prisma_signatures","prisma_config","prisma_ledger"] :
    provider === "mysql" ? ["_prisma_marker","_prisma_ledger"] : [];
  check(!(provider === "postgresql" && ns === "prisma") &&
    !Object.keys(contract.storage.namespaces[ns]?.entries.table ?? {}).some(t => reserved.includes(t.toLowerCase())),
    "Cannot seed Prisma 8 control tables.");
  const models = modelsFor(contract, ns);

  problem = "Cannot plan the Prisma 8 SQL schema. Check the contract and ORM package versions.";
  const {migrations} = config.target;
  const frameworkComponents = [config.target, config.adapter, ...(config.extensions ?? [])];
  const adapter = config.adapter.create(createControlStack(config));
  const result = migrations.createPlanner(adapter).plan({
    contract, schema: migrations.contractToSchema(null, frameworkComponents), frameworkComponents,
    policy: {allowedOperationClasses: ["additive"]}, fromContract: null, origin: {kind:"empty"},
    spaceId: "app", statements: [],
  });
  check(result.kind !== "failure", problem);
  const operations = await Promise.all(result.plan.operations);
  const sql = operations.flatMap(op => op.execute.map(step => {
    check(typeof step.sql === "string" && !step.params?.length, problem);
    return step.sql;
  })).join(";\n");
  const url = config.db?.connection;
  return {sql, metadata: {source:"prisma", provider, models, literal_url: typeof url === "string" ? url : undefined}};
}

// Project code can print connection strings. Return only our own diagnostics.
read().then(data => console.log("\n" + JSON.stringify(data))).catch(() => {
  console.log("\n" + JSON.stringify({error:problem}));
  process.exitCode = 1;
});
