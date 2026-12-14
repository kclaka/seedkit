// Build an edit plan for the selected project. Rust
// validates the fixture and asks for confirmation before writing any files.
const fs = require("node:fs");
const path = require("node:path");
const hook = "npx --no-install seedkit seed";

function addHook(text) {
  // Only edit a literal default export. Leave computed settings and spread
  // properties to the project owner instead of guessing the effective value.
  const root = /^export\s+default\s+(?:defineConfig\s*\(\s*)?\{/m.exec(text);
  if (!root || /\.\.\.|(?:\bseed|["']seed["'])\s*:/.test(text)) return;
  const matches = [...text.matchAll(/(?:^|[,{])\s*migrations\s*:\s*\{/gm)];
  if (matches.length > 1 || (!matches.length && /\bmigrations\b/.test(text))) return;
  const match = matches[0] ?? root;
  if (match.index < root.index) return;
  const i = match.index + match[0].length;
  const field = matches.length ? 'seed: "' + hook + '",' : 'migrations: { seed: "' + hook + '" },';
  const newline = text.includes("\r\n") ? "\r\n" : "\n";
  const prefix = text[i] === "\n" || text[i] === "\r" ? newline + (matches.length ? "    " : "  ") : " ";
  return text.slice(0,i) + prefix + field + text.slice(i);
}

async function setup() {
  const changes = [];
  const notes = [];
  const original = fs.readFileSync("package.json", "utf8");
  const pkg = JSON.parse(original);
  function savePackage() {
    const indent = original.match(/\n([ \t]+)"/)?.[1] || "  ";
    const text = JSON.stringify(pkg,null,indent).replace(/\n/g, original.includes("\r\n") ? "\r\n" : "\n") + (original.endsWith("\n") ? "\n" : "");
    changes.push({file:"package.json",before:original,text});
  }
  const prisma = process.argv[2] === "Prisma";
  const packagePath = prisma && require.resolve("prisma/package.json");
  const major = prisma ? Number(require(packagePath).version.split(".")[0]) : undefined;
  // Prisma 8 removed db seed. Use the project-local npm command as for Drizzle.
  if (!prisma || major === 8) {
    const seed = pkg.scripts?.["db:seed"];
    const integrated = seed == null || seed === "seedkit seed";
    if (seed == null) {
      pkg.scripts ??= {};
      pkg.scripts["db:seed"] = "seedkit seed";
      notes.push("Add db:seed to run seedkit seed");
      savePackage();
    } else if (!integrated) {
      notes.push("Kept your existing db:seed script. Use npx seedkit seed to run this fixture separately.");
    }
    const schema = process.argv[1] || "prisma.config.ts";
    console.log(JSON.stringify({schema,major,changes,notes,integrated}));
    return;
  }
  if (![5, 6, 7].includes(major)) throw Error("Unsupported Prisma version");
  const local = require("node:module").createRequire(packagePath);
  // Prisma 5 and early Prisma 6 keep their settings in package.json.
  let config = {};
  if (major === 7 || (major === 6 && fs.readdirSync(".").some(file => /^(prisma\.config\.|\.config$)/.test(file)))) {
    const result = await local("@prisma/config").loadConfigFromFile({});
    if (result.error) throw Error("Cannot load Prisma configuration");
    config = result.config;
  }
  const configPath = config.loadedFromFile && path.relative(process.cwd(), config.loadedFromFile);
  const schema = process.argv[1] || (config.schema && path.relative(process.cwd(), config.schema))
      || pkg.prisma?.schema || (fs.existsSync("prisma/schema.prisma") ? "prisma/schema.prisma" : "schema.prisma");
  const seed = config.migrations?.seed ?? pkg.prisma?.seed;
  let integrated = seed === hook;
  let modified = false;
  if (seed != null && !integrated) {
    notes.push("Kept your existing Prisma seed command. Use npx seedkit seed to run the fixture separately.");
  } else if (!integrated && (major === 7 || configPath)) {
    const file = configPath || "prisma.config.ts";
    if (path.dirname(file) !== ".") {
      notes.push('Kept ' + file + '. Set migrations.seed to "' + hook + '" in your Prisma configuration.');
    } else if (!configPath && !fs.existsSync(file)) {
      changes.push({file, text: [
        'import { existsSync } from "node:fs";',
        'if (existsSync(".env")) process.loadEnvFile();',
        'export default {',
        '  schema: ' + JSON.stringify(schema) + ',',
        '  datasource: { url: process.env.DATABASE_URL },',
        '  migrations: { seed: "' + hook + '" },',
        '};', ''
      ].join("\n")});
      integrated = true;
    } else {
      const before = fs.readFileSync(file,"utf8");
      const text = addHook(before);
      if (text) {
        changes.push({file,before,text});
        integrated = true;
      } else {
        notes.push('Kept ' + file + '. To integrate manually, set migrations.seed to "' + hook + '".');
      }
    }
  } else if (!integrated) {
    pkg.prisma ??= {};
    pkg.prisma.seed = hook;
    modified = integrated = true;
  }
  if (integrated && !seed) notes.push("Set Prisma seed command to " + hook);
  if (integrated && pkg.scripts?.["db:refresh"] == null) {
    pkg.scripts ??= {};
    pkg.scripts["db:refresh"] = major === 7 ? "prisma migrate reset && prisma db seed" : "prisma migrate reset";
    notes.push("Add db:refresh to rebuild a development database with " + pkg.scripts["db:refresh"]);
    modified = true;
  }
  if (modified) savePackage();
  console.log(JSON.stringify({schema,major,changes,notes,integrated}));
}
setup().catch(() => process.exit(1));
