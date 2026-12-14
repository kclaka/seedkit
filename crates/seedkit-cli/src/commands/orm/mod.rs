//! Compile ORM schemas into the same physical model and generation plan as SQL.
mod fixture;
pub(super) mod init;
mod target;
pub(super) use fixture::selection;

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, ensure, Context, Result};
use seedkit_core::classify::rules::classify_column;
use seedkit_core::classify::semantic::SemanticType;
use seedkit_core::config::{ColumnConfig, SeedKitConfig, SourceKind};
use seedkit_core::schema::types::{
    ClientId, DatabaseSchema, DatabaseType, ForeignKey, ForeignKeyAction,
};
use serde::Deserialize;

#[derive(Deserialize)]
pub(super) struct Models {
    source: SourceKind,
    provider: String,
    migration_table: Option<String>,
    url_env: Option<String>,
    literal_url: Option<String>,
    #[serde(default)]
    proxy: bool,
    #[serde(skip)]
    path: PathBuf,
    #[serde(skip)]
    package: PathBuf,
    #[serde(skip)]
    prisma_major: u8,
    #[serde(skip)]
    namespace: String,
    /// Only the relationships added after parsing the DDL can be absent in SQL.
    #[serde(skip)]
    physical_fk_counts: BTreeMap<String, usize>,
    models: BTreeMap<String, Model>,
}

#[derive(Deserialize)]
struct Model {
    table: String,
    schema: Option<String>,
    primary: Option<String>,
    foreign_key_count: Option<usize>,
    fields: BTreeMap<String, Field>,
}

#[derive(Deserialize)]
struct Field {
    column: String,
    #[serde(rename = "type")]
    kind: String,
    list: bool,
    relation: Option<String>,
    #[serde(default)]
    keys: Vec<String>,
    #[serde(default)]
    references: Vec<String>,
    #[serde(default)]
    updated: bool,
    labels: Option<BTreeMap<String, String>>,
    id: Option<(String, Option<u8>)>,
}

impl Field {
    fn client_id(&self) -> Result<Option<ClientId>> {
        let Some((name, arg)) = &self.id else {
            return Ok(None);
        };
        Ok(Some(match (name.as_str(), arg) {
            ("uuid", None | Some(4)) => ClientId::Uuid,
            ("uuid", Some(7)) => ClientId::UuidV7,
            ("cuid", None | Some(1)) => ClientId::Cuid,
            ("cuid", Some(2)) => ClientId::Cuid2,
            ("ulid", _) => ClientId::Ulid,
            ("nanoid", length) => ClientId::Nanoid(length.unwrap_or(21)),
            _ => bail!("Unsupported Prisma default {name} on {}", self.column),
        }))
    }
}

fn collect_files(path: &Path, files: &mut Vec<PathBuf>) -> Result<()> {
    for entry in fs::read_dir(path)? {
        let entry = entry?;
        let kind = entry.file_type()?;
        if kind.is_dir() && entry.file_name() != "node_modules" && entry.file_name() != ".git" {
            collect_files(&entry.path(), files)?;
        } else if kind.is_file() && entry.path().extension().is_some_and(|e| e == "prisma") {
            files.push(entry.path());
        }
    }
    Ok(())
}

fn schema_text(path: &Path) -> Result<String> {
    let mut files = Vec::new();
    if path.is_dir() {
        collect_files(path, &mut files)?;
        files.sort();
        ensure!(!files.is_empty(), "No .prisma files in {}", path.display());
    } else {
        files.push(path.to_owned());
    }
    let mut schema = String::new();
    for file in files {
        schema.push_str(
            &fs::read_to_string(&file).with_context(|| format!("Reading {}", file.display()))?,
        );
        schema.push('\n');
    }
    ensure!(
        !schema.contains("seedkitMetadataProbe"),
        "Reserved Prisma generator name seedkitMetadataProbe"
    );
    schema
        .push_str("\ngenerator seedkitMetadataProbe {\n  provider = \"node ./metadata.cjs\"\n}\n");
    Ok(schema)
}

// Prisma 5–7 run on a private copy. Prisma 8 loads the configured contract.
fn prisma(path: Option<&Path>, namespace: &str) -> Result<(String, Models)> {
    let cwd = std::env::current_dir()?;
    let conventional = ["prisma/schema.prisma", "schema.prisma"]
        .into_iter()
        .map(Path::new)
        .find(|p| p.is_file());
    let absolute = cwd.join(path.or(conventional).unwrap_or(Path::new(".")));
    let package = absolute
        .ancestors()
        .chain(cwd.ancestors())
        .map(|dir| dir.join("node_modules/prisma"))
        .find(|dir| dir.join("package.json").is_file())
        .context(
            "Prisma CLI not found. Install prisma in this project with npm install -D prisma",
        )?;
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(package.join("package.json"))?)?;
    let version = manifest["version"]
        .as_str()
        .context("Missing Prisma CLI version")?;
    let major = version
        .split('.')
        .next()
        .and_then(|v| v.parse::<u8>().ok())
        .context("Invalid Prisma CLI version")?;
    let target = match major {
        8 => {
            let config = path.unwrap_or(Path::new("prisma.config.ts"));
            let label = format!("Prisma 8 (tested with 8.0.0-rc.43, found {version})");
            let (sql, mut models) =
                project_export(&label, include_str!("prisma8.cjs"), config, namespace)?;
            models.prisma_major = 8;
            return Ok((sql, models));
        }
        5 | 6 => "--to-schema-datamodel",
        7 => "--to-schema",
        _ => bail!(
            "Unsupported Prisma CLI {version}. Use Prisma 5–8 or export SQL with --schema-file"
        ),
    };
    let path = path
        .or(conventional)
        .context("No Prisma schema found. Run in your project or pass --prisma-schema PATH")?;
    let source = schema_text(path)?;
    let mut temp = tempfile::Builder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        temp.permissions(fs::Permissions::from_mode(0o700));
    }
    let temp = temp.prefix("seedkit-prisma-").tempdir()?;
    fs::write(temp.path().join("schema.prisma"), source)?;
    fs::write(
        temp.path().join("metadata.cjs"),
        include_str!("metadata.cjs"),
    )?;
    // Prisma 7's schema engine needs a datasource even for an empty-to-model
    // diff. The URL is never used by either of these datamodel-only commands.
    if target == "--to-schema" {
        fs::write(
            temp.path().join("prisma.config.ts"),
            "export default { datasource: { url: 'file:unused.db' } }",
        )?;
    }
    let run = |args: &[&str]| -> Result<Vec<u8>> {
        let out = Command::new("node")
            .arg(package.join("build/index.js"))
            .args(args)
            .current_dir(temp.path())
            .env("CHECKPOINT_DISABLE", "1")
            .env("PRISMA_GENERATE_SKIP_AUTOINSTALL", "true")
            .env_remove("DATABASE_URL")
            .env_remove("DEBUG")
            .output()
            .context("Running the local Prisma CLI requires Node.js on PATH")?;
        if !out.status.success() {
            // Schema diagnostics can include literal connection strings.
            let stderr = String::from_utf8_lossy(&out.stderr)
                .lines()
                .filter(|line| !line.contains("://"))
                .collect::<Vec<_>>()
                .join("\n");
            bail!(
                "Prisma {} failed for {}:\n{}",
                args[0],
                path.display(),
                stderr.trim()
            );
        }
        Ok(out.stdout)
    };
    run(&[
        "generate",
        "--schema",
        "schema.prisma",
        "--generator",
        "seedkitMetadataProbe",
    ])?;
    let mut models: Models = serde_json::from_slice(
        &fs::read(temp.path().join("metadata.json"))
            .context("Prisma did not return model metadata")?,
    )?;
    models.package = package.clone();
    models.path = cwd.join(path);
    models.prisma_major = major;
    let sql = String::from_utf8(run(&[
        "migrate",
        "diff",
        "--from-empty",
        target,
        "schema.prisma",
        "--script",
    ])?)?;
    ensure!(
        !sql.trim().is_empty(),
        "Prisma returned no SQL for {}",
        path.display()
    );
    Ok((sql, models))
}

fn drizzle_config() -> Option<&'static Path> {
    [
        "drizzle.config.ts",
        "drizzle.config.js",
        "drizzle.config.mts",
        "drizzle.config.mjs",
        "drizzle.config.cts",
        "drizzle.config.cjs",
    ]
    .into_iter()
    .map(Path::new)
    .find(|path| path.is_file())
}

pub(super) fn source_path<'a>(
    kind: SourceKind,
    prisma: Option<&'a Path>,
    drizzle: Option<&'a Path>,
    config: Option<&'a SeedKitConfig>,
) -> Result<Option<&'a Path>> {
    ensure!(
        prisma.is_none() || kind == SourceKind::Prisma,
        "--prisma-schema requires --from prisma"
    );
    ensure!(
        drizzle.is_none() || kind == SourceKind::Drizzle,
        "--drizzle-config requires --from drizzle"
    );
    let path = prisma.or(drizzle).or_else(|| {
        config?
            .source
            .as_ref()
            .filter(|s| s.from == kind)?
            .schema
            .as_deref()
    });
    if kind == SourceKind::Drizzle && path.is_none() {
        return Ok(drizzle_config());
    }
    Ok(path)
}

fn project_export(
    label: &str,
    script: &str,
    path: &Path,
    namespace: &str,
) -> Result<(String, Models)> {
    // stdout may also contain application logging. Only consume the final
    // record. Neither project diagnostics nor credentials go into errors.
    let out = Command::new("node")
        .args(["-e", script, "--"])
        .arg(path)
        .arg(namespace)
        .output()
        .with_context(|| format!("{label} requires Node.js on PATH"))?;
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum Export {
        Schema { sql: String, metadata: Box<Models> },
        Error { error: String },
    }
    let result = std::str::from_utf8(&out.stdout)
        .ok()
        .and_then(|output| output.lines().last())
        .and_then(|line| serde_json::from_str::<Export>(line).ok());
    match result {
        Some(Export::Schema { sql, metadata }) if out.status.success() => Ok((sql, *metadata)),
        Some(Export::Error { error }) => bail!("{label}: {error}"),
        _ => bail!(
            "Unable to read {}. Check Node.js and your local {label} packages.",
            path.display()
        ),
    }
}

pub(super) fn load(
    kind: SourceKind,
    path: Option<&Path>,
    namespace: &str,
) -> Result<(DatabaseSchema, Models)> {
    let (sql, mut models) = match kind {
        SourceKind::Prisma => prisma(path, namespace)?,
        SourceKind::Drizzle => project_export(
            "Drizzle",
            include_str!("drizzle.cjs"),
            path.context("No Drizzle config found. Pass --from drizzle --drizzle-config PATH")?,
            namespace,
        )?,
    };
    models.namespace = namespace.to_owned();
    let db = match models.provider.as_str() {
        "postgresql" => DatabaseType::PostgreSQL,
        "mysql" => DatabaseType::MySQL,
        "sqlite" => DatabaseType::SQLite,
        provider => {
            bail!(
                "Unsupported {} provider '{provider}'. Choose postgresql, mysql or sqlite",
                models.source
            )
        }
    };
    let mut schema = seedkit_core::schema::ddl::parse_schema(
        &sql,
        db,
        &kind.to_string().to_lowercase(),
        namespace,
    )
    .with_context(|| format!("Reading {kind} SQL"))?;
    models.physical_fk_counts = schema
        .tables
        .iter()
        .map(|(name, t)| (name.clone(), t.foreign_keys.len()))
        .collect();
    models.enrich(&mut schema, namespace)?;
    models.models.retain(|_, m| {
        m.schema.as_deref().is_none_or(|ns| ns == namespace) && schema.tables.contains_key(&m.table)
    });
    Ok((schema, models))
}

impl Model {
    fn columns(&self, names: &[String]) -> Result<Vec<String>> {
        names
            .iter()
            .map(|name| {
                self.fields
                    .get(name)
                    .map(|f| f.column.clone())
                    .with_context(|| format!("Missing field {}.{name}", self.table))
            })
            .collect()
    }
}

impl Models {
    fn implicit_joins(&self, schema: &mut DatabaseSchema, namespace: &str) -> Result<()> {
        // In relationMode = "prisma", even implicit many-to-many join
        // tables lack SQL foreign keys. Prisma assigns A and B by model name.
        for (name, model) in &self.models {
            for field in model.fields.values().filter(|f| f.list) {
                let Some(other) = self.models.get(&field.kind) else {
                    continue;
                };
                if !other
                    .fields
                    .values()
                    .any(|f| f.list && f.kind == *name && f.relation == field.relation)
                    || name > &field.kind
                {
                    continue;
                }
                let Some(relation) = &field.relation else {
                    continue;
                };
                let join = format!("_{relation}");
                if let Some(table) = schema.tables.get_mut(&join) {
                    for (key, parent) in [("A", model), ("B", other)] {
                        let primary = parent
                            .primary
                            .clone()
                            .context("Implicit relation requires a primary key")?;
                        add_reference(
                            table,
                            None,
                            vec![key.into()],
                            parent,
                            vec![primary],
                            namespace,
                        );
                    }
                }
            }
        }
        Ok(())
    }

    /// Keep application relationships even when there is no SQL constraint.
    fn enrich(&self, schema: &mut DatabaseSchema, namespace: &str) -> Result<()> {
        if self.source == SourceKind::Prisma && self.prisma_major < 8 {
            self.implicit_joins(schema, namespace)?;
        }
        for model in self.models.values() {
            if model.schema.as_deref().is_some_and(|ns| ns != namespace) {
                continue;
            }
            let table = schema.tables.get_mut(&model.table).with_context(|| {
                format!("{} SQL did not include table {}", self.source, model.table)
            })?;
            if let Some(expected) = model.foreign_key_count {
                ensure!(
                    expected == table.foreign_keys.len(),
                    "Could not read all {} foreign keys on {}",
                    self.source,
                    model.table
                );
            }
            for field in model.fields.values() {
                if field.relation.is_none() {
                    if let Some(column) = table.columns.get_mut(&field.column) {
                        column.client_id = field.client_id()?;
                        if let Some(labels) = &field.labels {
                            if !field.list && column.enum_values.is_none() {
                                column.enum_values = Some(labels.values().cloned().collect());
                            }
                        }
                    }
                    continue;
                }
                if field.keys.is_empty() {
                    continue;
                }
                let parent = self
                    .models
                    .get(&field.kind)
                    .context("Missing relation target")?;
                let source = model.columns(&field.keys)?;
                let target = parent.columns(&field.references)?;
                add_reference(
                    table,
                    field.relation.clone(),
                    source,
                    parent,
                    target,
                    namespace,
                );
            }
        }
        Ok(())
    }

    /// Save logical field hints as ordinary overrides so locks replay them.
    pub(super) fn apply_defaults(
        &self,
        schema: &DatabaseSchema,
        overrides: &mut BTreeMap<String, ColumnConfig>,
    ) {
        for (name, model) in &self.models {
            let table = &schema.tables[&model.table];
            for (field_name, field) in &model.fields {
                if field.relation.is_some() || field.id.is_some() {
                    continue;
                }
                let Some(column) = table.columns.get(&field.column) else {
                    continue;
                };
                let semantic = if field.updated {
                    SemanticType::UpdatedAt
                } else if field_name != &field.column || name != &model.table {
                    classify_column(
                        field_name,
                        &column.data_type,
                        name,
                        column.is_auto_increment,
                        false,
                        column.enum_values.as_deref(),
                    )
                } else {
                    continue;
                };
                if semantic != SemanticType::Unknown {
                    overrides
                        .entry(format!("{}.{}", model.table, field.column))
                        .or_insert_with(|| ColumnConfig {
                            semantic: Some(semantic),
                            ..Default::default()
                        });
                }
            }
        }
    }
}

fn add_reference(
    table: &mut seedkit_core::schema::types::Table,
    name: Option<String>,
    source: Vec<String>,
    parent: &Model,
    target: Vec<String>,
    namespace: &str,
) {
    if table.foreign_keys.iter().any(|fk| {
        fk.source_columns == source
            && fk.referenced_table == parent.table
            && fk.referenced_columns == target
    }) {
        return;
    }
    table.foreign_keys.push(ForeignKey {
        name,
        source_columns: source,
        referenced_schema: parent.schema.clone().filter(|ns| ns != namespace),
        referenced_table: parent.table.clone(),
        referenced_columns: target,
        on_delete: ForeignKeyAction::NoAction,
        on_update: ForeignKeyAction::NoAction,
        is_deferrable: false,
    });
}
