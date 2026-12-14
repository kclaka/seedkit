//! Only a write or reset inspection opens the project database. The model
//! snapshot used by preview, check and replay stays independent of the catalog.
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, ensure, Context, Result};
use seedkit_core::config::SourceKind;
use seedkit_core::generate::plan::GenerationPlan;
use seedkit_core::schema::introspect::database_type_from_url;
use seedkit_core::schema::types::{DataType, DatabaseSchema, Table};
use serde::Deserialize;

use super::Models;
use crate::commands::database;

#[derive(Deserialize)]
struct Datasource {
    path: Option<PathBuf>,
    url: Option<String>,
}

// Let the installed Prisma version load its own config (including env() and TS
// imports). Keep both the config object and any project diagnostics private.
const CONFIG: &str = r#"
const local = require('node:module').createRequire(process.argv[1]);
local('@prisma/config').loadConfigFromFile({}).then(result => {
  if (result.error) process.exit(1);
  const { loadedFromFile: path, datasource } = result.config;
  console.log(JSON.stringify({path, url: datasource?.url}));
}).catch(() => process.exit(1));
"#;

const DIRECT_URL_HELP: &str = "Prisma proxy URLs (prisma+postgres:// or prisma://) need a direct database connection. Use a direct PostgreSQL URL (postgresql://) with --db or configure the direct datasource.";

// The process environment and project .env have already been loaded. Resolve
// only the requested key without mutating the process or logging file contents.
fn schema_env(var: &str, base: &Path) -> Result<String> {
    if let Ok(value) = std::env::var(var) {
        return Ok(value);
    }
    let local = base.join(".env");
    let fallback = std::env::current_dir()?.join("prisma/.env");
    for path in std::iter::once(&local).chain((local != fallback).then_some(&fallback)) {
        if !path.try_exists()? {
            continue;
        }
        let invalid = || anyhow::anyhow!("Could not read {var} from {}", path.display());
        let entries = dotenvy::from_path_iter(path).map_err(|_| invalid())?;
        for entry in entries {
            let (key, value) = entry.map_err(|_| invalid())?;
            if key == var {
                return Ok(value);
            }
        }
    }
    bail!("Set {var} for this Prisma datasource in the environment or a project or schema .env file, or specify --db.")
}

impl Models {
    fn configured_url(&self) -> Result<String> {
        if self.prisma_major == 8 || self.source == SourceKind::Drizzle {
            let setting = if self.prisma_major == 8 {
                "orm.db.connection in prisma.config.ts"
            } else {
                "dbCredentials.url in the Drizzle config"
            };
            let url = self
                .literal_url
                .as_deref()
                .filter(|s| !s.is_empty())
                .with_context(|| {
                    format!("Set {setting} or specify --db with a direct connection URL.")
                })?;
            if self.provider == "sqlite" && !url.contains("://") && !url.starts_with("file:") {
                return resolve_file(&format!("file:{url}"), Path::new("."));
            }
            return resolve_file(url, Path::new("."));
        }
        if self.prisma_major == 7 {
            let out = Command::new("node")
                .args(["-e", CONFIG])
                .arg(self.package.join("package.json"))
                .output()?;
            ensure!(out.status.success(), "Could not load Prisma configuration. Check your datasource environment variables or specify --db.");
            let config: Datasource = serde_json::from_str(
                std::str::from_utf8(&out.stdout)?
                    .lines()
                    .last()
                    .unwrap_or_default(),
            )
            .context("Unable to resolve the Prisma datasource")?;
            let url = match (config.url, &config.path) {
                (Some(url), _) => url,
                (None, None) => std::env::var("DATABASE_URL").context("Set DATABASE_URL or configure the Prisma datasource")?,
                (None, Some(_)) => bail!("No datasource URL in Prisma configuration. Set datasource.url or specify --db."),
            };
            return resolve_file(
                &url,
                config
                    .path
                    .as_deref()
                    .and_then(Path::parent)
                    .unwrap_or(Path::new(".")),
            );
        }
        let base = if self.path.is_dir() {
            &self.path
        } else {
            self.path.parent().context("No schema directory")?
        };
        ensure!(!self.proxy, "{DIRECT_URL_HELP}");
        if let Some(var) = &self.url_env {
            return resolve_file(&schema_env(var, base)?, base);
        }
        let url = self
            .literal_url
            .as_deref()
            .context("Use env() for the schema datasource URL or specify --db.")?;
        resolve_file(url, base)
    }

    pub(in crate::commands) async fn target(
        &self,
        explicit: Option<&str>,
        schema: &DatabaseSchema,
        plan: &GenerationPlan,
    ) -> Result<(String, DatabaseSchema)> {
        let source = self.source;
        let url = match explicit {
            Some(url) => resolve_file(url, Path::new("."))?,
            None => self.configured_url()?,
        };
        ensure!(
            !url.starts_with("prisma+postgres:") && !url.starts_with("prisma:"),
            "{DIRECT_URL_HELP}"
        );
        ensure!(
            database_type_from_url(&url).ok() == Some(schema.database_type),
            "Database URL does not match {source} provider '{}'. Check your datasource or --db.",
            self.provider
        );
        if self.provider == "postgresql" {
            for (_, ns) in url::Url::parse(&url)?
                .query_pairs()
                .filter(|(key, _)| key == "schema")
            {
                ensure!(ns == self.namespace, "{source} URL selects schema '{ns}', expected '{}'. Set --schema to match before writing.",self.namespace);
            }
        }
        let mut live = database::live(url, &self.namespace).await?;
        // Include unselected tables in reset safety checks. The database
        // has no physical constraints to protect application-only relations.
        for (name, model) in &schema.tables {
            let Some(actual) = live.schema.tables.get_mut(name) else {
                continue;
            };
            for fk in model
                .foreign_keys
                .iter()
                .skip(self.physical_fk_counts[name])
            {
                if !has_fk(actual, fk) {
                    actual.foreign_keys.push(fk.clone());
                }
            }
        }
        for selected in &plan.table_plans {
            let name = &selected.table_name;
            ensure!(
                !name.eq_ignore_ascii_case("_prisma_migrations")
                    && !name.eq_ignore_ascii_case("__drizzle_migrations")
                    && !self
                        .migration_table
                        .as_ref()
                        .is_some_and(|t| t.eq_ignore_ascii_case(name)),
                "Cannot seed {source} migration history"
            );
            let actual = live.schema.tables.get(name).with_context(|| {
                format!(
                    "Missing database table '{name}'. Apply {source} migrations before seeding."
                )
            })?;
            validate(&schema.tables[name],actual).with_context(|| format!("Database table '{name}' differs from {source}. Check the target and apply migrations before seeding."))?;
        }
        Ok((live.db_url, live.schema))
    }
}

fn resolve_file(url: &str, base: &Path) -> Result<String> {
    let Some(path) = url.strip_prefix("file:") else {
        return Ok(url.to_owned());
    };
    ensure!(
        !path.contains(['?', '#', '%']) && !path.is_empty(),
        "Use a local SQLite file path or an explicit sqlite:// URL with --db"
    );
    let path = base
        .join(path)
        .canonicalize()
        .context("SQLite database does not exist. Run migrations first.")?;
    Ok(format!("sqlite://{}", path.display()))
}

fn validate(expected: &Table, live: &Table) -> Result<()> {
    let pk = |table: &Table| table.primary_key.as_ref().map(|key| key.columns.clone());
    ensure!(pk(expected) == pk(live), "Primary key mismatch");
    for (name, column) in &expected.columns {
        let actual = live
            .columns
            .get(name)
            .with_context(|| format!("Missing column '{name}'"))?;
        let compatible = column.data_type == actual.data_type
            || matches!(
                (&column.data_type, &actual.data_type),
                (DataType::Serial, DataType::Integer) | (DataType::BigSerial, DataType::BigInt)
            );
        ensure!(compatible && actual.is_generated == column.is_generated
            && actual.is_auto_increment == column.is_auto_increment && (!column.nullable || actual.nullable),
            "Incompatible column '{name}' (expected {}, found {}). Check type, nullability and identity.",column.data_type,actual.data_type);
    }
    for (name, column) in &live.columns {
        ensure!(
            expected.columns.contains_key(name)
                || column.nullable
                || column.has_default
                || column.is_generated
                || column.is_auto_increment,
            "Extra required column '{name}'"
        );
    }
    for (left, right) in [(expected, live), (live, expected)] {
        for fk in &left.foreign_keys {
            ensure!(
                has_fk(right, fk),
                "Foreign key mismatch on {}",
                fk.source_columns.join(", ")
            );
        }
    }
    Ok(())
}

fn has_fk(table: &Table, fk: &seedkit_core::schema::types::ForeignKey) -> bool {
    table.foreign_keys.iter().any(|other| {
        other.source_columns == fk.source_columns
            && other.referenced_table == fk.referenced_table
            && other.referenced_columns == fk.referenced_columns
            && other.referenced_schema == fk.referenced_schema
    })
}
