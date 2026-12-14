//! Only a write or reset inspection opens the project database. The model
//! snapshot used by preview, check and replay stays independent of the catalog.
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{bail, ensure, Context, Result};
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

impl Models {
    fn configured_url(&self) -> Result<String> {
        if self.v7 {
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
        let url = if let Some(var) = &self.url_env {
            std::env::var(var)
                .with_context(|| format!("Set {var} for this Prisma datasource or specify --db"))?
        } else if let Some(file) = &self.sqlite_file {
            format!("file:{file}")
        } else {
            bail!("Use env() for the Prisma 6 datasource URL or specify --db.");
        };
        let base = if self.path.is_dir() {
            &self.path
        } else {
            self.path.parent().context("No schema directory")?
        };
        resolve_file(&url, base)
    }

    pub(in crate::commands) async fn target(
        &self,
        explicit: Option<&str>,
        schema: &DatabaseSchema,
        plan: &GenerationPlan,
    ) -> Result<(String, DatabaseSchema)> {
        let url = match explicit {
            Some(url) => resolve_file(url, Path::new("."))?,
            None => self.configured_url()?,
        };
        ensure!(
            database_type_from_url(&url).ok() == Some(schema.database_type),
            "Database URL does not match Prisma provider '{}'. Check your datasource or --db.",
            self.provider
        );
        if self.provider == "postgresql" {
            for (_, ns) in url::Url::parse(&url)?
                .query_pairs()
                .filter(|(key, _)| key == "schema")
            {
                ensure!(ns == self.namespace, "Prisma URL selects schema '{ns}', expected '{}'. Set --schema to match before writing.",self.namespace);
            }
        }
        let mut live = database::live(url, &self.namespace).await?;
        // Include unselected tables in reset safety checks. In relationMode =
        // prisma the database has no foreign keys of its own to protect them.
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
                !name.eq_ignore_ascii_case("_prisma_migrations"),
                "Cannot seed Prisma migration history"
            );
            let actual = live.schema.tables.get(name).with_context(|| {
                format!("Missing database table '{name}'. Apply Prisma migrations before seeding.")
            })?;
            validate(&schema.tables[name],actual).with_context(|| format!("Database table '{name}' differs from Prisma. Check the target and apply migrations before seeding."))?;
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
        .context("SQLite database does not exist. Run Prisma migrations first.")?;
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
