use std::path::Path;

use anyhow::{Context, Result};
use seedkit_core::config::{read_config, SeedKitConfig};
use seedkit_core::schema::introspect::{database_type_from_url, SchemaIntrospector};
use seedkit_core::schema::types::{DatabaseSchema, DatabaseType};

use crate::args::{Dialect, SchemaSource};

/// Message for commands that need a live connection.
pub fn needs_database(action: &str) -> anyhow::Error {
    anyhow::anyhow!(
        "{action} writes to or reads from a database, so it can't be used with --schema-file"
    )
}

pub async fn introspect_configured(
    db: Option<&str>,
    namespace: Option<&str>,
    file: &SchemaSource,
) -> Result<Resolved> {
    let config = read_config(Path::new("."))?;
    introspect(db, namespace, config.as_ref(), file).await
}

pub(super) struct Resolved {
    pub db_url: String,
    pub schema: DatabaseSchema,
    pub orm: Option<super::orm::Models>,
}

/// Offline schema inputs do not open a connection to the target.
pub async fn introspect(
    db: Option<&str>,
    namespace: Option<&str>,
    config: Option<&SeedKitConfig>,
    file: &SchemaSource,
) -> Result<Resolved> {
    let namespace = namespace
        .or_else(|| config.and_then(|cfg| cfg.database.schema.as_deref()))
        .unwrap_or("public");
    if let Some(kind) = file.source_kind(config) {
        if db.is_some() {
            eprintln!("Warning: using {kind} models for schema input. --db is ignored for schema input and only sets the target for writes and reset inspection.");
        }
        let path = super::orm::source_path(
            kind,
            file.prisma_schema.as_deref(),
            file.drizzle_config.as_deref(),
            config,
        )?;
        let (schema, models) = super::orm::load(kind, path, namespace)?;
        return Ok(Resolved {
            db_url: String::new(),
            schema,
            orm: Some(models),
        });
    }
    if let (Some(path), Some(dialect)) = (&file.schema_file, file.dialect) {
        let sql = std::fs::read_to_string(path)
            .with_context(|| format!("Failed to read schema file {}", path.display()))?;
        let database_type = match dialect {
            Dialect::Postgres => DatabaseType::PostgreSQL,
            Dialect::Mysql => DatabaseType::MySQL,
            Dialect::Sqlite => DatabaseType::SQLite,
        };
        let name = path
            .file_stem()
            .map(|stem| stem.to_string_lossy().into_owned())
            .unwrap_or_else(|| "schema".into());
        let schema = seedkit_core::schema::ddl::parse_schema(&sql, database_type, &name, namespace)
            .with_context(|| format!("Reading {}", path.display()))?;
        return Ok(Resolved {
            db_url: String::new(),
            schema,
            orm: None,
        });
    }
    let db_url = resolve_db_url(db, config)?;
    live(db_url, namespace).await
}

/// The server a URL names, without its credentials, path or query.
fn server_address(db_url: &str) -> String {
    let rest = db_url.split_once("://").map_or(db_url, |(_, rest)| rest);
    let authority = rest.split(['/', '?', '#']).next().unwrap_or_default();
    let host = authority
        .rsplit_once('@')
        .map_or(authority, |(_, host)| host);
    if host.is_empty() {
        "the configured address".into()
    } else {
        host.into()
    }
}

/// Open one connection before building a pool. A pool retries a refused
/// connection until its 30-second acquire timeout, then reports only that
/// it timed out.
async fn probe<C: sqlx::Connection>(db_url: &str, server: &str) -> Result<()> {
    const WAIT: std::time::Duration = std::time::Duration::from_secs(15);
    let failed = || {
        format!(
            "Failed to connect to {server} at {}",
            server_address(db_url)
        )
    };
    match tokio::time::timeout(WAIT, C::connect(db_url)).await {
        Ok(Ok(connection)) => {
            // The pool opens its own connections.
            let _ = connection.close().await;
            Ok(())
        }
        Ok(Err(error)) => Err(error).with_context(failed),
        Err(_) => Err(anyhow::anyhow!(
            "{}: no answer within {} seconds. Check the host, the port and any firewall or VPN.",
            failed(),
            WAIT.as_secs()
        )),
    }
}

pub(super) async fn live(db_url: String, namespace: &str) -> Result<Resolved> {
    let schema = match database_type_from_url(&db_url)? {
        DatabaseType::PostgreSQL => {
            probe::<sqlx::PgConnection>(&db_url, "PostgreSQL").await?;
            let pool = sqlx::postgres::PgPoolOptions::new()
                .max_connections(5)
                .connect(&db_url)
                .await
                .context("Failed to connect to PostgreSQL")?;
            let introspector = seedkit_core::schema::postgres::PostgresIntrospector::with_schema(
                pool,
                namespace.to_owned(),
            );
            introspector.introspect().await?
        }
        DatabaseType::MySQL => {
            probe::<sqlx::MySqlConnection>(&db_url, "MySQL").await?;
            let pool = sqlx::mysql::MySqlPoolOptions::new()
                .max_connections(5)
                .connect(&db_url)
                .await
                .context("Failed to connect to MySQL")?;
            let db_name = extract_mysql_db_name(&db_url).unwrap_or("mysql".to_string());
            let introspector = seedkit_core::schema::mysql::MySqlIntrospector::new(pool, db_name);
            introspector.introspect().await?
        }
        DatabaseType::SQLite => {
            let pool = sqlx::sqlite::SqlitePoolOptions::new()
                .max_connections(1)
                .connect(&db_url)
                .await
                .context("Failed to connect to SQLite")?;
            let introspector = seedkit_core::schema::sqlite::SqliteIntrospector::new(pool);
            introspector.introspect().await?
        }
    };
    Ok(Resolved {
        db_url,
        schema,
        orm: None,
    })
}

pub(super) fn resolve_db_url(
    explicit: Option<&str>,
    config: Option<&seedkit_core::config::SeedKitConfig>,
) -> Result<String> {
    if let Some(url) = explicit {
        return Ok(url.to_string());
    }

    // Try environment variable
    if let Ok(url) = std::env::var("DATABASE_URL") {
        return Ok(url);
    }

    // Try .env file
    if dotenvy::dotenv().is_ok() {
        if let Ok(url) = std::env::var("DATABASE_URL") {
            return Ok(url);
        }
    }

    // Try seedkit.toml
    if let Some(cfg) = config {
        if let Some(ref url) = cfg.database.url {
            return Ok(url.clone());
        }
    }

    Err(seedkit_core::error::SeedKitError::NoDatabaseUrl.into())
}

fn extract_mysql_db_name(url: &str) -> Option<String> {
    // mysql://user:pass@host:port/database
    url.rsplit('/')
        .next()
        .map(|s| s.split('?').next().unwrap_or(s).to_string())
}
