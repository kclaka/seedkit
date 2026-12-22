use serde::{Deserialize, Serialize};
use std::collections::HashMap;

use crate::error::{Result, SeedKitError};
use crate::sample::mask::is_pii_column;
use crate::schema::types::{Column, DatabaseSchema, DatabaseType};

/// Statistical distribution profile extracted from production data.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DistributionProfile {
    pub table_name: String,
    pub row_count: u64,
    #[serde(serialize_with = "ordered_columns")]
    pub column_distributions: HashMap<String, ColumnDistribution>,
}

// Lock files fingerprint the JSON bytes. Keep the public HashMap API while
// serializing columns in stable order.
fn ordered_columns<S: serde::Serializer>(
    columns: &HashMap<String, ColumnDistribution>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    columns
        .iter()
        .collect::<std::collections::BTreeMap<_, _>>()
        .serialize(serializer)
}

impl DistributionProfile {
    pub(crate) fn validate(&self) -> Result<()> {
        for (column, dist) in &self.column_distributions {
            let valid = match dist {
                ColumnDistribution::Numeric {
                    min,
                    max,
                    mean,
                    stddev,
                } => {
                    min.is_finite()
                        && max.is_finite()
                        && mean.is_finite()
                        && stddev.is_finite()
                        && min <= max
                        && *stddev >= 0.0
                }
                ColumnDistribution::Ratio { ratio, .. } => ratio.is_finite() && *ratio >= 0.0,
                ColumnDistribution::Categorical { values } => {
                    let total: f64 = values.iter().map(|(_, w)| w).sum();
                    values.iter().all(|(_, w)| *w >= 0.) && total > 0. && total.is_finite()
                }
            };
            if !valid {
                return Err(SeedKitError::Config{message:format!("Invalid distribution for {}.{column}. Check min <= max, standard deviation, ratios and category weights.", self.table_name)});
            }
        }
        Ok(())
    }
}

/// Distribution information for a single column.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ColumnDistribution {
    /// Categorical distribution (enum-like values with frequencies).
    Categorical {
        values: Vec<(String, f64)>, // (value, frequency)
    },
    /// Numeric distribution.
    Numeric {
        min: f64,
        max: f64,
        mean: f64,
        stddev: f64,
    },
    /// Ratio to another table's row count.
    Ratio {
        related_table: String,
        ratio: f64, // e.g., 3.2 orders per user
    },
}

/// Options for controlling the sampling process.
#[derive(Debug, Clone)]
pub struct SampleOptions {
    /// Only sample these tables (None = all tables).
    pub tables: Option<Vec<String>>,
    /// Qualified free-text columns whose source labels may be recorded.
    pub allow_text: Vec<(String, String)>,
    /// Maximum number of distinct values to extract for categorical distributions.
    pub categorical_limit: usize,
    /// Minimum number of rows a table must have to be sampled.
    pub min_row_count: u64,
}

impl Default for SampleOptions {
    fn default() -> Self {
        Self {
            tables: None,
            allow_text: Vec::new(),
            categorical_limit: 50,
            min_row_count: 10,
        }
    }
}

impl SampleOptions {
    fn sample_labels(&self, table: &str, column: &Column) -> bool {
        !is_pii_column(&column.name)
            && (column.enum_values.is_some()
                || (column.data_type.is_string()
                    && self
                        .allow_text
                        .iter()
                        .any(|(t, c)| t == table && c == &column.name)))
    }

    fn validate(&self, schema: &DatabaseSchema) -> Result<()> {
        for (table, name) in &self.allow_text {
            let column = schema.tables.get(table).and_then(|t| t.columns.get(name));
            if !column.is_some_and(|c| self.sample_labels(table, c)) {
                return Err(SeedKitError::Config {
                    message: format!("Cannot sample labels for {table}.{name}: expected an existing text or enum column outside the PII mask"),
                });
            }
        }
        Ok(())
    }
}

/// Generate a SQL query to extract the row count for a table.
pub fn row_count_query(table: &str, db_type: DatabaseType) -> String {
    count_from(&quote_ident(table, db_type))
}

fn count_from(quoted: &str) -> String {
    format!("SELECT COUNT(*) AS cnt FROM {quoted}")
}

/// Generate a SQL query to extract categorical distribution (value frequencies).
///
/// Returns rows of (value, frequency) where frequency is a proportion (0.0–1.0).
pub fn categorical_query(table: &str, column: &str, db_type: DatabaseType, limit: usize) -> String {
    let table = quote_ident(table, db_type);
    categorical_from(
        &table,
        column,
        db_type,
        limit,
        &format!("(SELECT COUNT(*) FROM {table})"),
    )
}

fn categorical_from(
    table: &str,
    column: &str,
    db: DatabaseType,
    limit: usize,
    count: &str,
) -> String {
    let col = quote_ident(column, db);
    let (cast, n) = match db {
        DatabaseType::PostgreSQL => ("TEXT", "COUNT(*)::float8"),
        DatabaseType::MySQL => ("CHAR", "COUNT(*) * 1e0"),
        DatabaseType::SQLite => ("TEXT", "CAST(COUNT(*) AS REAL)"),
    };
    format!("SELECT CAST({col} AS {cast}) AS val, {n} / {count} AS freq FROM {table} WHERE {col} IS NOT NULL GROUP BY {col} ORDER BY freq DESC, val ASC LIMIT {limit}")
}

/// Generate a SQL query to extract numeric distribution (min, max, mean, stddev).
pub fn numeric_query(table: &str, column: &str, db_type: DatabaseType) -> String {
    numeric_from(&quote_ident(table, db_type), &[column], db_type)
}

// Four result columns per measurement. SQLite has no built-in STDDEV.
// Center each column at its mean before squaring to avoid catastrophic
// cancellation. Aggregate functions ignore NULLs independently per column.
fn numeric_from(table: &str, columns: &[&str], db: DatabaseType) -> String {
    let mut means = Vec::new();
    let expressions = columns.iter().enumerate().map(|(i, name)| {
        let col = quote_ident(name, db);
        match db {
            DatabaseType::PostgreSQL => format!(
                "MIN({col})::float8 AS min_val, MAX({col})::float8 AS max_val, AVG({col})::float8 AS mean_val, STDDEV_POP({col})::float8 AS stddev_val"
            ),
            DatabaseType::MySQL => format!(
                "MIN({col})*1e0 AS min_val, MAX({col})*1e0 AS max_val, AVG({col}*1e0) AS mean_val, STDDEV({col}*1e0) AS stddev_val"
            ),
            DatabaseType::SQLite => {
                means.push(format!("AVG({col}) AS m{i}"));
                let delta = format!("(s.{col}-means.m{i})");
                format!("CAST(MIN(s.{col}) AS REAL) AS min_val, CAST(MAX(s.{col}) AS REAL) AS max_val, MAX(means.m{i}) AS mean_val, AVG({delta}*{delta}) AS variance_val")
            }
        }
    }).collect::<Vec<_>>().join(", ");
    if means.is_empty() {
        format!("SELECT {expressions} FROM {table}")
    } else {
        format!(
            "SELECT {expressions} FROM {table} AS s CROSS JOIN (SELECT {} FROM {table}) AS means",
            means.join(", ")
        )
    }
}

/// Count the child rows per parent.
pub fn ratio_query(
    child_table: &str,
    fk_column: &str,
    parent_table: &str,
    db_type: DatabaseType,
) -> String {
    let qct = quote_ident(child_table, db_type);
    let qfk = quote_ident(fk_column, db_type);
    let qpt = quote_ident(parent_table, db_type);
    match db_type {
        DatabaseType::PostgreSQL => format!(
            "SELECT CASE WHEN (SELECT COUNT(*) FROM {pt}) = 0 THEN 0.0 \
             ELSE (SELECT COUNT(*) FROM {ct})::float / (SELECT COUNT(*) FROM {pt})::float \
             END AS ratio",
            ct = qct,
            pt = qpt,
        ),
        DatabaseType::MySQL => format!(
            "SELECT CASE WHEN (SELECT COUNT(*) FROM {pt}) = 0 THEN 0.0 \
             ELSE (SELECT COUNT(*) FROM {ct}) / (SELECT COUNT(*) FROM {pt}) \
             END AS ratio",
            ct = qct,
            pt = qpt,
        ),
        DatabaseType::SQLite => format!(
            "SELECT CASE WHEN (SELECT COUNT(*) FROM {pt}) = 0 THEN 0.0 \
             ELSE CAST((SELECT COUNT(*) FROM {ct}) AS REAL) / (SELECT COUNT(*) FROM {pt}) \
             END AS ratio",
            ct = qct,
            pt = qpt,
        ),
    }
    // fk_column is used for context but the ratio query itself is table-level
    .replace("__FK_COLUMN__", &qfk) // placeholder not used, but keep param for API consistency
}

#[cfg(feature = "database")]
/// Extract distribution profiles from a live database.
pub async fn extract_distributions(
    url: &str,
    schema: &DatabaseSchema,
    options: &SampleOptions,
) -> Result<Vec<DistributionProfile>> {
    use sqlx::{Connection, Row};
    options.validate(schema)?;
    sqlx::any::install_default_drivers();
    let mut conn = sqlx::AnyConnection::connect(url)
        .await
        .map_err(|e| sample_error("connection", e))?;
    let db = schema.database_type;
    let mut profiles = Vec::new();
    for (name, table) in &schema.tables {
        if options
            .tables
            .as_ref()
            .is_some_and(|only| !only.contains(name))
        {
            continue;
        }
        let quoted = schema.quoted_table(name);
        // Keep the reused denominator and aggregates on a single snapshot.
        if db == DatabaseType::MySQL {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                .execute(&mut conn)
                .await
                .map_err(|e| sample_error(name, e))?;
        }
        let mut tx = conn.begin().await.map_err(|e| sample_error(name, e))?;
        if db == DatabaseType::PostgreSQL {
            sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                .execute(&mut *tx)
                .await
                .map_err(|e| sample_error(name, e))?;
        }
        let count: i64 = sqlx::query_scalar(&count_from(&quoted))
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| sample_error(name, e))?;
        let row_count = count as u64;
        if row_count < options.min_row_count {
            tx.commit().await.map_err(|e| sample_error(name, e))?;
            continue;
        }
        let mut distributions = HashMap::new();
        let mut numeric = Vec::new();
        for (col, column) in &table.columns {
            if column.is_auto_increment || column.data_type.is_serial() {
                continue;
            }
            if column.data_type.is_numeric() {
                numeric.push(col.as_str());
            } else if options.sample_labels(name, column) && row_count > 0 {
                let sql = categorical_from(
                    &quoted,
                    col,
                    db,
                    options.categorical_limit,
                    &row_count.to_string(),
                );
                let values: Vec<(String, f64)> = sqlx::query_as(&sql)
                    .fetch_all(&mut *tx)
                    .await
                    .map_err(|e| sample_error(&format!("{name}.{col}"), e))?;
                if !values.is_empty() {
                    distributions.insert(col.clone(), ColumnDistribution::Categorical { values });
                }
            }
        }
        for group in numeric.chunks(32) {
            let sql = numeric_from(&quoted, group, db);
            let row = sqlx::query(&sql)
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| sample_error(&format!("{name}.{}", group.join(", ")), e))?;
            for (i, &column) in group.iter().enumerate() {
                let get = |pos: usize| {
                    row.try_get::<Option<f64>, _>(4 * i + pos)
                        .map_err(|e| sample_error(&format!("{name}.{column}"), e))
                };
                let Some(min) = get(0)? else { continue };
                let (Some(max), Some(mean), Some(deviation)) = (get(1)?, get(2)?, get(3)?) else {
                    return Err(SeedKitError::Other(format!(
                        "Incomplete numeric aggregates for {name}.{column}"
                    )));
                };
                let stddev = if db == DatabaseType::SQLite {
                    deviation.sqrt()
                } else {
                    deviation
                };
                distributions.insert(
                    column.to_owned(),
                    ColumnDistribution::Numeric {
                        min,
                        max,
                        mean,
                        stddev,
                    },
                );
            }
        }
        tx.commit().await.map_err(|e| sample_error(name, e))?;
        let profile = DistributionProfile {
            table_name: name.clone(),
            row_count,
            column_distributions: distributions,
        };
        profile.validate()?;
        profiles.push(profile);
    }
    profiles.sort_by(|a, b| a.table_name.cmp(&b.table_name));
    compute_ratio_distributions(&mut profiles, schema);
    Ok(profiles)
}

#[cfg(feature = "database")]
fn sample_error(target: &str, error: sqlx::Error) -> SeedKitError {
    // Server diagnostics may contain the very production values being masked.
    let reason = match &error {
        sqlx::Error::Database(e) => format!("database error {}", e.code().unwrap_or_default()),
        sqlx::Error::ColumnDecode { .. } | sqlx::Error::Decode(_) => {
            "unexpected aggregate type".into()
        }
        sqlx::Error::PoolTimedOut => "connection timeout".into(),
        _ => "query or connection failed".into(),
    };
    SeedKitError::Other(format!(
        "Could not sample {target} ({reason}). Check read permissions and column types."
    ))
}

/// Compute ratio distributions from FK relationships.
///
/// For each FK relationship, if both parent and child tables were sampled,
/// add a `Ratio` distribution to the child table's profile.
fn compute_ratio_distributions(profiles: &mut [DistributionProfile], schema: &DatabaseSchema) {
    // Build a lookup of table_name -> row_count from profiles
    let row_counts: HashMap<&str, u64> = profiles
        .iter()
        .map(|p| (p.table_name.as_str(), p.row_count))
        .collect();

    // Collect ratios to add (avoid borrowing profiles mutably while iterating)
    let mut ratios_to_add: Vec<(String, String, String, f64)> = Vec::new();

    for table_name in schema.tables.keys() {
        if let Some(table) = schema.tables.get(table_name) {
            for fk in table.local_foreign_keys() {
                if let (Some(&child_count), Some(&parent_count)) = (
                    row_counts.get(table_name.as_str()),
                    row_counts.get(fk.referenced_table.as_str()),
                ) {
                    if parent_count > 0 {
                        let ratio = child_count as f64 / parent_count as f64;
                        let col_name = fk.source_columns.first().cloned().unwrap_or_default();
                        ratios_to_add.push((
                            table_name.clone(),
                            col_name,
                            fk.referenced_table.clone(),
                            ratio,
                        ));
                    }
                }
            }
        }
    }

    for (table_name, col_name, ref_table, ratio) in ratios_to_add {
        if let Some(profile) = profiles.iter_mut().find(|p| p.table_name == table_name) {
            let key = format!("__ratio_{}", col_name);
            profile.column_distributions.insert(
                key,
                ColumnDistribution::Ratio {
                    related_table: ref_table,
                    ratio,
                },
            );
        }
    }
}

fn quote_ident(name: &str, db_type: DatabaseType) -> String {
    db_type.quote_identifier(name)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_categorical_query_postgres() {
        let sql = categorical_query("users", "status", DatabaseType::PostgreSQL, 50);
        assert!(sql.contains("CAST(\"status\" AS TEXT)"));
        assert!(sql.contains("::float"));
        assert!(sql.contains("LIMIT 50"));
        assert!(sql.contains("GROUP BY"));
    }

    #[test]
    fn test_categorical_query_mysql() {
        let sql = categorical_query("users", "status", DatabaseType::MySQL, 25);
        assert!(sql.contains("CAST(`status` AS CHAR)"));
        assert!(sql.contains("LIMIT 25"));
        assert!(sql.contains("`users`"));
    }

    #[test]
    fn test_categorical_query_sqlite() {
        let sql = categorical_query("users", "status", DatabaseType::SQLite, 50);
        assert!(sql.contains("CAST(\"status\" AS TEXT)"));
        assert!(sql.contains("CAST(COUNT(*) AS REAL)"));
    }

    #[test]
    fn test_numeric_query_postgres() {
        let sql = numeric_query("products", "price", DatabaseType::PostgreSQL);
        assert!(sql.contains("MIN(\"price\")"));
        assert!(sql.contains("STDDEV_POP"));
        assert!(sql.contains("::float8"));
    }

    #[test]
    fn test_numeric_query_mysql() {
        let sql = numeric_query("products", "price", DatabaseType::MySQL);
        assert!(sql.contains("MIN(`price`)"));
        assert!(sql.contains("STDDEV("));
        assert!(!sql.contains("STDDEV_POP"));
    }

    #[test]
    fn test_numeric_query_sqlite_population_variance() {
        let sql = numeric_query("products", "price", DatabaseType::SQLite);
        assert!(sql.contains("means.m0"));
        assert!(!sql.contains("- AVG("));
        assert!(!sql.contains("STDDEV"));
    }

    #[test]
    fn test_ratio_query_postgres() {
        let sql = ratio_query("orders", "user_id", "users", DatabaseType::PostgreSQL);
        assert!(sql.contains("\"orders\""));
        assert!(sql.contains("\"users\""));
        assert!(sql.contains("::float"));
    }

    #[test]
    fn test_row_count_query() {
        let sql = row_count_query("users", DatabaseType::PostgreSQL);
        assert_eq!(sql, "SELECT COUNT(*) AS cnt FROM \"users\"");
    }

    #[test]
    fn samples_declared_enums_without_text_opt_in() {
        let mut col = Column::new(
            "status".into(),
            crate::schema::types::DataType::Enum("state".into()),
            "state".into(),
        );
        col.enum_values = Some(vec!["open".into()]);
        assert!(SampleOptions::default().sample_labels("orders", &col));
        col.name = "email".into();
        assert!(!SampleOptions::default().sample_labels("orders", &col));
    }

    #[test]
    fn test_sample_options_default() {
        let opts = SampleOptions::default();
        assert_eq!(opts.categorical_limit, 50);
        assert_eq!(opts.min_row_count, 10);
        assert!(opts.tables.is_none());
    }

    #[test]
    fn test_distribution_profile_serde_round_trip() {
        let profile = DistributionProfile {
            table_name: "users".to_string(),
            row_count: 1000,
            column_distributions: {
                let mut m = HashMap::new();
                m.insert(
                    "status".to_string(),
                    ColumnDistribution::Categorical {
                        values: vec![("active".to_string(), 0.7), ("inactive".to_string(), 0.3)],
                    },
                );
                m.insert(
                    "age".to_string(),
                    ColumnDistribution::Numeric {
                        min: 18.0,
                        max: 90.0,
                        mean: 35.0,
                        stddev: 12.5,
                    },
                );
                m.insert(
                    "__ratio_user_id".to_string(),
                    ColumnDistribution::Ratio {
                        related_table: "orders".to_string(),
                        ratio: 3.2,
                    },
                );
                m
            },
        };

        let json = serde_json::to_string_pretty(&profile).unwrap();
        let restored: DistributionProfile = serde_json::from_str(&json).unwrap();
        assert_eq!(restored.table_name, "users");
        assert_eq!(restored.row_count, 1000);
        assert_eq!(restored.column_distributions.len(), 3);
    }
}
