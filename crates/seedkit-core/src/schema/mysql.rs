use indexmap::IndexMap;
use sqlparser::dialect::MySqlDialect;
use sqlparser::tokenizer::{Token, Tokenizer};
use sqlx::mysql::MySqlPool;
use sqlx::Row;

use crate::error::{Result, SeedKitError};
use crate::schema::introspect::SchemaIntrospector;
use crate::schema::types::*;

pub struct MySqlIntrospector {
    pool: MySqlPool,
    database_name: String,
}

impl MySqlIntrospector {
    pub fn new(pool: MySqlPool, database_name: String) -> Self {
        Self {
            pool,
            database_name,
        }
    }

    async fn introspect_tables(&self) -> Result<IndexMap<String, Table>> {
        // CAST to CHAR for MySQL 8.4+ where information_schema returns VARBINARY
        let query = "SELECT CAST(table_name AS CHAR) AS table_name FROM information_schema.tables WHERE table_schema = ? AND table_type = 'BASE TABLE' ORDER BY table_name";
        let rows = sqlx::query(query)
            .bind(&self.database_name)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| SeedKitError::Introspection {
                query: "fetch tables".to_string(),
                source: e,
            })?;

        let mut tables = IndexMap::new();
        for row in rows {
            let name: String = row.get("table_name");
            tables.insert(name.clone(), Table::new(name));
        }
        Ok(tables)
    }

    async fn introspect_columns(&self, tables: &mut IndexMap<String, Table>) -> Result<()> {
        // CAST all columns for MySQL 8.4+ where information_schema returns VARBINARY
        let query = r#"
            SELECT
                CAST(table_name AS CHAR) AS table_name,
                CAST(column_name AS CHAR) AS column_name,
                CAST(data_type AS CHAR) AS data_type,
                CAST(column_type AS CHAR) AS column_type,
                CAST(is_nullable AS CHAR) AS is_nullable,
                CAST(column_default AS CHAR) AS column_default,
                CAST(VERSION() LIKE '%MariaDB%' AS SIGNED) AS is_mariadb,
                CAST(generation_expression AS CHAR) AS generation_expression,
                CAST(character_maximum_length AS SIGNED) AS character_maximum_length,
                CAST(numeric_precision AS SIGNED) AS numeric_precision,
                CAST(numeric_scale AS SIGNED) AS numeric_scale,
                CAST(ordinal_position AS SIGNED) AS ordinal_position,
                CAST(extra AS CHAR) AS extra,
                CAST(column_key AS CHAR) AS column_key
            FROM information_schema.columns
            WHERE table_schema = ?
            ORDER BY table_name, ordinal_position
        "#;

        let rows = sqlx::query(query)
            .bind(&self.database_name)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| SeedKitError::Introspection {
                query: "fetch columns".to_string(),
                source: e,
            })?;

        for row in rows {
            let table_name: String = row.get("table_name");
            let column_name: String = row.get("column_name");
            let data_type_str: String = row.get("data_type");
            let column_type: String = row.get("column_type");
            let is_nullable: String = row.get("is_nullable");
            let column_default: Option<String> = row.get("column_default");
            let max_length: Option<i64> = row.get("character_maximum_length");
            let numeric_precision: Option<i64> = row.get("numeric_precision");
            let numeric_scale: Option<i64> = row.get("numeric_scale");
            let ordinal_position: i64 = row.get("ordinal_position");
            let extra: String = row.get("extra");

            let (data_type, enum_values) = if data_type_str == "enum" || data_type_str == "set" {
                // Parse enum values from column_type like "enum('a','b','c')"
                let values = parse_mysql_enum_values(&column_type);
                (DataType::Enum(column_name.clone()), Some(values))
            } else {
                (DataType::from_raw(&data_type_str), None)
            };

            let is_auto = extra.contains("auto_increment");

            let mut column = Column::new(column_name.clone(), data_type, data_type_str);
            column.record_mysql_integer(&column_type);
            column.nullable = is_nullable == "YES";
            let maria = row.get::<i64, _>("is_mariadb") != 0;
            // MariaDB spells a missing nullable default as the unquoted text NULL.
            let default = column_default.filter(|s| !maria || s != "NULL");
            column.has_default = default.is_some();
            if let Some(expr) = row
                .get::<Option<String>, _>("generation_expression")
                .filter(|s| !s.is_empty())
            {
                column.record_expression(&normalize_expression(&expr));
            } else if let Some(value) = default {
                column.record_expression(&default_fingerprint_input(
                    &value,
                    &extra,
                    maria,
                    column.data_type.is_temporal(),
                ));
            }
            column.is_auto_increment = is_auto;
            column.is_generated =
                extra.contains("VIRTUAL GENERATED") || extra.contains("STORED GENERATED");
            column.max_length = max_length.map(|v| v as u32);
            column.numeric_precision = numeric_precision.map(|v| v as u32);
            column.numeric_scale = numeric_scale.map(|v| v as u32);
            column.ordinal_position = ordinal_position as u32;
            column.enum_values = enum_values;

            if let Some(table) = tables.get_mut(&table_name) {
                table.columns.insert(column_name, column);
            }
        }

        Ok(())
    }

    async fn introspect_checks(&self, tables: &mut IndexMap<String, Table>) -> Result<()> {
        let sql = "SELECT CAST(tc.table_name AS CHAR) AS tbl, CAST(tc.constraint_name AS CHAR) AS name, CAST(cc.check_clause AS CHAR) AS clause
            FROM information_schema.table_constraints tc
            JOIN information_schema.check_constraints cc USING (constraint_schema, constraint_name)
            WHERE tc.table_schema = ? AND tc.constraint_type = 'CHECK' AND tc.enforced = 'YES'
            ORDER BY tc.table_name, tc.constraint_name";
        let rows = match sqlx::query(sql)
            .bind(&self.database_name)
            .fetch_all(&self.pool)
            .await
        {
            Ok(rows) => rows,
            // Older MySQL versions accept CHECK syntax without enforcing it.
            Err(sqlx::Error::Database(e))
                if matches!(e.code().as_deref(), Some("42S02" | "42S22")) =>
            {
                return Ok(())
            }
            Err(source) => {
                return Err(SeedKitError::Introspection {
                    query: "fetch CHECK constraints".into(),
                    source,
                })
            }
        };
        // Keep every CHECK, including ones generation can't interpret, so a
        // change to any of them counts as schema drift.
        for row in rows {
            let clause: String = row.get("clause");
            if let Some(table) = tables.get_mut(&row.get::<String, _>("tbl")) {
                let (parsed, extended) = super::checks::mysql_check(&clause, &table.columns);
                table.check_constraints.push(CheckConstraint {
                    released: None,
                    extended,
                    name: row.get("name"),
                    parsed,
                    expression: clause,
                });
            }
        }
        Ok(())
    }

    async fn introspect_primary_keys(&self, tables: &mut IndexMap<String, Table>) -> Result<()> {
        let query = r#"
            SELECT
                CAST(tc.table_name AS CHAR) AS table_name,
                CAST(tc.constraint_name AS CHAR) AS constraint_name,
                CAST(kcu.column_name AS CHAR) AS column_name,
                kcu.ordinal_position
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
                ON tc.constraint_name = kcu.constraint_name
                AND tc.table_schema = kcu.table_schema
                AND tc.table_name = kcu.table_name
            WHERE tc.table_schema = ?
                AND tc.constraint_type = 'PRIMARY KEY'
            ORDER BY tc.table_name, kcu.ordinal_position
        "#;

        let rows = sqlx::query(query)
            .bind(&self.database_name)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| SeedKitError::Introspection {
                query: "fetch primary keys".to_string(),
                source: e,
            })?;

        let mut pk_map: IndexMap<String, (Option<String>, Vec<String>)> = IndexMap::new();
        for row in rows {
            let table_name: String = row.get("table_name");
            let constraint_name: String = row.get("constraint_name");
            let column_name: String = row.get("column_name");

            let entry = pk_map
                .entry(table_name)
                .or_insert_with(|| (Some(constraint_name), Vec::new()));
            entry.1.push(column_name);
        }

        for (table_name, (name, columns)) in pk_map {
            if let Some(table) = tables.get_mut(&table_name) {
                table.primary_key = Some(PrimaryKey { columns, name });
            }
        }

        Ok(())
    }

    async fn introspect_foreign_keys(&self, tables: &mut IndexMap<String, Table>) -> Result<()> {
        let query = r#"
            SELECT
                CAST(tc.table_name AS CHAR) AS table_name,
                CAST(tc.constraint_name AS CHAR) AS constraint_name,
                CAST(kcu.column_name AS CHAR) AS column_name,
                CAST(kcu.referenced_table_name AS CHAR) AS referenced_table_name,
                CAST(kcu.referenced_column_name AS CHAR) AS referenced_column_name,
                CAST(rc.delete_rule AS CHAR) AS delete_rule,
                CAST(rc.update_rule AS CHAR) AS update_rule
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
                ON tc.constraint_name = kcu.constraint_name
                AND tc.table_schema = kcu.table_schema
                AND tc.table_name = kcu.table_name
            JOIN information_schema.referential_constraints rc
                ON tc.constraint_name = rc.constraint_name
                AND tc.table_schema = rc.constraint_schema
            WHERE tc.table_schema = ?
                AND tc.constraint_type = 'FOREIGN KEY'
            ORDER BY tc.table_name, tc.constraint_name, kcu.ordinal_position
        "#;

        let rows = sqlx::query(query)
            .bind(&self.database_name)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| SeedKitError::Introspection {
                query: "fetch foreign keys".to_string(),
                source: e,
            })?;

        let mut fk_map: IndexMap<(String, String), ForeignKey> = IndexMap::new();
        for row in rows {
            let table_name: String = row.get("table_name");
            let constraint_name: String = row.get("constraint_name");
            let column_name: String = row.get("column_name");
            let ref_table: String = row.get("referenced_table_name");
            let ref_column: String = row.get("referenced_column_name");
            let delete_rule: String = row.get("delete_rule");
            let update_rule: String = row.get("update_rule");

            let key = (table_name, constraint_name.clone());
            let entry = fk_map.entry(key).or_insert_with(|| ForeignKey {
                name: Some(constraint_name),
                source_columns: Vec::new(),
                referenced_schema: None,
                referenced_table: ref_table,
                referenced_columns: Vec::new(),
                on_delete: ForeignKeyAction::parse_action(&delete_rule),
                on_update: ForeignKeyAction::parse_action(&update_rule),
                is_deferrable: false, // MySQL doesn't support deferred constraints
            });
            entry.source_columns.push(column_name);
            entry.referenced_columns.push(ref_column);
        }

        for ((table_name, _), fk) in fk_map {
            if let Some(table) = tables.get_mut(&table_name) {
                table.foreign_keys.push(fk);
            }
        }

        Ok(())
    }

    async fn introspect_unique_constraints(
        &self,
        tables: &mut IndexMap<String, Table>,
    ) -> Result<()> {
        let query = r#"
            SELECT
                CAST(tc.table_name AS CHAR) AS table_name,
                CAST(tc.constraint_name AS CHAR) AS constraint_name,
                CAST(kcu.column_name AS CHAR) AS column_name,
                kcu.ordinal_position
            FROM information_schema.table_constraints tc
            JOIN information_schema.key_column_usage kcu
                ON tc.constraint_name = kcu.constraint_name
                AND tc.table_schema = kcu.table_schema
                AND tc.table_name = kcu.table_name
            WHERE tc.table_schema = ?
                AND tc.constraint_type = 'UNIQUE'
            ORDER BY tc.table_name, tc.constraint_name, kcu.ordinal_position
        "#;

        let rows = sqlx::query(query)
            .bind(&self.database_name)
            .fetch_all(&self.pool)
            .await
            .map_err(|e| SeedKitError::Introspection {
                query: "fetch unique constraints".to_string(),
                source: e,
            })?;

        let mut uc_map: IndexMap<(String, String), Vec<String>> = IndexMap::new();
        for row in rows {
            let table_name: String = row.get("table_name");
            let constraint_name: String = row.get("constraint_name");
            let column_name: String = row.get("column_name");

            uc_map
                .entry((table_name, constraint_name))
                .or_default()
                .push(column_name);
        }

        for ((table_name, constraint_name), columns) in uc_map {
            if let Some(table) = tables.get_mut(&table_name) {
                table.unique_constraints.push(UniqueConstraint {
                    predicate: None,
                    name: Some(constraint_name),
                    columns,
                });
            }
        }

        Ok(())
    }
}

impl SchemaIntrospector for MySqlIntrospector {
    async fn introspect(&self) -> Result<DatabaseSchema> {
        let mut schema = DatabaseSchema::new(DatabaseType::MySQL, self.database_name.clone());

        schema.tables = self.introspect_tables().await?;
        self.introspect_columns(&mut schema.tables).await?;
        self.introspect_primary_keys(&mut schema.tables).await?;
        self.introspect_foreign_keys(&mut schema.tables).await?;
        self.introspect_unique_constraints(&mut schema.tables)
            .await?;

        self.introspect_checks(&mut schema.tables).await?;
        // MySQL column names are case-insensitive.
        super::resolve_names_ignoring_case(&mut schema);
        Ok(schema)
    }
}

/// Parse MySQL enum values from column_type string like "enum('a','b','c')"
///
/// MySQL writes each label as a string literal: an apostrophe is doubled and
/// a backslash escaped. Its own tokenizer reads them back, so a label may
/// hold a comma, a parenthesis or a quote.
fn parse_mysql_enum_values(column_type: &str) -> Vec<String> {
    let Some((_, labels)) = column_type.trim().split_once('(') else {
        return Vec::new();
    };
    let Ok(tokens) = Tokenizer::new(&MySqlDialect {}, labels).tokenize() else {
        return Vec::new();
    };
    tokens
        .into_iter()
        .filter_map(|token| match token {
            Token::SingleQuotedString(label) => Some(label),
            _ => None,
        })
        .collect()
}

// MySQL exposes literal bytes and labels expressions in EXTRA. MariaDB
// quotes string literals and leaves expressions unquoted. Keep the kind
// in the digest so DEFAULT 'uuid()' differs from DEFAULT (uuid()).
fn default_fingerprint_input(value: &str, extra: &str, maria: bool, temporal: bool) -> String {
    if maria {
        if let Some(s) = value.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
            return format!("literal:{}", s.replace("''", "'"));
        }
    }
    let expression = extra.contains("DEFAULT_GENERATED")
        || (maria && value.parse::<f64>().is_err())
        || (temporal && value.to_ascii_lowercase().starts_with("current_timestamp"));
    if expression {
        format!("expr:{}", normalize_expression(value))
    } else {
        format!("literal:{value}")
    }
}

fn normalize_expression(expr: &str) -> String {
    let Ok(mut tokens) = Tokenizer::new(&MySqlDialect {}, expr).tokenize() else {
        return expr.to_owned();
    };
    tokens.retain(|t| !matches!(t, Token::Whitespace(_)));
    let mut tokens = tokens.as_slice();
    // MySQL adds outer parentheses to some generated expressions.
    while let [Token::LParen, inner @ .., Token::RParen] = tokens {
        if super::checks::closing_paren(inner).is_some() {
            break;
        }
        tokens = inner;
    }
    let parts: Vec<_> = tokens
        .iter()
        .map(|t| match t {
            // Only fold SQL words. Case and whitespace inside literals are data.
            Token::Word(w)
                if w.quote_style.is_none()
                    || w.value
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '_') =>
            {
                w.value.to_ascii_lowercase()
            }
            _ => t.to_string(),
        })
        .collect();
    let normalized = parts.join(" ");
    if normalized == "current_timestamp ( )" {
        "current_timestamp".into()
    } else {
        normalized
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_and_mariadb_metadata_preserve_literal_case_and_expression_kind() {
        let mysql = |s, flag| default_fingerprint_input(s, flag, false, false);
        let maria = |s| default_fingerprint_input(s, "", true, false);
        assert_eq!(
            mysql("CURRENT_TIMESTAMP", "DEFAULT_GENERATED"),
            maria("current_timestamp()")
        );
        assert_eq!(mysql("I'm Bob", ""), maria("'I''m Bob'"));
        assert_eq!(mysql("42", ""), maria("42"));
        assert_eq!(mysql("uuid()", "DEFAULT_GENERATED"), maria("uuid()"));
        assert_eq!(mysql("uuid()", ""), maria("'uuid()'"));
        assert_ne!(mysql("uuid()", "DEFAULT_GENERATED"), mysql("uuid()", ""));
        assert_ne!(mysql("Foo", ""), mysql("foo", ""));
        assert_eq!(
            normalize_expression("(`n` * 2)"),
            normalize_expression("n * 2")
        );
        assert_ne!(
            normalize_expression("concat(`n`, 'A')"),
            normalize_expression("concat(n, 'a')")
        );
    }

    #[test]
    fn test_parse_mysql_enum_values() {
        let values = parse_mysql_enum_values("enum('active','inactive','suspended')");
        assert_eq!(values, vec!["active", "inactive", "suspended"]);
    }

    #[test]
    fn enum_labels_keep_their_quotes_backslashes_commas_and_parentheses() {
        // COLUMN_TYPE doubles an apostrophe and escapes a backslash.
        let values =
            parse_mysql_enum_values(r"enum('o''brien','enter\\prise','a,b','(x)','',' pad ')");
        assert_eq!(
            values,
            vec!["o'brien", r"enter\prise", "a,b", "(x)", "", " pad "]
        );
        assert_eq!(
            parse_mysql_enum_values("set('read','write')"),
            ["read", "write"]
        );
    }
}
