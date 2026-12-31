//! # Schema From a DDL File
//!
//! `--schema-file schema.sql --dialect postgres|mysql|sqlite` builds the
//! schema from `CREATE TABLE`, `CREATE TYPE … AS ENUM`, `CREATE UNIQUE INDEX`,
//! and `ALTER TABLE` statements that add constraints, set defaults or add
//! identities. This supports generation without a running database. Everything else,
//! including a whole `pg_dump --schema-only` preamble, is skipped.
//!
//! The result mirrors what live introspection reports for the same DDL in
//! everything generation depends on: types, nullability, identity columns,
//! keys, uniqueness, enum labels, and CHECK constraints.

use std::collections::BTreeSet;

use super::checks::Scope;
use indexmap::IndexMap;
use sqlparser::ast::{
    AlterColumnOperation, AlterTableOperation, ColumnDef, ColumnOption, CreateIndex, CreateTable,
    DataType as SqlType, EnumMember, Expr, ObjectName, ReferentialAction, Statement,
    TableConstraint, UserDefinedTypeRepresentation,
};
use sqlparser::dialect::{Dialect, MySqlDialect, PostgreSqlDialect, SQLiteDialect};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use crate::error::{Result, SeedKitError};
use crate::schema::types::*;

/// Parse a DDL script written for `database_type`. `namespace` is the
/// PostgreSQL schema the tables belong to (usually `public`).
pub fn parse_schema(
    sql: &str,
    database_type: DatabaseType,
    database_name: &str,
    namespace: &str,
) -> Result<DatabaseSchema> {
    let dialect: Box<dyn Dialect> = match database_type {
        DatabaseType::PostgreSQL => Box::new(PostgreSqlDialect {}),
        DatabaseType::MySQL => Box::new(MySqlDialect {}),
        DatabaseType::SQLite => Box::new(SQLiteDialect {}),
    };
    let mut builder = Builder {
        schema: DatabaseSchema::new(database_type, database_name.to_owned()),
        namespace: namespace.to_owned(),
        deferred: Vec::new(),
        without_rowid: Default::default(),
        enum_types: IndexMap::new(),
        other_schemas: BTreeSet::new(),
    };
    let statements = statements(&strip_client_commands(sql), dialect.as_ref())?;
    // Types can be referenced across schema boundaries, including when
    // a same-named type exists in the selected schema.
    for statement in &statements {
        if let Statement::CreateType {
            name,
            representation: Some(UserDefinedTypeRepresentation::Enum { labels }),
        } = statement
        {
            let ns = builder
                .qualifier(name)
                .unwrap_or_else(|| namespace.to_owned());
            let name = builder.object_name(name);
            let values: Vec<_> = labels.iter().map(|l| l.value.clone()).collect();
            if ns == namespace {
                builder.schema.enums.insert(name.clone(), values.clone());
            }
            builder.enum_types.insert((ns, name), values);
        }
    }
    for statement in statements {
        builder.apply(statement);
    }
    builder.finish()
}

/// Remove psql meta-commands (`\connect`, `\restrict`) and `COPY … FROM stdin`
/// data blocks, which are not SQL.
fn strip_client_commands(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut in_copy_data = false;
    for line in sql.lines() {
        if in_copy_data {
            // COPY data escapes backslashes, so a line holding only `\.`
            // can only be the end marker.
            in_copy_data = line.trim() != "\\.";
            continue;
        }
        if line.trim_start().starts_with('\\') {
            continue;
        }
        let upper = line.trim_start().to_ascii_uppercase();
        if upper.starts_with("COPY ") && upper.trim_end().ends_with("FROM STDIN;") {
            in_copy_data = true;
            continue;
        }
        out.push_str(line);
        out.push('\n');
    }
    out
}

/// Split the script into statements and parse each one. Statements SeedKit
/// does not need may fail to parse; a `CREATE TABLE` that fails is an error.
fn statements(sql: &str, dialect: &dyn Dialect) -> Result<Vec<Statement>> {
    let tokens = Tokenizer::new(dialect, sql)
        .tokenize()
        .map_err(|e| config_error(format!("could not read the schema file: {e}")))?;
    let mut parsed = Vec::new();
    for chunk in tokens.split(|t| matches!(t, Token::SemiColon)) {
        let text: String = chunk.iter().map(|t| t.to_string()).collect();
        if text.trim().is_empty() {
            continue;
        }
        let mut tokens = chunk.to_vec();
        if dialect.is::<PostgreSqlDialect>() {
            strip_identity_sequence_name(&mut tokens);
        }
        match Parser::new(dialect).with_tokens(tokens).parse_statement() {
            Ok(statement) => parsed.push(statement),
            Err(err) if is_create_table(&text) => {
                let preview: String = text.trim().chars().take(120).collect();
                return Err(config_error(format!(
                    "could not parse a CREATE TABLE statement ({err}): {preview}…"
                )));
            }
            Err(_) => {}
        }
    }
    Ok(parsed)
}

/// sqlparser supports identity options except pg_dump's SEQUENCE NAME.
/// Remove just that option, keeping quoted identifiers and strings intact.
fn strip_identity_sequence_name(tokens: &mut Vec<Token>) {
    use sqlparser::keywords::Keyword;
    let keyword = |t: &Token, k| matches!(t, Token::Word(w) if w.keyword == k);
    if !tokens.iter().any(|t| keyword(t, Keyword::IDENTITY)) {
        return;
    }
    tokens.retain(|t| !matches!(t, Token::Whitespace(_)));
    while let Some(i) = tokens.windows(6).position(|w| {
        keyword(&w[0], Keyword::AS)
            && keyword(&w[1], Keyword::IDENTITY)
            && w[2] == Token::LParen
            && keyword(&w[3], Keyword::SEQUENCE)
            && keyword(&w[4], Keyword::NAME)
            && matches!(w[5], Token::Word(_))
    }) {
        let mut end = i + 6;
        while matches!(&tokens[end..], [Token::Period, Token::Word(_), ..]) {
            end += 2;
        }
        tokens.drain(i + 3..end);
    }
}

fn is_create_table(text: &str) -> bool {
    let words: Vec<String> = text
        .split_whitespace()
        .take(4)
        .map(|w| w.to_ascii_uppercase())
        .collect();
    words.first().is_some_and(|w| w == "CREATE") && words.iter().any(|w| w == "TABLE")
}

fn config_error(message: String) -> SeedKitError {
    SeedKitError::Config { message }
}

/// Changes that name a table, applied once every table is known.
enum Deferred {
    Constraint(String, Box<TableConstraint>),
    /// Table, columns, index name, and the WHERE clause of a partial index.
    UniqueIndex(String, Vec<String>, Option<String>, Option<String>),
    Default(String, String, Box<Expr>),
    Identity(String, String),
}

struct Builder {
    schema: DatabaseSchema,
    namespace: String,
    deferred: Vec<Deferred>,
    without_rowid: std::collections::HashSet<String>,
    enum_types: IndexMap<(String, String), Vec<String>>,
    other_schemas: BTreeSet<String>,
}

impl Builder {
    // Unqualified objects belong to the requested namespace. Filter the
    // owner of each statement before reducing names to their final part.
    fn qualifier(&self, name: &ObjectName) -> Option<String> {
        let mut parts = name.0.iter().rev();
        parts.next()?;
        parts.next()?.as_ident().map(|id| self.ident(id))
    }

    fn apply(&mut self, statement: Statement) {
        if self.schema.database_type == DatabaseType::PostgreSQL {
            let object = match &statement {
                Statement::CreateTable(table) => &table.name,
                Statement::CreateIndex(index) => &index.table_name,
                Statement::AlterTable(alter) => &alter.name,
                _ => return,
            };
            if let Some(ns) = self.qualifier(object).filter(|ns| *ns != self.namespace) {
                if matches!(statement, Statement::CreateTable(_)) {
                    self.other_schemas.insert(ns);
                }
                return;
            }
        }
        match statement {
            Statement::CreateTable(table) => self.create_table(table),
            Statement::CreateIndex(index) => self.create_index(index),
            Statement::AlterTable(alter) => {
                let table = self.object_name(&alter.name);
                for operation in alter.operations {
                    match operation {
                        AlterTableOperation::AddConstraint { constraint, .. } => self
                            .deferred
                            .push(Deferred::Constraint(table.clone(), Box::new(constraint))),
                        AlterTableOperation::AlterColumn {
                            column_name,
                            op: AlterColumnOperation::SetDefault { value },
                        } => self.deferred.push(Deferred::Default(
                            table.clone(),
                            self.ident(&column_name),
                            Box::new(value),
                        )),
                        AlterTableOperation::AlterColumn {
                            column_name,
                            op: AlterColumnOperation::AddGenerated { .. },
                        } => self
                            .deferred
                            .push(Deferred::Identity(table.clone(), self.ident(&column_name))),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }

    fn create_table(&mut self, create: CreateTable) {
        let name = self.object_name(&create.name);
        if self.schema.database_type == DatabaseType::SQLite && super::is_internal_table(&name) {
            return;
        }
        if create
            .sqlite_table_options
            .options
            .contains(&sqlparser::ast::SqliteTableOption::WithoutRowid)
        {
            self.without_rowid.insert(name.clone());
        }
        let mut table = Table::new(name.clone());
        if self.schema.database_type == DatabaseType::PostgreSQL {
            table.schema_name = Some(self.namespace.clone());
        }
        // A column's CHECK may compare it with columns declared after it.
        let mut column_checks = Vec::new();
        for (index, def) in create.columns.iter().enumerate() {
            let column = self.column(def, index);
            for option in &def.options {
                if matches!(option.option, ColumnOption::PrimaryKey(_)) {
                    table.primary_key = Some(PrimaryKey {
                        columns: vec![self.ident(&def.name)],
                        name: None,
                    });
                }
                match &option.option {
                    ColumnOption::Unique(_) => table.unique_constraints.push(UniqueConstraint {
                        predicate: None,
                        name: option.name.as_ref().map(|n| n.value.clone()),
                        columns: vec![self.ident(&def.name)],
                    }),
                    ColumnOption::ForeignKey(fk) => table.foreign_keys.push(
                        self.foreign_key(
                            option
                                .name
                                .as_ref()
                                .or(fk.name.as_ref())
                                .map(|n| n.value.clone()),
                            vec![self.ident(&def.name)],
                            &fk.foreign_table,
                            fk.referred_columns.iter().map(|c| self.ident(c)).collect(),
                            fk.on_delete,
                            fk.on_update,
                            fk.characteristics.as_ref().and_then(|c| c.deferrable),
                        ),
                    ),
                    ColumnOption::Check(check) => column_checks.push((
                        option
                            .name
                            .as_ref()
                            .or(check.name.as_ref())
                            .map(|n| n.value.clone()),
                        &check.expr,
                    )),
                    _ => {}
                }
            }
            table.columns.insert(column.name.clone(), column);
        }
        let scope = Scope::new(self.schema.database_type, &table.columns);
        let checks: Vec<_> = column_checks
            .into_iter()
            .map(|(name, expr)| check_constraint(name, expr, scope))
            .collect();
        table.check_constraints.extend(checks);
        for constraint in create.constraints {
            self.table_constraint(&mut table, constraint);
        }
        self.schema.tables.insert(name, table);
    }

    fn column(&self, def: &ColumnDef, index: usize) -> Column {
        let db = self.schema.database_type;
        let declared = def.data_type.to_string();
        let lower = declared.to_ascii_lowercase();
        let is_array = lower.ends_with("[]");
        let base = base_type(lower.trim_end_matches("[]"));
        let mut auto_increment = false;
        let mut enum_values = None;

        let data_type = match (db, base.as_str()) {
            (DatabaseType::PostgreSQL, "serial" | "serial4") => {
                auto_increment = true;
                DataType::Integer
            }
            (DatabaseType::PostgreSQL, "bigserial" | "serial8") => {
                auto_increment = true;
                DataType::BigInt
            }
            (DatabaseType::PostgreSQL, "smallserial" | "serial2") => {
                auto_increment = true;
                DataType::SmallInt
            }
            // MySQL stores BOOLEAN as TINYINT(1) and reports it that way.
            (DatabaseType::MySQL, "boolean" | "bool") => DataType::SmallInt,
            (DatabaseType::MySQL, "enum" | "set") => {
                enum_values = match &def.data_type {
                    SqlType::Enum(members, _) => Some(enum_labels(members)),
                    SqlType::Set(labels) => Some(labels.clone()),
                    _ => None,
                };
                DataType::Enum(self.ident(&def.name))
            }
            (_, name) => match self.enum_type(&def.data_type) {
                Some((type_name, labels)) if !is_array => {
                    enum_values = Some(labels);
                    DataType::Enum(type_name)
                }
                _ if is_array => DataType::Array(Box::new(DataType::from_raw(name))),
                _ => DataType::from_raw(name),
            },
        };

        let raw_type = match db {
            DatabaseType::PostgreSQL => postgres_type_name(&data_type),
            DatabaseType::MySQL => mysql_type_name(&base),
            DatabaseType::SQLite => declared.clone(),
        };
        let mut column = Column::new(self.ident(&def.name), data_type.clone(), raw_type);
        if db == DatabaseType::MySQL {
            column.record_mysql_integer(&declared);
        }
        column.enum_values = enum_values;
        column.ordinal_position = match db {
            DatabaseType::SQLite => index as u32,
            _ => index as u32 + 1,
        };
        let (length, precision, scale) = type_arguments(&lower);
        if db != DatabaseType::SQLite && matches!(data_type, DataType::VarChar | DataType::Char) {
            column.max_length = length.or((data_type == DataType::Char).then_some(1));
        }
        if db == DatabaseType::PostgreSQL && !is_array {
            column.bit_length = match base.as_str() {
                // BIT alone means BIT(1).
                "bit" => Some(length.unwrap_or(1)),
                // Without a length a varying bit string is unbounded.
                "bit varying" | "varbit" => length,
                _ => None,
            };
        }
        if db == DatabaseType::MySQL {
            // MySQL reports a character length for these types too.
            column.max_length = match base.as_str() {
                "tinytext" => Some(255),
                "text" => Some(65_535),
                "mediumtext" => Some(16_777_215),
                "longtext" => Some(4_294_967_295),
                "enum" => column
                    .enum_values
                    .as_ref()
                    .and_then(|labels| labels.iter().map(|l| l.chars().count() as u32).max()),
                "set" => column.enum_values.as_ref().map(|labels| {
                    labels.iter().map(|l| l.chars().count() as u32).sum::<u32>()
                        + labels.len().saturating_sub(1) as u32
                }),
                _ => column.max_length,
            };
        }
        if data_type == DataType::Numeric {
            column.numeric_precision = precision;
            column.numeric_scale = precision.map(|_| scale.unwrap_or(0));
        }

        for option in &def.options {
            match &option.option {
                ColumnOption::NotNull => column.nullable = false,
                ColumnOption::Null => column.nullable = true,
                ColumnOption::Default(expr) => {
                    apply_default(&mut column, expr, db);
                }
                // SQLite reports a primary key column as nullable unless the
                // DDL says NOT NULL, so only the other databases imply it.
                ColumnOption::PrimaryKey(_) if db != DatabaseType::SQLite => {
                    column.nullable = false
                }
                ColumnOption::Generated {
                    generation_expr, ..
                } => {
                    if let Some(expr) = generation_expr {
                        column.record_expression(&expr.to_string());
                        column.is_generated = true;
                    } else {
                        // GENERATED … AS IDENTITY
                        auto_increment = true;
                        column.has_default = db == DatabaseType::PostgreSQL;
                        column.nullable = false;
                    }
                }
                other => {
                    let text = other.to_string().to_ascii_uppercase();
                    if text.contains("AUTO_INCREMENT") || text.contains("AUTOINCREMENT") {
                        auto_increment = true;
                    }
                }
            }
        }
        if auto_increment && db == DatabaseType::PostgreSQL {
            // A serial column defaults to nextval(…) and is NOT NULL.
            column.has_default = true;
            column.nullable = false;
        }
        if auto_increment && db == DatabaseType::MySQL {
            column.nullable = false;
        }
        column.is_auto_increment |= auto_increment;
        column
    }

    fn enum_type(&self, ty: &SqlType) -> Option<(String, Vec<String>)> {
        let SqlType::Custom(name, _) = ty else {
            return None;
        };
        let key = self.object_name(name);
        let lookup = |ns: &str| {
            let labels = self.enum_types.get(&(ns.to_owned(), key.clone()))?;
            let name = if ns == self.namespace {
                key.clone()
            } else {
                format!("{ns}.{key}")
            };
            Some((name, labels.clone()))
        };
        match self.qualifier(name) {
            Some(ns) => lookup(&ns),
            None => lookup(&self.namespace).or_else(|| lookup("public")),
        }
    }

    fn table_constraint(&self, table: &mut Table, constraint: TableConstraint) {
        match constraint {
            TableConstraint::PrimaryKey(pk) => {
                let columns = self.index_columns(&pk.columns);
                if self.schema.database_type != DatabaseType::SQLite {
                    for name in &columns {
                        if let Some(column) = table.columns.get_mut(name) {
                            column.nullable = false;
                        }
                    }
                }
                table.primary_key = Some(PrimaryKey {
                    columns,
                    name: pk.name.map(|n| n.value),
                });
            }
            TableConstraint::Unique(unique) => table.unique_constraints.push(UniqueConstraint {
                predicate: None,
                name: unique.name.map(|n| n.value),
                columns: self.index_columns(&unique.columns),
            }),
            TableConstraint::ForeignKey(fk) => table.foreign_keys.push(self.foreign_key(
                fk.name.map(|n| n.value),
                fk.columns.iter().map(|c| self.ident(c)).collect(),
                &fk.foreign_table,
                fk.referred_columns.iter().map(|c| self.ident(c)).collect(),
                fk.on_delete,
                fk.on_update,
                fk.characteristics.as_ref().and_then(|c| c.deferrable),
            )),
            TableConstraint::Check(check) => {
                let scope = Scope::new(self.schema.database_type, &table.columns);
                let check = check_constraint(check.name.map(|n| n.value), &check.expr, scope);
                table.check_constraints.push(check);
            }
            _ => {}
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn foreign_key(
        &self,
        name: Option<String>,
        source_columns: Vec<String>,
        target: &ObjectName,
        referenced_columns: Vec<String>,
        on_delete: Option<ReferentialAction>,
        on_update: Option<ReferentialAction>,
        deferrable: Option<bool>,
    ) -> ForeignKey {
        let referenced_schema = self.qualifier(target).filter(|ns| {
            self.schema.database_type == DatabaseType::PostgreSQL && *ns != self.namespace
        });
        ForeignKey {
            name,
            source_columns,
            referenced_schema,
            referenced_table: self.object_name(target),
            referenced_columns,
            on_delete: action(on_delete),
            on_update: action(on_update),
            is_deferrable: deferrable.unwrap_or(false),
        }
    }

    fn create_index(&mut self, index: CreateIndex) {
        if !index.unique {
            return;
        }
        let columns: Option<Vec<String>> = index
            .columns
            .iter()
            .map(|c| match &c.column.expr {
                Expr::Identifier(ident) => Some(self.ident(ident)),
                _ => None,
            })
            .collect();
        // Expression indexes are skipped, as with live introspection.
        if let Some(columns) = columns {
            self.deferred.push(Deferred::UniqueIndex(
                self.object_name(&index.table_name),
                columns,
                index.name.as_ref().map(|n| self.object_name(n)),
                index.predicate.as_ref().map(ToString::to_string),
            ));
        }
    }

    fn finish(mut self) -> Result<DatabaseSchema> {
        for change in std::mem::take(&mut self.deferred) {
            match change {
                Deferred::Constraint(table_name, constraint) => {
                    if let Some(mut table) = self.schema.tables.shift_remove(&table_name) {
                        self.table_constraint(&mut table, *constraint);
                        self.schema.tables.insert(table_name, table);
                    }
                }
                Deferred::UniqueIndex(table_name, columns, name, predicate) => {
                    if let Some(table) = self.schema.tables.get_mut(&table_name) {
                        table.unique_constraints.push(UniqueConstraint {
                            name,
                            columns,
                            predicate,
                        });
                    }
                }
                Deferred::Default(table_name, column_name, expression) => {
                    if let Some(column) = self
                        .schema
                        .tables
                        .get_mut(&table_name)
                        .and_then(|t| t.columns.get_mut(&column_name))
                    {
                        apply_default(column, &expression, self.schema.database_type);
                    }
                }
                Deferred::Identity(table, name) => {
                    if let Some(column) = self
                        .schema
                        .tables
                        .get_mut(&table)
                        .and_then(|table| table.columns.get_mut(&name))
                    {
                        column.is_auto_increment = true;
                        column.has_default = true;
                        column.nullable = false;
                        column.expression_hash = None;
                    }
                }
            }
        }
        self.restore_table_order();
        let schema = &mut self.schema;
        super::resolve_names_ignoring_case(schema);
        // REFERENCES parent without a column list targets the parent's key.
        let primary_keys: IndexMap<String, Vec<String>> = schema
            .tables
            .iter()
            .filter_map(|(name, t)| Some((name.clone(), t.primary_key.as_ref()?.columns.clone())))
            .collect();
        for table in schema.tables.values_mut() {
            for fk in &mut table.foreign_keys {
                if fk.referenced_columns.is_empty() && fk.referenced_schema.is_none() {
                    fk.referenced_columns = primary_keys
                        .get(&fk.referenced_table)
                        .cloned()
                        .ok_or_else(|| {
                            config_error(format!(
                                "{}.{} references {} without naming columns, and {} has no primary key",
                                table.name,
                                fk.source_columns.join(", "),
                                fk.referenced_table,
                                fk.referenced_table
                            ))
                        })?;
                }
            }
        }
        if schema.database_type == DatabaseType::SQLite {
            for table in schema.tables.values_mut() {
                let Some(pk) = table.primary_key.clone() else {
                    continue;
                };
                let without_rowid = self.without_rowid.contains(&table.name);
                if without_rowid {
                    for key in &pk.columns {
                        if let Some(col) = table.columns.get_mut(key) {
                            col.nullable = false;
                        }
                    }
                }
                let rowid_alias = !without_rowid
                    && match pk.columns.as_slice() {
                        [key] => table
                            .columns
                            .get(key)
                            .is_some_and(|c| c.raw_type.eq_ignore_ascii_case("integer")),
                        _ => false,
                    };
                if rowid_alias {
                    // An INTEGER PRIMARY KEY aliases the rowid, so SQLite assigns it.
                    if let Some(column) = table.columns.get_mut(&pk.columns[0]) {
                        column.is_auto_increment = true;
                    }
                } else {
                    // Any other key is backed by a unique index, which
                    // introspection reports as a unique constraint.
                    table.unique_constraints.push(UniqueConstraint {
                        predicate: None,
                        name: None,
                        columns: pk.columns,
                    });
                }
            }
        }
        if self.schema.tables.is_empty() {
            if let Some(example) = self.other_schemas.first() {
                let found = self
                    .other_schemas
                    .iter()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ");
                return Err(config_error(format!(
                    "No tables found in schema '{}'. Found tables in {found}. Try --schema {example}.",
                    self.namespace
                )));
            }
            return Err(config_error(
                "the schema file contains no CREATE TABLE statements".into(),
            ));
        }
        Ok(self.schema)
    }

    /// A name as the database stores it: PostgreSQL folds unquoted names to
    /// lowercase, while quoted names, and other databases, keep their case.
    fn ident(&self, ident: &sqlparser::ast::Ident) -> String {
        if self.schema.database_type == DatabaseType::PostgreSQL && ident.quote_style.is_none() {
            ident.value.to_lowercase()
        } else {
            ident.value.clone()
        }
    }

    /// The last part of a possibly qualified name, such as `users` in
    /// `public.users`.
    fn object_name(&self, name: &ObjectName) -> String {
        name.0
            .last()
            .map(|part| {
                part.as_ident()
                    .map(|ident| self.ident(ident))
                    .unwrap_or_else(|| part.to_string())
            })
            .unwrap_or_default()
    }

    fn index_columns(&self, columns: &[sqlparser::ast::IndexColumn]) -> Vec<String> {
        columns
            .iter()
            .map(|c| match &c.column.expr {
                Expr::Identifier(ident) => self.ident(ident),
                other => other.to_string(),
            })
            .collect()
    }

    /// Live introspection lists tables alphabetically.
    fn restore_table_order(&mut self) {
        self.schema.tables.sort_keys();
    }
}

fn apply_default(column: &mut Column, expr: &Expr, db: DatabaseType) {
    column.has_default = true;
    column.record_expression(&expr.to_string());
    let mut value = expr;
    while let Expr::Nested(inner) | Expr::Cast { expr: inner, .. } = value {
        value = inner;
    }
    column.is_auto_increment = db == DatabaseType::PostgreSQL
        && matches!(value, Expr::Function(f) if f.name.0.last().and_then(|p| p.as_ident())
            .is_some_and(|id| id.value.eq_ignore_ascii_case("nextval")));
}

fn enum_labels(members: &[EnumMember]) -> Vec<String> {
    members
        .iter()
        .map(|member| match member {
            EnumMember::Name(name) | EnumMember::NamedValue(name, _) => name.clone(),
        })
        .collect()
}

fn check_constraint(name: Option<String>, expr: &Expr, scope: Scope) -> CheckConstraint {
    let parsed = super::checks::parse_check_expr(expr, scope);
    // Released generators kept an unquoted PostgreSQL name's case. Record
    // their reading only where it names a different column.
    let released = (scope.database == DatabaseType::PostgreSQL)
        .then(|| super::checks::parse_check_expr(expr, scope.released()))
        .flatten()
        .filter(|reading| parsed.as_ref() != Some(reading));
    CheckConstraint {
        name,
        expression: expr.to_string(),
        extended: super::checks::extended_check_expr(expr, scope),
        parsed,
        released,
    }
}

fn action(action: Option<ReferentialAction>) -> ForeignKeyAction {
    match action {
        Some(ReferentialAction::Cascade) => ForeignKeyAction::Cascade,
        Some(ReferentialAction::SetNull) => ForeignKeyAction::SetNull,
        Some(ReferentialAction::SetDefault) => ForeignKeyAction::SetDefault,
        Some(ReferentialAction::Restrict) => ForeignKeyAction::Restrict,
        _ => ForeignKeyAction::NoAction,
    }
}

/// The type name without arguments or sign modifiers: `varchar(255)` ->
/// `varchar`, `timestamp(3) with time zone` -> `timestamp with time zone`,
/// `int(11) unsigned` -> `int`.
fn base_type(declared: &str) -> String {
    let mut base = String::new();
    let mut depth = 0;
    for c in declared.chars() {
        match c {
            '(' => depth += 1,
            ')' => depth -= 1,
            _ if depth == 0 => base.push(c),
            _ => {}
        }
    }
    let words: Vec<&str> = base
        .split_whitespace()
        .filter(|w| !matches!(*w, "unsigned" | "signed" | "zerofill"))
        .collect();
    words.join(" ")
}

/// `(n)` or `(p, s)` from a declared type.
fn type_arguments(declared: &str) -> (Option<u32>, Option<u32>, Option<u32>) {
    let Some(args) = declared
        .split_once('(')
        .and_then(|(_, rest)| rest.split_once(')'))
        .map(|(args, _)| args)
    else {
        return (None, None, None);
    };
    let numbers: Vec<u32> = args
        .split(',')
        .filter_map(|n| n.trim().parse().ok())
        .collect();
    (
        numbers.first().copied(),
        numbers.first().copied(),
        numbers.get(1).copied(),
    )
}

/// The `information_schema.columns.data_type` PostgreSQL reports.
fn postgres_type_name(data_type: &DataType) -> String {
    match data_type {
        DataType::SmallInt => "smallint",
        DataType::Integer | DataType::Serial => "integer",
        DataType::BigInt | DataType::BigSerial => "bigint",
        DataType::Float => "real",
        DataType::Double => "double precision",
        DataType::Numeric => "numeric",
        DataType::Char => "character",
        DataType::VarChar => "character varying",
        DataType::Text => "text",
        DataType::Boolean => "boolean",
        DataType::Date => "date",
        DataType::Time => "time without time zone",
        DataType::Timestamp => "timestamp without time zone",
        DataType::TimestampTz => "timestamp with time zone",
        DataType::Uuid => "uuid",
        DataType::Json => "json",
        DataType::Jsonb => "jsonb",
        DataType::Binary => "bytea",
        DataType::Array(_) => "ARRAY",
        DataType::Enum(_) => "USER-DEFINED",
        DataType::Inet => "inet",
        DataType::MacAddr => "macaddr",
        DataType::Xml => "xml",
        DataType::Money => "money",
        DataType::Interval => "interval",
        DataType::Unknown(name) => return name.clone(),
    }
    .to_owned()
}

/// The `information_schema.columns.data_type` MySQL reports.
fn mysql_type_name(base: &str) -> String {
    match base {
        "boolean" | "bool" => "tinyint".into(),
        "integer" => "int".into(),
        other => other.split_whitespace().next().unwrap_or(other).into(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(sql: &str, db: DatabaseType) -> DatabaseSchema {
        parse_schema(sql, db, "app", "public").unwrap()
    }

    #[test]
    fn postgres_checks_fold_unquoted_names_and_keep_the_released_reading() {
        // PostgreSQL folds unquoted B to b. "B" is another column.
        let schema = parse(
            r#"CREATE TABLE staff (a INTEGER NOT NULL, b INTEGER, "B" INTEGER,
               CHECK (a < B), CHECK (B > 0), CHECK ("B" < 9));"#,
            DatabaseType::PostgreSQL,
        );
        let checks: Vec<_> = schema.tables["staff"]
            .check_constraints
            .iter()
            .map(|c| (c.parsed.clone(), c.released.clone()))
            .collect();
        let order = |right: &str| ParsedCheck::ColumnLessThan {
            left: "a".into(),
            right: right.into(),
            null_guard: false,
            reordering_cast: false,
            or_equal: false,
        };
        let above = |column: &str| ParsedCheck::GreaterThan {
            column: column.into(),
            value: 0.0,
        };
        assert_eq!(
            checks,
            [
                (Some(order("b")), Some(order("B"))),
                (Some(above("b")), Some(above("B"))),
                // A quoted name already meant its own column.
                (
                    Some(ParsedCheck::LessThan {
                        column: "B".into(),
                        value: 9.0
                    }),
                    None
                ),
            ]
        );
        // Without a "B" column, released generators also reached b.
        let plain = parse(
            "CREATE TABLE t (a INTEGER, b INTEGER, CHECK (a < B));",
            DatabaseType::PostgreSQL,
        );
        let check = &plain.tables["t"].check_constraints[0];
        assert_eq!(check.parsed, Some(order("b")));
        assert_eq!(check.released, None);
    }

    #[test]
    fn schema_file_expression_fingerprints_are_stable_across_parser_upgrades() {
        let schema = parse_schema(
            "CREATE TABLE costs (qty integer DEFAULT (1 + 2), cost integer GENERATED ALWAYS AS (qty * 3) STORED, label text DEFAULT 'MiXeD');",
            DatabaseType::PostgreSQL, "pin", "public"
        ).unwrap();
        // Structural digest captured with SeedKit 2.1.2, also used for the AI cache.
        assert_eq!(
            crate::check::compute_schema_hash(&schema),
            "776e19b834075c6aad75d3599642c5c46c298f3e7d1b17072fb83aa709cf2ae5"
        );
        let cols = &schema.tables["costs"].columns;
        for (name, expected) in [
            (
                "qty",
                "545136b536339922d5a112e928fd2ef9efaca8cd53f64cc40a1737f8bbd31294",
            ),
            (
                "cost",
                "db2405a9eb87aa6a452b8c02cc80517f70c3c2c8eaa980660a9ff360d9d6c0a1",
            ),
            (
                "label",
                "e6c23575cd17e587f479f106871eb0d07c04c62cd4842bd6dcea94760109aa0b",
            ),
        ] {
            assert_eq!(
                cols[name].expression_hash.as_deref(),
                Some(expected),
                "{name}"
            );
        }
    }

    #[test]
    fn defaults_and_identities_from_create_and_alter_table_agree() {
        let schema = parse(
            "CREATE TABLE ids (a int DEFAULT nextval('s'), b int,
            c int GENERATED BY DEFAULT AS IDENTITY, d int, note TEXT DEFAULT 'nextval(');
            ALTER TABLE ids ALTER COLUMN b SET DEFAULT nextval('s');
            ALTER TABLE ids ALTER COLUMN d ADD GENERATED BY DEFAULT AS IDENTITY;
            ALTER TABLE ids ALTER COLUMN note SET DEFAULT 'nextval(';",
            DatabaseType::PostgreSQL,
        );
        let cols = &schema.tables["ids"].columns;
        for name in ["a", "b", "c", "d"] {
            assert!(
                cols[name].is_auto_increment && cols[name].has_default,
                "{name}"
            );
        }
        assert_eq!(cols["a"].expression_hash, cols["b"].expression_hash);
        assert!(!cols["note"].is_auto_increment && cols["note"].expression_hash.is_some());
        assert!(!cols["d"].nullable);
    }

    #[test]
    fn postgres_namespace_filters_tables_types_indexes_and_alters() {
        let local = "CREATE TYPE public.kind AS ENUM ('local');
                     CREATE TABLE PUBLIC.users(id SERIAL PRIMARY KEY, email TEXT, kind public.kind);";
        let other = "CREATE TYPE auth.kind AS ENUM ('other');
                     CREATE TABLE auth.users(id UUID PRIMARY KEY, token TEXT);
                     CREATE TABLE auth.audit(event TEXT);
                     CREATE UNIQUE INDEX tokens ON auth.users(token);
                     ALTER TABLE auth.users ADD CONSTRAINT remote UNIQUE (token);";
        for sql in [format!("{local}{other}"), format!("{other}{local}")] {
            let schema = parse(&sql, DatabaseType::PostgreSQL);
            assert_eq!(schema.tables.len(), 1);
            let users = &schema.tables["users"];
            assert!(users.columns.contains_key("email"));
            assert_eq!(schema.enums["kind"], ["local"]);
            assert!(users.unique_constraints.is_empty());
            let auth = parse_schema(&sql, DatabaseType::PostgreSQL, "app", "auth").unwrap();
            assert_eq!(auth.tables.len(), 2);
            assert!(auth.tables["users"].columns.contains_key("token"));
        }
    }

    #[test]
    fn sqlite_without_rowid_requires_an_explicit_key() {
        let schema = parse(
            "CREATE TABLE products(id INTEGER PRIMARY KEY, title TEXT) WITHOUT ROWID;",
            DatabaseType::SQLite,
        );
        let id = &schema.tables["products"].columns["id"];
        assert!(!id.is_auto_increment && !id.nullable);
    }

    #[test]
    fn postgres_tables_keys_enums_and_checks() {
        let schema = parse(
            r#"
            CREATE TYPE mood AS ENUM ('calm', 'busy');
            CREATE TABLE teams (
                id SERIAL PRIMARY KEY,
                code CHAR(3) NOT NULL UNIQUE,
                name VARCHAR(80) NOT NULL,
                budget NUMERIC(10, 2) CHECK (budget >= 0),
                vibe mood DEFAULT 'calm',
                tags TEXT[],
                slug TEXT GENERATED ALWAYS AS (lower(name)) STORED
            );
            CREATE TABLE players (
                id BIGINT GENERATED ALWAYS AS IDENTITY,
                team_id INTEGER NOT NULL REFERENCES teams ON DELETE CASCADE,
                captain_of INTEGER,
                email TEXT NOT NULL,
                PRIMARY KEY (id),
                CONSTRAINT players_captain FOREIGN KEY (captain_of) REFERENCES public.teams (id),
                UNIQUE (team_id, email)
            );
            CREATE UNIQUE INDEX players_email ON players (email);
            CREATE UNIQUE INDEX players_lower ON players (lower(email));
            CREATE UNIQUE INDEX players_live ON players (team_id) WHERE captain_of IS NULL;
            "#,
            DatabaseType::PostgreSQL,
        );
        assert_eq!(schema.enums["mood"], ["calm", "busy"]);
        let teams = &schema.tables["teams"];
        assert_eq!(teams.schema_name.as_deref(), Some("public"));
        let id = &teams.columns["id"];
        assert_eq!(id.data_type, DataType::Integer);
        assert!(id.is_auto_increment && id.has_default && !id.nullable);
        assert_eq!(id.raw_type, "integer");
        assert_eq!(teams.columns["code"].max_length, Some(3));
        assert_eq!(teams.columns["name"].raw_type, "character varying");
        let budget = &teams.columns["budget"];
        assert_eq!(
            (budget.numeric_precision, budget.numeric_scale),
            (Some(10), Some(2))
        );
        assert!(matches!(
            teams.check_constraints[0].parsed,
            Some(ParsedCheck::GreaterThanOrEqual { ref column, value }) if column == "budget" && value == 0.0
        ));
        assert_eq!(
            teams.columns["vibe"].data_type,
            DataType::Enum("mood".into())
        );
        assert_eq!(
            teams.columns["vibe"].enum_values.as_deref(),
            Some(&["calm".to_string(), "busy".to_string()][..])
        );
        assert_eq!(
            teams.columns["tags"].data_type,
            DataType::Array(Box::new(DataType::Text))
        );
        assert!(teams.columns["slug"].is_generated);
        assert_eq!(teams.unique_constraints[0].columns, ["code"]);

        let players = &schema.tables["players"];
        assert!(players.columns["id"].is_auto_increment);
        assert_eq!(players.primary_key.as_ref().unwrap().columns, ["id"]);
        let team_fk = &players.foreign_keys[0];
        assert_eq!(
            team_fk.referenced_columns,
            ["id"],
            "REFERENCES teams uses its key"
        );
        assert_eq!(team_fk.on_delete, ForeignKeyAction::Cascade);
        assert_eq!(players.foreign_keys[1].referenced_schema, None);
        let unique: Vec<_> = players
            .unique_constraints
            .iter()
            .map(|u| (u.columns.join(","), u.predicate.as_deref()))
            .collect();
        assert_eq!(
            unique,
            [
                ("team_id,email".to_string(), None),
                ("email".to_string(), None),
                // A partial index keeps its WHERE clause.
                ("team_id".to_string(), Some("captain_of IS NULL")),
            ],
            "expression indexes skipped"
        );
    }

    #[test]
    fn pg_dump_output_is_understood() {
        let schema = parse(
            r#"
            \restrict abc123
            SET statement_timeout = 0;
            SELECT pg_catalog.set_config('search_path', '', false);
            CREATE FUNCTION public.touch() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN NEW.updated_at := now(); RETURN NEW; END; $$;
            CREATE TABLE public.users (id integer NOT NULL, email character varying(255) NOT NULL);
            ALTER TABLE public.users OWNER TO app;
            CREATE SEQUENCE public.users_id_seq AS integer START WITH 1;
            ALTER SEQUENCE public.users_id_seq OWNED BY public.users.id;
            CREATE TABLE public.orders (id integer NOT NULL, user_id integer NOT NULL);
            ALTER TABLE ONLY public.users ALTER COLUMN id SET DEFAULT nextval('public.users_id_seq'::regclass);
            COPY public.users (id, email) FROM stdin;
            1	a@b.test
            \.
            ALTER TABLE ONLY public.users ADD CONSTRAINT users_pkey PRIMARY KEY (id);
            ALTER TABLE ONLY public.users ADD CONSTRAINT users_email_key UNIQUE (email);
            ALTER TABLE ONLY public.orders
                ADD CONSTRAINT orders_user_id_fkey FOREIGN KEY (user_id) REFERENCES public.users(id);
            COMMENT ON TABLE public.users IS 'people; with a semicolon';
            \unrestrict abc123
            "#,
            DatabaseType::PostgreSQL,
        );
        let users = &schema.tables["users"];
        assert!(
            users.columns["id"].is_auto_increment,
            "SET DEFAULT nextval marks identity"
        );
        assert_eq!(users.primary_key.as_ref().unwrap().columns, ["id"]);
        assert_eq!(users.unique_constraints[0].columns, ["email"]);
        assert_eq!(users.columns["email"].max_length, Some(255));
        assert_eq!(
            schema.tables["orders"].foreign_keys[0].referenced_table,
            "users"
        );
        assert_eq!(
            schema.tables.keys().collect::<Vec<_>>(),
            ["orders", "users"]
        );
    }

    #[test]
    fn mysql_backticks_auto_increment_enums_and_booleans() {
        let schema = parse(
            "CREATE TABLE `orders` (
                `id` INT UNSIGNED NOT NULL AUTO_INCREMENT,
                `status` ENUM('new', 'paid') NOT NULL DEFAULT 'new',
                `is_gift` BOOLEAN NOT NULL DEFAULT FALSE,
                `note` VARCHAR(40),
                PRIMARY KEY (`id`),
                KEY `by_status` (`status`)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;",
            DatabaseType::MySQL,
        );
        let orders = &schema.tables["orders"];
        let id = &orders.columns["id"];
        assert!(id.is_auto_increment && !id.has_default);
        assert_eq!(
            (id.data_type.clone(), id.raw_type.as_str()),
            (DataType::Integer, "int")
        );
        let status = &orders.columns["status"];
        assert_eq!(status.data_type, DataType::Enum("status".into()));
        assert_eq!(
            status.enum_values.as_deref(),
            Some(&["new".to_string(), "paid".to_string()][..])
        );
        let gift = &orders.columns["is_gift"];
        assert_eq!(
            (gift.data_type.clone(), gift.raw_type.as_str()),
            (DataType::SmallInt, "tinyint")
        );
        assert_eq!(orders.columns["note"].max_length, Some(40));
        assert!(
            orders.unique_constraints.is_empty(),
            "plain KEY is not unique"
        );
    }

    #[test]
    fn sqlite_rowid_keys_and_bare_references() {
        let schema = parse(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE);
             CREATE TABLE posts (id INTEGER PRIMARY KEY AUTOINCREMENT,
                                 author INTEGER REFERENCES users, title VARCHAR(10));",
            DatabaseType::SQLite,
        );
        let id = &schema.tables["users"].columns["id"];
        assert!(
            id.is_auto_increment && id.nullable,
            "SQLite reports rowid keys as nullable"
        );
        assert_eq!(id.ordinal_position, 0);
        let posts = &schema.tables["posts"];
        assert_eq!(posts.foreign_keys[0].referenced_columns, ["id"]);
        assert_eq!(
            posts.columns["title"].max_length, None,
            "SQLite records no lengths"
        );
    }

    #[test]
    fn sqlite_internal_tables_are_skipped() {
        // `sqlite3 app.db .schema` prints the tables SQLite creates for
        // AUTOINCREMENT and ANALYZE. Live introspection skips them.
        let schema = parse(
            "CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT);
             CREATE TABLE sqlite_sequence(name,seq);
             CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER REFERENCES users(id));
             CREATE TABLE sqlite_stat1(tbl,idx,stat);
             CREATE TABLE SQLITE_STAT4(tbl,idx,neq,nlt,ndlt,sample);
             CREATE TABLE sqlitebackups (id INTEGER PRIMARY KEY);",
            DatabaseType::SQLite,
        );
        let names: Vec<&str> = schema.tables.keys().map(String::as_str).collect();
        assert_eq!(names, ["posts", "sqlitebackups", "users"]);
    }

    #[test]
    fn unreadable_tables_and_empty_files_are_errors() {
        let err = parse_schema(
            "CREATE TABLE broken (id INT,,);",
            DatabaseType::PostgreSQL,
            "app",
            "public",
        )
        .unwrap_err()
        .to_string();
        assert!(
            err.contains("CREATE TABLE") && err.contains("broken"),
            "{err}"
        );
        let err = parse_schema("SET x = 1;", DatabaseType::PostgreSQL, "app", "public")
            .unwrap_err()
            .to_string();
        assert!(err.contains("no CREATE TABLE"), "{err}");
    }
}
