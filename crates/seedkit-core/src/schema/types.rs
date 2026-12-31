use indexmap::IndexMap;
use serde::{Deserialize, Serialize};
use std::fmt;

/// Top-level representation of a database schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DatabaseSchema {
    pub database_type: DatabaseType,
    pub database_name: String,
    pub tables: IndexMap<String, Table>,
    pub enums: IndexMap<String, Vec<String>>,
}

impl DatabaseSchema {
    pub fn new(database_type: DatabaseType, database_name: String) -> Self {
        Self {
            database_type,
            database_name,
            tables: IndexMap::new(),
            enums: IndexMap::new(),
        }
    }

    /// SQL table reference with separately quoted schema and table identifiers.
    pub fn quoted_table(&self, name: &str) -> String {
        let table = self.database_type.quote_identifier(name);
        if self.database_type == DatabaseType::PostgreSQL {
            if let Some(namespace) = self.tables.get(name).and_then(|t| t.schema_name.as_deref()) {
                return format!(
                    "{}.{}",
                    self.database_type.quote_identifier(namespace),
                    table
                );
            }
        }
        table
    }

    pub fn table_count(&self) -> usize {
        self.tables.len()
    }

    pub fn foreign_key_count(&self) -> usize {
        self.tables.values().map(|t| t.foreign_keys.len()).sum()
    }

    pub fn column_count(&self) -> usize {
        self.tables.values().map(|t| t.columns.len()).sum()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DatabaseType {
    PostgreSQL,
    MySQL,
    SQLite,
}

impl DatabaseType {
    pub fn quote_identifier(self, name: &str) -> String {
        let quote = if self == Self::MySQL { '`' } else { '"' };
        format!(
            "{quote}{}{quote}",
            name.replace(quote, &format!("{quote}{quote}"))
        )
    }
}

impl fmt::Display for DatabaseType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DatabaseType::PostgreSQL => write!(f, "PostgreSQL"),
            DatabaseType::MySQL => write!(f, "MySQL"),
            DatabaseType::SQLite => write!(f, "SQLite"),
        }
    }
}

/// Represents a database table with its columns, keys, and constraints.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Table {
    pub name: String,
    pub schema_name: Option<String>,
    pub columns: IndexMap<String, Column>,
    pub primary_key: Option<PrimaryKey>,
    pub foreign_keys: Vec<ForeignKey>,
    pub unique_constraints: Vec<UniqueConstraint>,
    pub check_constraints: Vec<CheckConstraint>,
}

impl Table {
    /// Relationships between tables in the same generation scope.
    pub fn local_foreign_keys(&self) -> impl Iterator<Item = &ForeignKey> {
        self.foreign_keys
            .iter()
            .filter(|fk| fk.referenced_schema.is_none())
    }

    pub fn new(name: String) -> Self {
        Self {
            name,
            schema_name: None,
            columns: IndexMap::new(),
            primary_key: None,
            foreign_keys: Vec::new(),
            unique_constraints: Vec::new(),
            check_constraints: Vec::new(),
        }
    }
}

/// IDs usually assigned by an ORM before an INSERT, absent from SQL defaults.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ClientId {
    Cuid,
    Cuid2,
    Uuid,
    UuidV7,
    Ulid,
    Nanoid(u8),
}

/// Represents a single column in a table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Column {
    pub name: String,
    pub data_type: DataType,
    pub raw_type: String,
    /// Older snapshots and non-MySQL sources do not record signedness.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mysql_unsigned: Option<bool>,
    pub nullable: bool,
    pub has_default: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub client_id: Option<ClientId>,
    /// Fingerprint the expression without recording literal defaults in locks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expression_hash: Option<String>,
    pub is_auto_increment: bool,
    /// Value is computed by the database from a generation expression.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub is_generated: bool,
    pub max_length: Option<u32>,
    /// The declared length of a PostgreSQL `BIT(n)` or `BIT VARYING(n)`
    /// column read from a schema file, or of the elements of an array of
    /// them from any source. Released versions recorded `BIT` as boolean
    /// there and dropped the length, so it is kept apart from `max_length`
    /// and the schema hash ignores it. Drift checks compare it when the lock
    /// recorded one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bit_length: Option<u32>,
    pub numeric_precision: Option<u32>,
    pub numeric_scale: Option<u32>,
    pub enum_values: Option<Vec<String>>,
    pub ordinal_position: u32,
}

impl Column {
    pub(crate) fn record_mysql_integer(&mut self, declared: &str) {
        if self.data_type.is_integer() {
            self.mysql_unsigned =
                Some(declared.split_ascii_whitespace().any(|s| {
                    s.eq_ignore_ascii_case("unsigned") || s.eq_ignore_ascii_case("zerofill")
                }));
        }
    }

    pub(crate) fn record_expression(&mut self, expression: &str) {
        use sha2::{Digest, Sha256};
        self.expression_hash = Some(hex::encode(Sha256::digest(expression.as_bytes())));
    }

    /// The type as its owner would declare it. `data_type` reads a
    /// PostgreSQL bit string as a boolean or an unknown type, so those are
    /// shown as `bit(8)` or `bit varying(5)`, with `[]` for an array.
    pub fn display_type(&self) -> String {
        let (element, array) = match &self.data_type {
            DataType::Array(inner) => (inner.as_ref(), "[]"),
            other => (other, ""),
        };
        let varying =
            matches!(element, DataType::Unknown(name) if name == "bit varying" || name == "varbit");
        let fixed = *element == DataType::Boolean
            && (self.bit_length.is_some() || self.raw_type.eq_ignore_ascii_case("bit"));
        if !varying && !fixed {
            return self.data_type.to_string();
        }
        let name = if varying { "bit varying" } else { "bit" };
        match self.bit_length.or(self.max_length) {
            Some(length) => format!("{name}({length}){array}"),
            None => format!("{name}{array}"),
        }
    }

    pub fn new(name: String, data_type: DataType, raw_type: String) -> Self {
        Self {
            name,
            data_type,
            raw_type,
            mysql_unsigned: None,
            nullable: true,
            has_default: false,
            client_id: None,
            expression_hash: None,
            is_auto_increment: false,
            is_generated: false,
            bit_length: None,
            max_length: None,
            numeric_precision: None,
            numeric_scale: None,
            enum_values: None,
            ordinal_position: 0,
        }
    }
}

/// Normalized data type enum covering all supported databases.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataType {
    /// Small integer (int2, smallint)
    SmallInt,
    /// Standard integer (int4, integer, int)
    Integer,
    /// Large integer (int8, bigint)
    BigInt,
    /// Single-precision float (float4, real)
    Float,
    /// Double-precision float (float8, double precision)
    Double,
    /// Exact numeric with precision/scale (numeric, decimal)
    Numeric,
    /// Fixed-length string (char)
    Char,
    /// Variable-length string (varchar, character varying)
    VarChar,
    /// Unbounded text (text)
    Text,
    /// Boolean
    Boolean,
    /// Date only
    Date,
    /// Time only
    Time,
    /// Timestamp without timezone
    Timestamp,
    /// Timestamp with timezone
    TimestampTz,
    /// UUID
    Uuid,
    /// JSON (json type)
    Json,
    /// Binary JSON (jsonb)
    Jsonb,
    /// Binary/blob data (bytea, blob)
    Binary,
    /// Array type (PostgreSQL arrays)
    Array(Box<DataType>),
    /// Database-specific enum type
    Enum(String),
    /// IP address (inet)
    Inet,
    /// MAC address
    MacAddr,
    /// XML
    Xml,
    /// Money type
    Money,
    /// Interval/duration
    Interval,
    /// Serial (auto-incrementing integer, PG)
    Serial,
    /// Big serial (auto-incrementing bigint, PG)
    BigSerial,
    /// Unknown or unrecognized type
    Unknown(String),
}

impl DataType {
    /// Parse a raw SQL type string into a normalized DataType.
    pub fn from_raw(raw: &str) -> Self {
        let normalized = raw.trim().to_lowercase();
        let normalized = normalized.as_str();

        // Handle array types first (PostgreSQL)
        if let Some(inner) = normalized.strip_suffix("[]") {
            return DataType::Array(Box::new(DataType::from_raw(inner)));
        }
        if let Some(inner) = normalized.strip_prefix('_') {
            if !inner.is_empty() {
                // PostgreSQL internal array type prefix
                return DataType::Array(Box::new(DataType::from_raw(inner)));
            }
        }

        match normalized {
            // Integer types
            "smallint" | "int2" | "smallserial" | "serial2" | "tinyint" => DataType::SmallInt,
            "integer" | "int" | "int4" | "mediumint" => DataType::Integer,
            "bigint" | "int8" => DataType::BigInt,
            "serial" | "serial4" => DataType::Serial,
            "bigserial" | "serial8" => DataType::BigSerial,

            // Float types
            "real" | "float4" | "float" => DataType::Float,
            "double precision" | "float8" | "double" => DataType::Double,

            // Numeric
            s if s.starts_with("numeric") || s.starts_with("decimal") => DataType::Numeric,

            // String types
            s if s.starts_with("character varying") || s.starts_with("varchar") => {
                DataType::VarChar
            }
            s if s.starts_with("char") || s.starts_with("character(") => DataType::Char,
            "text" | "tinytext" | "mediumtext" | "longtext" | "clob" => DataType::Text,

            // Boolean
            "boolean" | "bool" | "bit" => DataType::Boolean,

            // Date/time
            "date" => DataType::Date,
            "time" | "time without time zone" => DataType::Time,
            "timestamp" | "timestamp without time zone" | "datetime" => DataType::Timestamp,
            "timestamp with time zone" | "timestamptz" => DataType::TimestampTz,

            // UUID
            "uuid" => DataType::Uuid,

            // JSON
            "json" => DataType::Json,
            "jsonb" => DataType::Jsonb,

            // Binary
            "bytea" | "blob" | "tinyblob" | "mediumblob" | "longblob" | "binary" | "varbinary" => {
                DataType::Binary
            }

            // Network
            "inet" | "cidr" => DataType::Inet,
            "macaddr" | "macaddr8" => DataType::MacAddr,

            // Other
            "xml" => DataType::Xml,
            "money" => DataType::Money,
            "interval" => DataType::Interval,

            // Catch USER-DEFINED (enums) - handled by caller with enum name
            "user-defined" => DataType::Unknown("USER-DEFINED".to_string()),

            other => DataType::Unknown(other.to_string()),
        }
    }

    /// Returns true if this type represents an auto-incrementing sequence.
    pub fn is_serial(&self) -> bool {
        matches!(self, DataType::Serial | DataType::BigSerial)
    }

    /// Returns true if this type is a numeric type.
    pub fn is_numeric(&self) -> bool {
        matches!(
            self,
            DataType::SmallInt
                | DataType::Integer
                | DataType::BigInt
                | DataType::Float
                | DataType::Double
                | DataType::Numeric
                | DataType::Serial
                | DataType::BigSerial
                | DataType::Money
        )
    }

    /// Returns true if this type stores whole numbers only.
    pub fn is_integer(&self) -> bool {
        matches!(
            self,
            DataType::SmallInt
                | DataType::Integer
                | DataType::BigInt
                | DataType::Serial
                | DataType::BigSerial
        )
    }

    /// Returns true if this type is a string/text type.
    pub fn is_string(&self) -> bool {
        matches!(self, DataType::Char | DataType::VarChar | DataType::Text)
    }

    /// Returns true if this type is a temporal type.
    pub fn is_temporal(&self) -> bool {
        matches!(
            self,
            DataType::Date
                | DataType::Time
                | DataType::Timestamp
                | DataType::TimestampTz
                | DataType::Interval
        )
    }
}

impl fmt::Display for DataType {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DataType::SmallInt => write!(f, "smallint"),
            DataType::Integer => write!(f, "integer"),
            DataType::BigInt => write!(f, "bigint"),
            DataType::Float => write!(f, "real"),
            DataType::Double => write!(f, "double precision"),
            DataType::Numeric => write!(f, "numeric"),
            DataType::Char => write!(f, "char"),
            DataType::VarChar => write!(f, "varchar"),
            DataType::Text => write!(f, "text"),
            DataType::Boolean => write!(f, "boolean"),
            DataType::Date => write!(f, "date"),
            DataType::Time => write!(f, "time"),
            DataType::Timestamp => write!(f, "timestamp"),
            DataType::TimestampTz => write!(f, "timestamptz"),
            DataType::Uuid => write!(f, "uuid"),
            DataType::Json => write!(f, "json"),
            DataType::Jsonb => write!(f, "jsonb"),
            DataType::Binary => write!(f, "bytea"),
            DataType::Array(inner) => write!(f, "{}[]", inner),
            DataType::Enum(name) => write!(f, "enum({})", name),
            DataType::Inet => write!(f, "inet"),
            DataType::MacAddr => write!(f, "macaddr"),
            DataType::Xml => write!(f, "xml"),
            DataType::Money => write!(f, "money"),
            DataType::Interval => write!(f, "interval"),
            DataType::Serial => write!(f, "serial"),
            DataType::BigSerial => write!(f, "bigserial"),
            DataType::Unknown(s) => write!(f, "{}", s),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PrimaryKey {
    pub columns: Vec<String>,
    pub name: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ForeignKey {
    pub name: Option<String>,
    pub source_columns: Vec<String>,
    /// PostgreSQL parent namespace when it differs from the selected write schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub referenced_schema: Option<String>,
    pub referenced_table: String,
    pub referenced_columns: Vec<String>,
    pub on_delete: ForeignKeyAction,
    pub on_update: ForeignKeyAction,
    pub is_deferrable: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ForeignKeyAction {
    NoAction,
    Restrict,
    Cascade,
    SetNull,
    SetDefault,
}

impl ForeignKey {
    pub fn target_name(&self) -> String {
        match &self.referenced_schema {
            Some(ns) => format!("{ns}.{}", self.referenced_table),
            None => self.referenced_table.clone(),
        }
    }
}

impl ForeignKeyAction {
    pub fn parse_action(s: &str) -> Self {
        match s.to_uppercase().as_str() {
            "CASCADE" | "C" => ForeignKeyAction::Cascade,
            "SET NULL" | "N" => ForeignKeyAction::SetNull,
            "SET DEFAULT" | "D" => ForeignKeyAction::SetDefault,
            "RESTRICT" | "R" => ForeignKeyAction::Restrict,
            _ => ForeignKeyAction::NoAction,
        }
    }
}

impl fmt::Display for ForeignKeyAction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ForeignKeyAction::NoAction => write!(f, "NO ACTION"),
            ForeignKeyAction::Restrict => write!(f, "RESTRICT"),
            ForeignKeyAction::Cascade => write!(f, "CASCADE"),
            ForeignKeyAction::SetNull => write!(f, "SET NULL"),
            ForeignKeyAction::SetDefault => write!(f, "SET DEFAULT"),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UniqueConstraint {
    pub name: Option<String>,
    pub columns: Vec<String>,
    /// The WHERE clause of a partial unique index: the columns are unique
    /// only among rows that match it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub predicate: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckConstraint {
    pub name: Option<String>,
    pub expression: String,
    /// Parsed representation of the check constraint, if parseable.
    pub parsed: Option<ParsedCheck>,
    /// How released generators read the check, where that differs. In a
    /// PostgreSQL schema file they kept an unquoted name's case, so `B`
    /// meant the column "B" rather than b. Their locks replay with this
    /// reading, and the schema hash uses it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub released: Option<ParsedCheck>,
    /// A reading only checks-v7 and later generators apply, for a check
    /// `parsed` leaves to the database: a column order that allows equal
    /// values, or a minimum length written with `>=`. Released locks replay
    /// without it, and the schema hash ignores it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub extended: Option<ParsedCheck>,
}

/// Simple parsed representation of common CHECK constraints.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ParsedCheck {
    /// column >= value
    GreaterThanOrEqual { column: String, value: f64 },
    /// column > value
    GreaterThan { column: String, value: f64 },
    /// column <= value
    LessThanOrEqual { column: String, value: f64 },
    /// column < value
    LessThan { column: String, value: f64 },
    /// column BETWEEN low AND high
    Between { column: String, low: f64, high: f64 },
    /// length(column) > 0 or char_length(column) > 0
    MinLength { column: String, min: usize },
    /// column IN (val1, val2, ...)
    InValues { column: String, values: Vec<String> },
    /// column1 < column2 (e.g., start_date < end_date)
    ColumnLessThan {
        left: String,
        right: String,
        /// Written with `IS NULL` guards on the compared columns, as in
        /// `left_on IS NULL OR hired_on < left_on`. A CHECK already accepts
        /// the unknown result of comparing NULL, so the rule is the same.
        /// Released generators left these to the database: only domains-v6
        /// enforces them, and the schema hash ignores them.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        null_guard: bool,
        /// Compared through a cast that can reorder values, as in
        /// `CAST(a AS TEXT) < CAST(b AS TEXT)`: as text, '10' sorts before
        /// '9'. Released generators compared the stored values instead. Only
        /// they apply that rule, and the schema hash ignores the flag.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        reordering_cast: bool,
        /// `left <= right`: equal values pass. Only an extended reading
        /// sets this.
        #[serde(default, skip_serializing_if = "std::ops::Not::not")]
        or_equal: bool,
    },
}

impl ParsedCheck {
    /// The column names the check refers to.
    pub(crate) fn columns_mut(&mut self) -> Vec<&mut String> {
        match self {
            Self::GreaterThanOrEqual { column, .. }
            | Self::GreaterThan { column, .. }
            | Self::LessThanOrEqual { column, .. }
            | Self::LessThan { column, .. }
            | Self::Between { column, .. }
            | Self::MinLength { column, .. }
            | Self::InValues { column, .. } => vec![column],
            Self::ColumnLessThan { left, right, .. } => vec![left, right],
        }
    }
}
