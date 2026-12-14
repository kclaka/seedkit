use std::borrow::Cow;

use chrono::{NaiveDate, NaiveDateTime, NaiveTime};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// A generated value for a database column.
///
/// The `String` variant uses `Cow<'static, str>` so that values drawn from
/// static lookup tables (statuses, currencies, departments, etc.) can be held
/// as zero-cost `&'static str` borrows, while dynamically generated values
/// (emails, usernames, formatted strings) are stored as owned `String`s.
/// At 10M+ rows this eliminates millions of unnecessary heap allocations.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum Value {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    String(Cow<'static, str>),
    Timestamp(NaiveDateTime),
    Date(NaiveDate),
    Time(NaiveTime),
    Uuid(Uuid),
    Json(serde_json::Value),
    Bytes(Vec<u8>),
    /// One-dimensional PostgreSQL array.
    Array(Vec<Value>),
}

use crate::schema::types::DatabaseType;
use std::fmt::{self, Display, Formatter};

pub(crate) struct SqlLiteral<'a>(&'a Value, DatabaseType);

fn quoted(f: &mut Formatter<'_>, s: &str) -> fmt::Result {
    f.write_str("'")?;
    let mut parts = s.split('\'');
    f.write_str(parts.next().unwrap_or_default())?;
    for part in parts {
        f.write_str("''")?;
        f.write_str(part)?;
    }
    f.write_str("'")
}

impl Display for SqlLiteral<'_> {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        let Self(value, db) = *self;
        match value {
            Value::Null => f.write_str("NULL"),
            Value::Bool(b) if db == DatabaseType::MySQL => f.write_str(if *b { "1" } else { "0" }),
            Value::Bool(b) => f.write_str(if *b { "TRUE" } else { "FALSE" }),
            Value::Int(i) => Display::fmt(i, f),
            Value::Float(v) if v.is_nan() => f.write_str("'NaN'"),
            Value::Float(v) if v.is_infinite() => f.write_str(if v.is_sign_positive() {
                "'Infinity'"
            } else {
                "'-Infinity'"
            }),
            Value::Float(v) => Display::fmt(v, f),
            Value::String(s) if db == DatabaseType::MySQL && s.contains(['\\', '\0']) => {
                write!(f, "CONVERT(X'{}' USING utf8mb4)", hex::encode(s.as_bytes()))
            }
            Value::String(s) if db == DatabaseType::SQLite && s.contains('\0') => {
                write!(f, "CAST(X'{}' AS TEXT)", hex::encode(s.as_bytes()))
            }
            Value::String(s) => quoted(f, s),
            Value::Timestamp(ts) => write!(f, "'{}'", ts.format("%Y-%m-%d %H:%M:%S")),
            Value::Date(d) => write!(f, "'{}'", d.format("%Y-%m-%d")),
            Value::Time(t) => write!(f, "'{}'", t.format("%H:%M:%S")),
            Value::Uuid(u) => write!(f, "'{u}'"),
            Value::Json(j) => {
                let text = j.to_string();
                if db == DatabaseType::MySQL && text.contains('\\') {
                    write!(
                        f,
                        "CONVERT(X'{}' USING utf8mb4)",
                        hex::encode(text.as_bytes())
                    )
                } else {
                    quoted(f, &text)
                }
            }
            Value::Array(items) => quoted(f, &pg_array_text(items)),
            Value::Bytes(b) if db == DatabaseType::PostgreSQL => {
                write!(f, "'\\x{}'", hex::encode(b))
            }
            Value::Bytes(b) => write!(f, "X'{}'", hex::encode(b)),
        }
    }
}

impl Value {
    pub(crate) fn literal(&self, db: DatabaseType) -> SqlLiteral<'_> {
        SqlLiteral(self, db)
    }

    pub fn to_sql_literal(&self, db: &DatabaseType) -> String {
        self.literal(*db).to_string()
    }

    /// Convert to a CSV-friendly string.
    pub fn to_csv_string(&self) -> String {
        match self {
            Value::Null => "".to_string(),
            Value::Bool(b) => b.to_string(),
            Value::Int(i) => i.to_string(),
            Value::Float(f) => f.to_string(),
            Value::String(s) => s.to_string(),
            Value::Timestamp(ts) => ts.format("%Y-%m-%d %H:%M:%S").to_string(),
            Value::Date(d) => d.format("%Y-%m-%d").to_string(),
            Value::Time(t) => t.format("%H:%M:%S").to_string(),
            Value::Uuid(u) => u.to_string(),
            Value::Json(j) => j.to_string(),
            Value::Bytes(b) => hex::encode(b),
            Value::Array(items) => pg_array_text(items),
        }
    }

    /// Get a string representation for uniqueness tracking.
    pub fn to_unique_key(&self) -> String {
        match self {
            Value::Null => "__NULL__".to_string(),
            Value::Bool(b) => b.to_string(),
            Value::Int(i) => i.to_string(),
            Value::Float(f) if *f == 0.0 => "0".into(),
            Value::Float(f) => f.to_string(),
            Value::String(s) => s.to_string(),
            Value::Timestamp(ts) => ts.to_string(),
            Value::Date(d) => d.to_string(),
            Value::Time(t) => t.to_string(),
            Value::Uuid(u) => u.to_string(),
            Value::Json(j) => j.to_string(),
            Value::Bytes(b) => hex::encode(b),
            Value::Array(items) => pg_array_text(items),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Value::Null)
    }

    pub fn as_int(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }

    pub fn as_string(&self) -> Option<&str> {
        match self {
            Value::String(s) => Some(s),
            _ => None,
        }
    }
}

impl std::fmt::Display for Value {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Value::Null => write!(f, "NULL"),
            Value::Bool(b) => write!(f, "{}", b),
            Value::Int(i) => write!(f, "{}", i),
            Value::Float(fl) => write!(f, "{}", fl),
            Value::String(s) => write!(f, "{}", s),
            Value::Timestamp(ts) => write!(f, "{}", ts),
            Value::Date(d) => write!(f, "{}", d),
            Value::Time(t) => write!(f, "{}", t),
            Value::Uuid(u) => write!(f, "{}", u),
            Value::Json(j) => write!(f, "{}", j),
            Value::Bytes(b) => write!(f, "{}", hex::encode(b)),
            Value::Array(items) => write!(f, "{}", pg_array_text(items)),
        }
    }
}

/// PostgreSQL array text, e.g. `{"a","b c",NULL,7}`. Every non-numeric
/// element is quoted, so commas, braces, and spaces stay inside it.
pub(crate) fn pg_array_text(items: &[Value]) -> String {
    let elements: Vec<String> = items
        .iter()
        .map(|item| match item {
            Value::Null => "NULL".to_owned(),
            Value::Int(_) | Value::Float(_) | Value::Bool(_) => item.to_csv_string(),
            other => format!(
                "\"{}\"",
                other
                    .to_csv_string()
                    .replace('\\', "\\\\")
                    .replace('"', "\\\"")
            ),
        })
        .collect();
    format!("{{{}}}", elements.join(","))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::types::DatabaseType;

    fn mixed() -> Value {
        Value::Array(vec![
            Value::String("a".into()),
            Value::String("b c".into()),
            Value::String("say \"hi\" \\ it's".into()),
            Value::Null,
            Value::Int(7),
        ])
    }

    #[test]
    fn arrays_render_as_postgres_array_literals() {
        assert_eq!(
            mixed().to_sql_literal(&DatabaseType::PostgreSQL),
            r#"'{"a","b c","say \"hi\" \\ it''s",NULL,7}'"#
        );
        assert_eq!(
            Value::Array(vec![]).to_sql_literal(&DatabaseType::PostgreSQL),
            "'{}'"
        );
        assert_eq!(
            mixed().to_csv_string(),
            r#"{"a","b c","say \"hi\" \\ it's",NULL,7}"#
        );
    }

    #[test]
    fn array_unique_keys_keep_element_boundaries() {
        let split = Value::Array(vec![Value::String("a,b".into())]);
        let pair = Value::Array(vec![Value::String("a".into()), Value::String("b".into())]);
        assert_ne!(split.to_unique_key(), pair.to_unique_key());
    }
}
