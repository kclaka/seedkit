//! # Values for Structured PostgreSQL Types
//!
//! Arrays, intervals, XML, ranges, and points each have their own literal
//! syntax. A word from the semantic providers fails to parse ("malformed
//! array literal"), so these columns get values built for their type.

use std::borrow::Cow;

use chrono::Duration;
use fake::faker::lorem::en::Word;
use fake::Fake;
use indexmap::IndexMap;
use rand::Rng;

use crate::classify::semantic::SemanticType;
use crate::generate::locale::Locale;
use crate::generate::numeric::NumericFallback;
use crate::generate::providers::{generate_localized, generate_value};
use crate::generate::value::Value;
use crate::schema::types::{Column, DataType, DatabaseType};

/// PostgreSQL types whose values need a syntax SeedKit does not write: PostGIS
/// shapes, pgvector vectors, key-value stores, geometric types other than
/// `point`, multiranges and a few system types.
const POSTGRES_WITHOUT_GENERATOR: &[&str] = &[
    "geometry",
    "geography",
    "box2d",
    "box3d",
    "raster",
    "vector",
    "halfvec",
    "sparsevec",
    "hstore",
    "cube",
    "box",
    "circle",
    "line",
    "lseg",
    "path",
    "polygon",
    "int4multirange",
    "int8multirange",
    "nummultirange",
    "datemultirange",
    "tsmultirange",
    "tstzmultirange",
    "pg_lsn",
    "pg_snapshot",
    "txid_snapshot",
];

/// MySQL spatial types. Their values are built with functions such as
/// `ST_GeomFromText`, never written as a string.
const MYSQL_WITHOUT_GENERATOR: &[&str] = &[
    "geometry",
    "point",
    "linestring",
    "polygon",
    "multipoint",
    "multilinestring",
    "multipolygon",
    "geometrycollection",
    "geomcollection",
];

/// The type's name, if it is one SeedKit has no generator for. A word in
/// such a column is rejected by the database with an error that doesn't
/// name the cause, so names-v8 leaves the column to the database instead.
///
/// Only the types listed above count. An unfamiliar type may well take text,
/// as `citext`, `tsvector` and `ltree` do, and keeps its semantic value.
pub fn unsupported_type(
    column: &Column,
    database: DatabaseType,
    enums: &IndexMap<String, Vec<String>>,
) -> Option<String> {
    let known = match database {
        DatabaseType::PostgreSQL => POSTGRES_WITHOUT_GENERATOR,
        DatabaseType::MySQL => MYSQL_WITHOUT_GENERATOR,
        DatabaseType::SQLite => return None,
    };
    let declared = match &column.data_type {
        DataType::Unknown(name) => name.as_str(),
        // A live PostgreSQL database reports an extension type the way it
        // reports an enum, but without labels.
        DataType::Enum(name)
            if column.enum_values.is_none()
                && enums.get(name).is_none_or(|labels| labels.is_empty()) =>
        {
            name.as_str()
        }
        _ => return None,
    };
    // `public.geometry(Point,4326)` is still a geometry.
    let name = declared.rsplit('.').next().unwrap_or(declared);
    let name = name.split('(').next().unwrap_or(name).trim();
    let name = name.trim_matches('"').to_ascii_lowercase();
    known.contains(&name.as_str()).then_some(name)
}

/// What to tell someone whose column has such a type. A required column
/// stops the run; an optional one is left to the database.
pub fn unsupported_message(
    table: &str,
    column: &str,
    type_name: &str,
    database: DatabaseType,
    required: bool,
) -> String {
    let what = format!("{table}.{column} has type {type_name}, which SeedKit has no generator for");
    if !required {
        return format!("{what}. It is left to the database: NULL, or the column's default.");
    }
    // A MySQL spatial value can't be written as a quoted literal.
    let values = if database == DatabaseType::MySQL {
        String::new()
    } else {
        format!(
            "set [columns.\"{table}.{column}\"] values in seedkit.toml to literals the database accepts, "
        )
    };
    format!(
        "{what}, and the column is required. To continue, {values}give the column a default, make it nullable, or exclude {table}."
    )
}

/// A generator for a column whose type has structured literal syntax.
#[derive(Debug, Clone)]
pub enum TypedFallback {
    /// One-dimensional array; each row gets one to three elements.
    Array(Element),
    Interval,
    Xml,
    Range(RangeKind),
    Point,
    /// A PostgreSQL bit string of `min` to `max` bits.
    Bits {
        min: u32,
        max: u32,
    },
    /// PostgreSQL `time with time zone`.
    TimeTz,
    /// MySQL `YEAR`.
    Year,
}

/// What an array holds.
#[derive(Debug, Clone)]
pub enum Element {
    /// Values from the column's semantic type (`tags` -> tags), or words.
    Text,
    Number(NumericFallback),
    Boolean,
    Date,
    Timestamp,
    Uuid,
    Enum(Vec<String>),
    /// PostgreSQL bit strings of `min` to `max` bits.
    Bits {
        min: u32,
        max: u32,
    },
    /// An element type SeedKit cannot generate; the array stays empty.
    Unsupported,
}

#[derive(Debug, Clone, Copy)]
pub enum RangeKind {
    Integer,
    Numeric,
    Date,
    Timestamp,
}

impl TypedFallback {
    /// `enums` holds the database's enum types, for arrays of enum values.
    pub fn for_column(column: &Column, enums: &IndexMap<String, Vec<String>>) -> Option<Self> {
        match &column.data_type {
            DataType::Array(inner) => Some(Self::Array(Element::for_type(inner, enums))),
            DataType::Interval => Some(Self::Interval),
            DataType::Xml => Some(Self::Xml),
            DataType::Unknown(name) => match name.as_str() {
                "int4range" | "int8range" => Some(Self::Range(RangeKind::Integer)),
                "numrange" => Some(Self::Range(RangeKind::Numeric)),
                "daterange" => Some(Self::Range(RangeKind::Date)),
                "tsrange" | "tstzrange" => Some(Self::Range(RangeKind::Timestamp)),
                "point" => Some(Self::Point),
                _ => None,
            },
            _ => None,
        }
    }

    /// Types released generators filled with a word or a boolean, which the
    /// database rejects. Only checks-v7 and later generators use these, so
    /// released locks replay as they were made.
    pub fn since_checks_v7(column: &Column, database: DatabaseType) -> Option<Self> {
        let raw = column.raw_type.trim().to_ascii_lowercase();
        match database {
            DatabaseType::PostgreSQL => match raw.as_str() {
                "timetz" | "time with time zone" => Some(Self::TimeTz),
                // A schema file does not record the length, and one bit fits
                // every declared length.
                "bit varying" | "varbit" => Some(Self::Bits {
                    min: 1,
                    max: column.max_length.unwrap_or(1).max(1),
                }),
                // A schema file records BIT as boolean and is left as it was.
                "bit" => {
                    let length = column.max_length.unwrap_or(1).max(1);
                    Some(Self::Bits {
                        min: length,
                        max: length,
                    })
                }
                _ => None,
            },
            DatabaseType::MySQL => (raw == "year").then_some(Self::Year),
            DatabaseType::SQLite => None,
        }
    }

    /// PostgreSQL bit strings whose declared length `Column::bit_length`
    /// records: a column read from a schema file, or an array of them.
    /// checks-v7 saw `BIT(n)` in a schema file as a boolean, gave a varying
    /// string one bit and filled arrays with booleans or nothing, so only
    /// names-v8 and later generators use these.
    pub fn since_names_v8(column: &Column, database: DatabaseType) -> Option<Self> {
        let length = column
            .bit_length
            .filter(|_| database == DatabaseType::PostgreSQL)?
            .max(1);
        // BIT(n) holds exactly n bits, BIT VARYING(n) up to n.
        let bits = |element: &DataType| {
            let min = if *element == DataType::Boolean {
                length
            } else {
                1
            };
            (min, length)
        };
        Some(match &column.data_type {
            DataType::Array(inner) => {
                let (min, max) = bits(inner);
                Self::Array(Element::Bits { min, max })
            }
            scalar => {
                let (min, max) = bits(scalar);
                Self::Bits { min, max }
            }
        })
    }

    pub fn sample(
        &self,
        rng: &mut impl Rng,
        semantic: SemanticType,
        row_index: usize,
        base_time: chrono::NaiveDateTime,
        locale: Locale,
    ) -> Value {
        let text = |s: String| Value::String(Cow::Owned(s));
        match self {
            Self::Array(element) => {
                if matches!(element, Element::Unsupported) {
                    return Value::Array(Vec::new());
                }
                let len = rng.random_range(1..=3);
                Value::Array(
                    (0..len)
                        .map(|_| element.sample(rng, semantic, row_index, base_time, locale))
                        .collect(),
                )
            }
            Self::Interval => text(format!(
                "{} days {:02}:{:02}:00",
                rng.random_range(0..=365),
                rng.random_range(0..24),
                rng.random_range(0..60)
            )),
            Self::Xml => {
                let word: String = Word().fake_with_rng(rng);
                text(format!("<item>{}</item>", word.to_lowercase()))
            }
            Self::Range(RangeKind::Integer) => {
                let low = rng.random_range(0..1000);
                text(format!("[{low},{})", low + rng.random_range(1..=100)))
            }
            Self::Range(RangeKind::Numeric) => {
                let low = rng.random_range(0..100_000);
                let high = low + rng.random_range(1..=10_000);
                let decimal = |cents: i64| format!("{}.{:02}", cents / 100, cents % 100);
                text(format!("[{},{})", decimal(low), decimal(high)))
            }
            Self::Range(RangeKind::Date) => {
                let start = base_time.date() - Duration::days(rng.random_range(0..365));
                let end = start + Duration::days(rng.random_range(1..=30));
                text(format!("[{start},{end})"))
            }
            Self::Range(RangeKind::Timestamp) => {
                let start = base_time - Duration::seconds(rng.random_range(0..31_536_000));
                let end = start + Duration::minutes(rng.random_range(1..=4_320));
                let stamp = |t: chrono::NaiveDateTime| t.format("%Y-%m-%d %H:%M:%S").to_string();
                text(format!("[\"{}\",\"{}\")", stamp(start), stamp(end)))
            }
            Self::Bits { min, max } => text(bit_string(rng, *min, *max)),
            Self::TimeTz => generate_value(SemanticType::TimeOnly, rng, row_index, &[], base_time),
            Self::Year => {
                use chrono::Datelike;
                Value::Int(i64::from(base_time.year()) - rng.random_range(0..=60))
            }
            Self::Point => text(format!(
                "({:.4},{:.4})",
                rng.random_range(-180.0..180.0),
                rng.random_range(-90.0..90.0)
            )),
        }
    }
}

/// `min` to `max` random bits, as PostgreSQL writes a bit string.
fn bit_string(rng: &mut impl Rng, min: u32, max: u32) -> String {
    let length = rng.random_range(min..=max);
    (0..length)
        .map(|_| if rng.random_bool(0.5) { '1' } else { '0' })
        .collect()
}

impl Element {
    fn for_type(data_type: &DataType, enums: &IndexMap<String, Vec<String>>) -> Self {
        use DataType::*;
        match data_type {
            Char | VarChar | Text => Self::Text,
            SmallInt | Integer | BigInt | Float | Double | Numeric | Money => {
                let column =
                    Column::new("element".into(), data_type.clone(), data_type.to_string());
                NumericFallback::for_column(&column).map_or(Self::Unsupported, Self::Number)
            }
            Boolean => Self::Boolean,
            Date => Self::Date,
            Timestamp | TimestampTz => Self::Timestamp,
            Uuid => Self::Uuid,
            Enum(name) | Unknown(name) => enums
                .get(name)
                .filter(|labels| !labels.is_empty())
                .cloned()
                .map_or(Self::Unsupported, Self::Enum),
            _ => Self::Unsupported,
        }
    }

    fn sample(
        &self,
        rng: &mut impl Rng,
        semantic: SemanticType,
        row_index: usize,
        base_time: chrono::NaiveDateTime,
        locale: Locale,
    ) -> Value {
        match self {
            Self::Text if semantic != SemanticType::Unknown => {
                match generate_localized(locale, semantic, rng, row_index, &[], base_time) {
                    text @ Value::String(_) => text,
                    other => Value::String(Cow::Owned(other.to_string())),
                }
            }
            Self::Text => Value::String(Cow::Owned(Word().fake_with_rng(rng))),
            Self::Number(fallback) => fallback.sample(rng, &[]).unwrap_or(Value::Int(0)),
            Self::Boolean => Value::Bool(rng.random_bool(0.5)),
            Self::Date => generate_value(SemanticType::DateOnly, rng, row_index, &[], base_time),
            Self::Timestamp => {
                generate_value(SemanticType::Timestamp, rng, row_index, &[], base_time)
            }
            Self::Uuid => generate_value(SemanticType::Uuid, rng, row_index, &[], base_time),
            Self::Enum(labels) => Value::String(Cow::Owned(
                labels[rng.random_range(0..labels.len())].clone(),
            )),
            Self::Bits { min, max } => Value::String(Cow::Owned(bit_string(rng, *min, *max))),
            Self::Unsupported => Value::Null,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::classify::semantic::SemanticType;
    use crate::generate::locale::Locale;
    use crate::schema::types::{Column, DataType};
    use rand::{rngs::StdRng, SeedableRng};

    fn column(data_type: DataType, raw: &str) -> Column {
        Column::new("c".into(), data_type, raw.into())
    }

    fn base_time() -> chrono::NaiveDateTime {
        chrono::NaiveDate::from_ymd_opt(2026, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0)
            .unwrap()
    }

    fn samples(kind: &TypedFallback, semantic: SemanticType) -> Vec<Value> {
        let mut rng = StdRng::seed_from_u64(9);
        (0..50)
            .map(|i| kind.sample(&mut rng, semantic, i, base_time(), Locale::En))
            .collect()
    }

    fn text(value: &Value) -> &str {
        value.as_string().expect("a text value")
    }

    #[test]
    fn text_arrays_use_the_column_semantic_type_for_elements() {
        let col = column(DataType::Array(Box::new(DataType::Text)), "ARRAY");
        let kind = TypedFallback::for_column(&col, &Default::default()).unwrap();
        for value in samples(&kind, SemanticType::Tag) {
            let Value::Array(items) = value else {
                panic!("{value:?}")
            };
            assert!((1..=3).contains(&items.len()));
            assert!(items.iter().all(|i| matches!(i, Value::String(_))));
        }
    }

    #[test]
    fn integer_and_enum_arrays_hold_values_of_the_element_type() {
        let ints = column(DataType::Array(Box::new(DataType::Integer)), "ARRAY");
        let kind = TypedFallback::for_column(&ints, &Default::default()).unwrap();
        for value in samples(&kind, SemanticType::Unknown) {
            let Value::Array(items) = value else {
                panic!("{value:?}")
            };
            assert!(items
                .iter()
                .all(|i| matches!(i, Value::Int(n) if i32::try_from(*n).is_ok())));
        }

        let moods = column(
            DataType::Array(Box::new(DataType::from_raw("mood"))),
            "ARRAY",
        );
        let enums = [(
            "mood".to_string(),
            vec!["calm".to_string(), "busy".to_string()],
        )]
        .into_iter()
        .collect();
        let kind = TypedFallback::for_column(&moods, &enums).unwrap();
        for value in samples(&kind, SemanticType::Unknown) {
            let Value::Array(items) = value else {
                panic!("{value:?}")
            };
            assert!(items
                .iter()
                .all(|i| matches!(i.as_string(), Some("calm" | "busy"))));
        }
    }

    #[test]
    fn scalar_types_get_literals_their_type_parses() {
        let cases = [
            (
                column(DataType::Interval, "interval"),
                r"^\d+ days \d{2}:\d{2}:00$",
            ),
            (column(DataType::Xml, "xml"), r"^<item>[a-z]+</item>$"),
            (
                column(DataType::from_raw("int4range"), "int4range"),
                r"^\[\d+,\d+\)$",
            ),
            (
                column(DataType::from_raw("numrange"), "numrange"),
                r"^\[\d+\.\d{2},\d+\.\d{2}\)$",
            ),
            (
                column(DataType::from_raw("daterange"), "daterange"),
                r"^\[\d{4}-\d{2}-\d{2},\d{4}-\d{2}-\d{2}\)$",
            ),
            (
                column(DataType::from_raw("tstzrange"), "tstzrange"),
                r#"^\["\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}","\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}"\)$"#,
            ),
            (
                column(DataType::from_raw("point"), "point"),
                r"^\(-?\d+\.\d+,-?\d+\.\d+\)$",
            ),
        ];
        for (col, pattern) in cases {
            let kind = TypedFallback::for_column(&col, &Default::default())
                .unwrap_or_else(|| panic!("{} should be typed", col.raw_type));
            let re = regex::Regex::new(pattern).unwrap();
            for value in samples(&kind, SemanticType::Unknown) {
                assert!(re.is_match(text(&value)), "{}: {value:?}", col.raw_type);
            }
        }
    }

    #[test]
    fn ranges_are_never_empty() {
        let col = column(DataType::from_raw("int4range"), "int4range");
        let kind = TypedFallback::for_column(&col, &Default::default()).unwrap();
        for value in samples(&kind, SemanticType::Unknown) {
            let bounds: Vec<i64> = text(&value)
                .trim_matches(|c| c == '[' || c == ')')
                .split(',')
                .map(|n| n.parse().unwrap())
                .collect();
            assert!(bounds[0] < bounds[1], "{value:?}");
        }
    }

    #[test]
    fn ordinary_types_are_left_to_the_semantic_providers() {
        for data_type in [
            DataType::Text,
            DataType::Integer,
            DataType::Timestamp,
            DataType::Jsonb,
        ] {
            assert!(
                TypedFallback::for_column(&column(data_type, "x"), &Default::default()).is_none()
            );
        }
    }
}
