//! # Partial Index Predicates
//!
//! A partial unique index (`CREATE UNIQUE INDEX ... WHERE status = 'open'`)
//! constrains only the rows its WHERE clause matches. [`RowFilter`] evaluates
//! that clause against a generated row, with SQL's rule that a comparison
//! with NULL matches nothing.
//!
//! Understood: `=` and `<>` against a literal, `IN` / `NOT IN` lists,
//! `IS [NOT] NULL`, a bare boolean column, and `AND` / `OR` / `NOT`.
//! Anything else is reported as unsupported, and the caller enforces the
//! index on every row instead.

use indexmap::IndexMap;
use sqlparser::ast::{BinaryOperator, Expr, InTarget, UnaryOperator, Value as SqlValue};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use crate::generate::random::GeneratorVersion;
use crate::generate::value::Value;

/// A literal in a WHERE clause.
#[derive(Debug, Clone, PartialEq)]
pub enum Literal {
    Text(String),
    Number(f64),
    Bool(bool),
}

/// A WHERE clause SeedKit can evaluate against a generated row.
#[derive(Debug, Clone, PartialEq)]
pub enum RowFilter {
    All(Vec<RowFilter>),
    Any(Vec<RowFilter>),
    Not(Box<RowFilter>),
    Equals {
        column: String,
        literal: Literal,
        negated: bool,
    },
    In {
        column: String,
        literals: Vec<Literal>,
        negated: bool,
    },
    IsNull {
        column: String,
        negated: bool,
    },
    /// A boolean column used as the condition: `WHERE active`.
    Column(String),
}

impl RowFilter {
    /// Parse a WHERE clause, or `None` if it uses anything unsupported.
    pub fn parse(predicate: &str) -> Option<Self> {
        // PostgreSQL's dialect also reads SQLite's and standard SQL's quoting,
        // and the casts PostgreSQL adds when it renders a predicate.
        let dialect = PostgreSqlDialect {};
        let mut parser = Parser::new(&dialect).try_with_sql(predicate).ok()?;
        let expr = parser.parse_expr().ok()?;
        if parser.peek_token().token != Token::EOF {
            return None;
        }
        Self::from_expr(&expr)
    }

    fn from_expr(expr: &Expr) -> Option<Self> {
        Some(match expr {
            Expr::Nested(inner) => return Self::from_expr(inner),
            Expr::BinaryOp {
                left,
                op: BinaryOperator::And,
                right,
            } => Self::All(vec![Self::from_expr(left)?, Self::from_expr(right)?]),
            Expr::BinaryOp {
                left,
                op: BinaryOperator::Or,
                right,
            } => Self::Any(vec![Self::from_expr(left)?, Self::from_expr(right)?]),
            Expr::UnaryOp {
                op: UnaryOperator::Not,
                expr,
            } => Self::Not(Box::new(Self::from_expr(expr)?)),
            Expr::BinaryOp { left, op, right }
                if matches!(op, BinaryOperator::Eq | BinaryOperator::NotEq) =>
            {
                let (column, literal) = match (column(left), literal(right)) {
                    (Some(c), Some(l)) => (c, l),
                    _ => (column(right)?, literal(left)?),
                };
                Self::Equals {
                    column,
                    literal,
                    negated: *op == BinaryOperator::NotEq,
                }
            }
            Expr::In {
                expr,
                target: InTarget::List(list),
                negated,
                ..
            } => Self::In {
                column: column(expr)?,
                literals: list.iter().map(literal).collect::<Option<_>>()?,
                negated: *negated,
            },
            Expr::IsNull(expr) => Self::IsNull {
                column: column(expr)?,
                negated: false,
            },
            Expr::IsNotNull(expr) => Self::IsNull {
                column: column(expr)?,
                negated: true,
            },
            other => Self::Column(column(other)?),
        })
    }

    /// Whether the row matches. Unknown (NULL) results do not match.
    pub fn matches(&self, row: &IndexMap<String, Value>) -> bool {
        self.matches_for(row, GeneratorVersion::default())
    }

    pub(super) fn matches_for(
        &self,
        row: &IndexMap<String, Value>,
        version: GeneratorVersion,
    ) -> bool {
        self.eval(row, version) == Some(true)
    }

    /// SQL three-valued logic: `None` is unknown.
    fn eval(&self, row: &IndexMap<String, Value>, version: GeneratorVersion) -> Option<bool> {
        match self {
            Self::All(parts) => {
                // FALSE dominates UNKNOWN in either operand order.
                let mut result = Some(true);
                for part in parts {
                    match part.eval(row, version) {
                        Some(false) => return Some(false),
                        // Older generators stopped at the first unknown operand.
                        None if !version.uses_constraints() => return None,
                        None => result = None,
                        Some(true) => {}
                    }
                }
                result
            }
            Self::Any(parts) => {
                let results: Vec<_> = parts.iter().map(|p| p.eval(row, version)).collect();
                if results.contains(&Some(true)) {
                    Some(true)
                } else if results.contains(&None) {
                    None
                } else {
                    Some(false)
                }
            }
            Self::Not(inner) => inner.eval(row, version).map(|b| !b),
            Self::Equals {
                column,
                literal,
                negated,
            } => equals(lookup(row, column)?, literal).map(|eq| eq != *negated),
            Self::In {
                column,
                literals,
                negated,
            } => {
                let value = lookup(row, column)?;
                let found = literals
                    .iter()
                    .map(|l| equals(value, l))
                    .collect::<Option<Vec<_>>>()?
                    .contains(&true);
                Some(found != *negated)
            }
            Self::IsNull { column, negated } => {
                let null = row_value(row, column).is_none_or(Value::is_null);
                Some(null != *negated)
            }
            Self::Column(column) => match lookup(row, column)? {
                Value::Bool(b) => Some(*b),
                Value::Int(i) => Some(*i != 0),
                _ => None,
            },
        }
    }
}

fn column(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Nested(inner) | Expr::Cast { expr: inner, .. } => column(inner),
        Expr::Identifier(name) => Some(name.value.clone()),
        Expr::CompoundIdentifier(parts) => parts.last().map(|p| p.value.clone()),
        _ => None,
    }
}

fn literal(expr: &Expr) -> Option<Literal> {
    match expr {
        Expr::Nested(inner) | Expr::Cast { expr: inner, .. } => literal(inner),
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } => match literal(expr)? {
            Literal::Number(n) => Some(Literal::Number(-n)),
            _ => None,
        },
        Expr::Value(value) => match &value.value {
            SqlValue::SingleQuotedString(s) => Some(Literal::Text(s.clone())),
            SqlValue::Number(n, _) => n.parse().ok().map(Literal::Number),
            SqlValue::Boolean(b) => Some(Literal::Bool(*b)),
            _ => None,
        },
        _ => None,
    }
}

/// The row's value for a column, matching the name exactly or ignoring case.
fn row_value<'a>(row: &'a IndexMap<String, Value>, column: &str) -> Option<&'a Value> {
    row.get(column).or_else(|| {
        row.iter()
            .find(|(name, _)| name.eq_ignore_ascii_case(column))
            .map(|(_, v)| v)
    })
}

/// A non-NULL value, or `None` (unknown) for NULL or a missing column.
fn lookup<'a>(row: &'a IndexMap<String, Value>, column: &str) -> Option<&'a Value> {
    row_value(row, column).filter(|v| !v.is_null())
}

fn equals(value: &Value, literal: &Literal) -> Option<bool> {
    let truthy = |s: &str| {
        matches!(
            s.to_ascii_lowercase().as_str(),
            "t" | "true" | "1" | "y" | "yes"
        )
    };
    Some(match (value, literal) {
        (Value::String(s), Literal::Text(t)) => s == t,
        (Value::String(s), Literal::Number(n)) => s.parse::<f64>().ok()? == *n,
        (Value::String(s), Literal::Bool(b)) => truthy(s) == *b,
        (Value::Int(i), Literal::Number(n)) => *i as f64 == *n,
        (Value::Int(i), Literal::Text(t)) => t.parse::<f64>().ok()? == *i as f64,
        (Value::Int(i), Literal::Bool(b)) => (*i != 0) == *b,
        (Value::Float(f), Literal::Number(n)) => f == n,
        (Value::Float(f), Literal::Text(t)) => t.parse::<f64>().ok()? == *f,
        // SQLite and MySQL store booleans as 0 and 1.
        (Value::Bool(v), Literal::Bool(b)) => v == b,
        (Value::Bool(v), Literal::Number(n)) => (*v as i64 as f64) == *n,
        (Value::Bool(v), Literal::Text(t)) => truthy(t) == *v,
        (other, Literal::Text(t)) => other.to_string() == *t,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn row(values: &[(&str, Value)]) -> IndexMap<String, Value> {
        values
            .iter()
            .map(|(k, v)| (k.to_string(), v.clone()))
            .collect()
    }

    fn text(s: &str) -> Value {
        Value::String(s.to_string().into())
    }

    #[test]
    fn equality_reads_each_database_rendering() {
        // SQLite as written, and PostgreSQL's rendering with a cast.
        for predicate in [
            "status = 'open'",
            "(status = 'open'::text)",
            "'open' = \"status\"",
        ] {
            let filter = RowFilter::parse(predicate).unwrap_or_else(|| panic!("{predicate}"));
            assert!(
                filter.matches(&row(&[("status", text("open"))])),
                "{predicate}"
            );
            assert!(
                !filter.matches(&row(&[("status", text("closed"))])),
                "{predicate}"
            );
        }
    }

    #[test]
    fn nulls_never_match_a_comparison() {
        let filter = RowFilter::parse("status <> 'open'").unwrap();
        assert!(filter.matches(&row(&[("status", text("closed"))])));
        assert!(!filter.matches(&row(&[("status", Value::Null)])));
        let not_deleted = RowFilter::parse("deleted_at IS NULL").unwrap();
        assert!(not_deleted.matches(&row(&[("deleted_at", Value::Null)])));
        assert!(!not_deleted.matches(&row(&[("deleted_at", Value::Int(1))])));
    }

    #[test]
    fn combines_conditions_and_reads_booleans() {
        let filter =
            RowFilter::parse("active AND (kind IN ('a', 'b') OR priority = 1) AND NOT archived")
                .unwrap();
        let base = [
            ("active", Value::Bool(true)),
            ("kind", text("c")),
            ("priority", Value::Int(1)),
            ("archived", Value::Int(0)),
        ];
        assert!(filter.matches(&row(&base)));
        let mut archived = base.clone();
        archived[3] = ("archived", Value::Int(1));
        assert!(!filter.matches(&row(&archived)));
        let mut inactive = base.clone();
        inactive[0] = ("active", Value::Bool(false));
        assert!(!filter.matches(&row(&inactive)));
    }

    #[test]
    fn unsupported_predicates_are_reported() {
        assert!(RowFilter::parse("lower(code) = code").is_none());
        assert!(RowFilter::parse("amount > 10").is_none());
        assert!(RowFilter::parse("CREATE INDEX x ON t(a)").is_none());
    }
}
