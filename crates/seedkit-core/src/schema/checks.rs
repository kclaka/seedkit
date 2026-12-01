use sqlparser::ast::{
    BinaryOperator, ColumnOption, Expr, InTarget, Statement, TableConstraint, UnaryOperator, Value,
};
use sqlparser::dialect::{Dialect, MySqlDialect, SQLiteDialect};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::Token;

use super::types::{CheckConstraint, ParsedCheck};

// PostgreSQL adds casts and parentheses when deparsing a literal IN list.
fn inner(expr: &Expr) -> &Expr {
    match expr {
        Expr::Nested(expr) | Expr::Cast { expr, .. } => inner(expr),
        _ => expr,
    }
}

fn literal(expr: &Expr) -> Option<String> {
    match inner(expr) {
        Expr::Value(v) => match &v.value {
            Value::SingleQuotedString(s) | Value::Number(s, _) => Some(s.clone()),
            Value::Boolean(b) => Some(b.to_string()),
            _ => None,
        },
        Expr::UnaryOp {
            op: UnaryOperator::Minus,
            expr,
        } if matches!(inner(expr), Expr::Value(v) if matches!(v.value, Value::Number(..))) => {
            Some(format!("-{}", literal(expr)?))
        }
        Expr::Prefixed { prefix, value } if prefix.value.starts_with('_') => literal(value),
        _ => None,
    }
}

fn membership(expr: &Expr) -> Option<ParsedCheck> {
    let (column, list): (_, &[Expr]) = match inner(expr) {
        Expr::In {
            expr,
            target: InTarget::List(list),
            negated: false,
            ..
        } => (expr, list),
        Expr::AnyOp {
            left,
            compare_op: BinaryOperator::Eq,
            right,
            ..
        } => {
            let Expr::Array(array) = inner(right) else {
                return None;
            };
            (left, &array.elem)
        }
        // PostgreSQL reduces a singleton IN to equality.
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Eq,
            right,
        } => (left, std::slice::from_ref(right.as_ref())),
        _ => return None,
    };
    let Expr::Identifier(name) = inner(column) else {
        return None;
    };
    Some(ParsedCheck::InValues {
        column: name.value.clone(),
        values: list.iter().map(literal).collect::<Option<_>>()?,
    })
}

fn parse_expression(dialect: &dyn Dialect, clause: &str) -> Option<Expr> {
    let mut parser = Parser::new(dialect).try_with_sql(clause).ok()?;
    let expr = parser.parse_expr().ok()?;
    if parser.peek_token().token != Token::EOF {
        return None;
    }
    Some(expr)
}

pub(super) fn parse_list(dialect: &dyn Dialect, clause: &str) -> Option<ParsedCheck> {
    membership(&parse_expression(dialect, clause)?)
}

pub(super) fn mysql_list(clause: &str) -> Option<ParsedCheck> {
    let dialect = MySqlDialect {};
    parse_list(&dialect, clause).or_else(|| {
        // MySQL 8.4's information_schema escapes the entire CHECK_CLAUSE as a
        // string literal, including its delimiters. Decode one layer with the
        // MySQL tokenizer so apostrophes and backslashes in labels survive.
        let Expr::Value(value) = parse_expression(&dialect, &format!("'{clause}'"))? else {
            return None;
        };
        let Value::SingleQuotedString(decoded) = value.value else {
            return None;
        };
        parse_list(&dialect, &decoded)
    })
}

pub(super) fn sqlite_lists(ddl: &str) -> Vec<CheckConstraint> {
    let Ok(statements) = Parser::parse_sql(&SQLiteDialect {}, ddl) else {
        return Vec::new();
    };
    let [Statement::CreateTable(table)] = statements.as_slice() else {
        return Vec::new();
    };
    let column_checks = table
        .columns
        .iter()
        .flat_map(|col| &col.options)
        .filter_map(|opt| {
            if let ColumnOption::Check(check) = &opt.option {
                Some((opt.name.as_ref().or(check.name.as_ref()), &check.expr))
            } else {
                None
            }
        });
    let table_checks = table.constraints.iter().filter_map(|constraint| {
        if let TableConstraint::Check(check) = constraint {
            Some((check.name.as_ref(), &check.expr))
        } else {
            None
        }
    });
    column_checks
        .chain(table_checks)
        .filter_map(|(name, expr)| {
            Some(CheckConstraint {
                name: name.map(|n| n.value.clone()),
                expression: expr.to_string(),
                parsed: Some(membership(expr)?),
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::{MySqlDialect, PostgreSqlDialect};
    #[test]
    fn decodes_escaped_mysql_catalog_text() {
        let catalog = r"(`status` in (_utf8mb4\'trialing\',_utf8mb4\'it\\\'s paused\'))";
        assert!(
            matches!(mysql_list(catalog), Some(ParsedCheck::InValues {values,..}) if values == ["trialing","it's paused"])
        );
    }

    #[test]
    fn reads_database_renderings_and_skips_nonliteral_checks() {
        let pg = PostgreSqlDialect {};
        for (dialect, sql) in [
            (
                &pg as &dyn Dialect,
                r#"(("Status")::text = ANY ((ARRAY['a,b'::varchar, 'it''s ok'::varchar])::text[]))"#,
            ),
            (
                &MySqlDialect {},
                "(`Status` in (_utf8mb4'a,b',_utf8mb4'it''s ok'))",
            ),
        ] {
            assert!(
                matches!(parse_list(dialect, sql), Some(ParsedCheck::InValues { column, values }) if column == "Status" && values == ["a,b","it's ok"])
            );
        }
        for expr in [
            "x NOT IN (1,2)",
            "x IN (1, other_column)",
            "x IN (1,2) OR y = 3",
        ] {
            assert!(parse_list(&pg, expr).is_none());
        }
    }
}
