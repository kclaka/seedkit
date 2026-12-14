use sqlparser::ast::{
    BinaryOperator, ColumnOption, Expr, InTarget, Statement, TableConstraint, UnaryOperator, Value,
};
use sqlparser::dialect::{Dialect, MySqlDialect, SQLiteDialect};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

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

fn column_name(expr: &Expr) -> Option<String> {
    match inner(expr) {
        Expr::Identifier(name) => Some(name.value.clone()),
        Expr::CompoundIdentifier(parts) => parts.last().map(|p| p.value.clone()),
        _ => None,
    }
}

fn number(expr: &Expr) -> Option<f64> {
    literal(expr)?.parse().ok()
}

/// One side of a numeric range: `(value, inclusive)`.
enum Bound {
    Low(f64, bool),
    High(f64, bool),
}

/// `column <op> number` or `number <op> column`.
fn comparison(expr: &Expr) -> Option<(String, Bound)> {
    let Expr::BinaryOp { left, op, right } = inner(expr) else {
        return None;
    };
    let (column, value, column_on_left) = match (column_name(left), number(right)) {
        (Some(column), Some(value)) => (column, value, true),
        _ => (column_name(right)?, number(left)?, false),
    };
    let bound = match (op, column_on_left) {
        (BinaryOperator::Gt, true) | (BinaryOperator::Lt, false) => Bound::Low(value, false),
        (BinaryOperator::GtEq, true) | (BinaryOperator::LtEq, false) => Bound::Low(value, true),
        (BinaryOperator::Lt, true) | (BinaryOperator::Gt, false) => Bound::High(value, false),
        (BinaryOperator::LtEq, true) | (BinaryOperator::GtEq, false) => Bound::High(value, true),
        _ => return None,
    };
    Some((column, bound))
}

/// Numeric bounds: `BETWEEN`, a single comparison, or two comparisons on one
/// column joined by `AND` (PostgreSQL stores `BETWEEN` that way). Exclusive
/// bounds become the nearest inclusive value, so integer columns round
/// inward.
fn range(expr: &Expr) -> Option<ParsedCheck> {
    match inner(expr) {
        Expr::Between {
            expr,
            negated: false,
            low,
            high,
        } => Some(ParsedCheck::Between {
            column: column_name(expr)?,
            low: number(low)?,
            high: number(high)?,
        }),
        Expr::BinaryOp {
            left,
            op: BinaryOperator::And,
            right,
        } => {
            let (column, first) = comparison(left)?;
            let (other, second) = comparison(right)?;
            if column != other {
                return None;
            }
            let (low, high) = match (first, second) {
                (Bound::Low(l, li), Bound::High(h, hi))
                | (Bound::High(h, hi), Bound::Low(l, li)) => (
                    if li { l } else { l.next_up() },
                    if hi { h } else { h.next_down() },
                ),
                _ => return None,
            };
            Some(ParsedCheck::Between { column, low, high })
        }
        _ => {
            let (column, bound) = comparison(expr)?;
            Some(match bound {
                Bound::Low(value, true) => ParsedCheck::GreaterThanOrEqual { column, value },
                Bound::Low(value, false) => ParsedCheck::GreaterThan { column, value },
                Bound::High(value, true) => ParsedCheck::LessThanOrEqual { column, value },
                Bound::High(value, false) => ParsedCheck::LessThan { column, value },
            })
        }
    }
}

/// Whether a cast keeps the order of the values it converts: to a number, a
/// date, a time or a timestamp. Text and other types can reorder them.
fn keeps_order(target: &sqlparser::ast::DataType) -> bool {
    use super::types::DataType;
    let name = target.to_string().to_ascii_lowercase();
    // MySQL casts integers to SIGNED or UNSIGNED.
    if name.starts_with("signed") || name.starts_with("unsigned") {
        return true;
    }
    let data_type = DataType::from_raw(&name);
    data_type.is_numeric()
        || matches!(
            data_type,
            DataType::Date | DataType::Time | DataType::Timestamp | DataType::TimestampTz
        )
}

/// A compared column, through any parentheses and casts, and whether a cast
/// can reorder its values. As text, '10' sorts before '9'.
fn compared_column(expr: &Expr) -> Option<(String, bool)> {
    match expr {
        Expr::Nested(expr) => compared_column(expr),
        Expr::Cast {
            expr, data_type, ..
        } => {
            let (name, reordering) = compared_column(expr)?;
            Some((name, reordering || !keeps_order(data_type)))
        }
        Expr::Identifier(name) => Some((name.value.clone(), false)),
        Expr::CompoundIdentifier(parts) => Some((parts.last()?.value.clone(), false)),
        _ => None,
    }
}

/// `left < right` between two columns, such as `start_date < end_date`.
fn column_order(expr: &Expr) -> Option<ParsedCheck> {
    let Expr::BinaryOp { left, op, right } = inner(expr) else {
        return None;
    };
    let ((left, left_cast), (right, right_cast)) =
        (compared_column(left)?, compared_column(right)?);
    let (left, right) = match op {
        BinaryOperator::Lt => (left, right),
        BinaryOperator::Gt => (right, left),
        _ => return None,
    };
    Some(ParsedCheck::ColumnLessThan {
        left,
        right,
        null_guard: false,
        reordering_cast: left_cast || right_cast,
    })
}

/// An expression without its parentheses, keeping any cast.
fn unparenthesized(expr: &Expr) -> &Expr {
    match expr {
        Expr::Nested(expr) => unparenthesized(expr),
        _ => expr,
    }
}

/// The operands of a chain of `OR`s, without their parentheses.
fn disjuncts<'a>(expr: &'a Expr, terms: &mut Vec<&'a Expr>) {
    match unparenthesized(expr) {
        Expr::BinaryOp {
            left,
            op: BinaryOperator::Or,
            right,
        } => {
            disjuncts(left, terms);
            disjuncts(right, terms);
        }
        term => terms.push(term),
    }
}

/// A column order with `IS NULL` guards on its own columns, such as
/// `left_on IS NULL OR hired_on < left_on`. Any other disjunction can accept
/// rows the order rejects, so the database alone validates it.
fn guarded_order(expr: &Expr) -> Option<ParsedCheck> {
    let mut terms = Vec::new();
    disjuncts(expr, &mut terms);
    let (guards, orders): (Vec<_>, Vec<_>) = terms
        .into_iter()
        .partition(|term| matches!(term, Expr::IsNull(_)));
    let ([order], false) = (orders.as_slice(), guards.is_empty()) else {
        return None;
    };
    // Released generators never parsed guarded orders, so none relies on
    // a reordering cast. SeedKit could not honor one.
    let Some(ParsedCheck::ColumnLessThan {
        left,
        right,
        reordering_cast: false,
        ..
    }) = column_order(order)
    else {
        return None;
    };
    // Match guards as the database resolves names: PostgreSQL folds unquoted
    // names, and MySQL and SQLite columns ignore case. Should a quoted name
    // differ, keeping the order still satisfies the check.
    guards
        .iter()
        .all(|guard| {
            matches!(guard, Expr::IsNull(operand)
            if column_name(operand).is_some_and(|c| {
                c.eq_ignore_ascii_case(&left) || c.eq_ignore_ascii_case(&right)
            }))
        })
        .then_some(ParsedCheck::ColumnLessThan {
            left,
            right,
            null_guard: true,
            reordering_cast: false,
        })
}

/// `length(column) > N`, or `char_length` / `character_length`.
fn min_length(expr: &Expr) -> Option<ParsedCheck> {
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Gt,
        right,
    } = inner(expr)
    else {
        return None;
    };
    let Expr::Function(function) = inner(left) else {
        return None;
    };
    let name = function.name.to_string().to_ascii_lowercase();
    if !matches!(name.as_str(), "length" | "char_length" | "character_length") {
        return None;
    }
    let sqlparser::ast::FunctionArguments::List(list) = &function.args else {
        return None;
    };
    let [sqlparser::ast::FunctionArg::Unnamed(sqlparser::ast::FunctionArgExpr::Expr(arg))] =
        list.args.as_slice()
    else {
        return None;
    };
    Some(ParsedCheck::MinLength {
        column: column_name(arg)?,
        min: literal(right)?.parse().ok()?,
    })
}

/// Interpret a parsed CHECK expression, if generation can honor it.
pub(super) fn parse_check_expr(expr: &Expr) -> Option<ParsedCheck> {
    membership(expr)
        .or_else(|| range(expr))
        .or_else(|| column_order(expr))
        .or_else(|| guarded_order(expr))
        .or_else(|| min_length(expr))
}

/// Parse a CHECK expression as a database renders it.
pub(super) fn parse_check(dialect: &dyn Dialect, clause: &str) -> Option<ParsedCheck> {
    parse_check_expr(&parse_expression(dialect, clause)?)
}

pub(super) fn mysql_check(clause: &str) -> Option<ParsedCheck> {
    let dialect = MySqlDialect {};
    parse_check(&dialect, clause).or_else(|| {
        // MySQL 8.4's information_schema escapes the entire CHECK_CLAUSE as a
        // string literal, including its delimiters. Decode one layer with the
        // MySQL tokenizer so apostrophes and backslashes in labels survive.
        let Expr::Value(value) = parse_expression(&dialect, &format!("'{clause}'"))? else {
            return None;
        };
        let Value::SingleQuotedString(decoded) = value.value else {
            return None;
        };
        parse_check(&dialect, &decoded)
    })
}

/// Find the closing parenthesis in the tokens after an opening one.
/// Parentheses in quoted names, literals and comments are not tokens.
pub(super) fn closing_paren(tokens: &[Token]) -> Option<usize> {
    let mut depth = 0;
    for (i, t) in tokens.iter().enumerate() {
        match t {
            Token::LParen => depth += 1,
            Token::RParen if depth == 0 => return Some(i),
            Token::RParen => depth -= 1,
            _ => {}
        }
    }
    None
}

// SQLite accepts table options (e.g. UNIQUE ON CONFLICT REPLACE) that
// sqlparser cannot parse. Isolate each AS (...) using top-level commas
// and table_xinfo's column order, then parse just its expression.
fn sqlite_generated_expressions(
    ddl: &str,
    columns: &mut indexmap::IndexMap<String, super::types::Column>,
) {
    let Ok(mut tokens) = Tokenizer::new(&SQLiteDialect {}, ddl).tokenize() else {
        return;
    };
    tokens.retain(|t| !matches!(t, Token::Whitespace(_)));
    let Some(open) = tokens.iter().position(|t| *t == Token::LParen) else {
        return;
    };
    let mut column = 0;
    let mut i = open + 1;
    while i < tokens.len() {
        match &tokens[i] {
            Token::RParen => break,
            Token::Comma => column += 1,
            Token::LParen => {
                let remaining = &tokens[i + 1..];
                let Some(end) = closing_paren(remaining) else {
                    break;
                };
                if matches!(&tokens[i - 1], Token::Word(w) if w.keyword == sqlparser::keywords::Keyword::AS)
                {
                    if let Some((_, col)) = columns
                        .get_index_mut(column)
                        .filter(|(_, c)| c.is_generated)
                    {
                        let raw = remaining[..end]
                            .iter()
                            .map(ToString::to_string)
                            .collect::<Vec<_>>()
                            .join(" ");
                        // A partial parse must not hide a change in the suffix.
                        let text = parse_expression(&SQLiteDialect {}, &raw)
                            .map(|expr| expr.to_string())
                            .unwrap_or(raw);
                        col.record_expression(&text);
                    }
                }
                i += end + 1;
            }
            _ => {}
        }
        i += 1;
    }
}

/// Every CHECK constraint in a SQLite `CREATE TABLE`. Ones generation can't
/// interpret are kept with `parsed: None`, so a change to them still counts
/// as schema drift.
pub(super) fn sqlite_checks(
    ddl: &str,
    columns: &mut indexmap::IndexMap<String, super::types::Column>,
) -> Vec<CheckConstraint> {
    let Ok(statements) = Parser::parse_sql(&SQLiteDialect {}, ddl) else {
        if columns.values().any(|c| c.is_generated) {
            sqlite_generated_expressions(ddl, columns);
        }
        return Vec::new();
    };
    let [Statement::CreateTable(table)] = statements.as_slice() else {
        return Vec::new();
    };
    // PRAGMA table_xinfo exposes the generated flag but not the expression.
    for def in &table.columns {
        if let Some(col) = columns.get_mut(&def.name.value) {
            for option in &def.options {
                if let ColumnOption::Generated {
                    generation_expr: Some(expr),
                    ..
                } = &option.option
                {
                    col.record_expression(&expr.to_string());
                }
            }
        }
    }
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
        .map(|(name, expr)| CheckConstraint {
            name: name.map(|n| n.value.clone()),
            expression: expr.to_string(),
            parsed: parse_check_expr(expr),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlparser::dialect::{MySqlDialect, PostgreSqlDialect, SQLiteDialect};
    #[test]
    fn parses_between_and_how_each_database_renders_it() {
        let pg = PostgreSqlDialect {};
        for (dialect, sql) in [
            (&pg as &dyn Dialect, "age BETWEEN 3 AND 6"),
            // PostgreSQL stores BETWEEN as a conjunction.
            (&pg, "((age >= 3) AND (age <= 6))"),
            (&pg, "3 <= age AND age <= 6"),
            (&MySqlDialect {}, "(`age` between 3 and 6)"),
            (&SQLiteDialect {}, "age BETWEEN 3 AND 6"),
        ] {
            assert!(
                matches!(parse_check(dialect, sql), Some(ParsedCheck::Between { ref column, low, high }) if column == "age" && low == 3.0 && high == 6.0),
                "{sql}"
            );
        }
        // Exclusive bounds become the nearest inclusive ones.
        let Some(ParsedCheck::Between { low, high, .. }) =
            parse_check(&pg, "(age > 3) AND (age < 6)")
        else {
            panic!("exclusive range not parsed");
        };
        assert!(low > 3.0 && low < 3.001 && high < 6.0 && high > 5.999);
        // Not a single range on one column.
        assert!(parse_check(&pg, "age NOT BETWEEN 3 AND 6").is_none());
        assert!(parse_check(&pg, "age >= 3 AND height <= 6").is_none());
    }

    #[test]
    fn parses_comparisons_through_casts_and_in_either_order() {
        let pg = PostgreSqlDialect {};
        // PostgreSQL casts the literal when the column is numeric.
        assert!(
            matches!(parse_check(&pg, "(price > (0)::numeric)"), Some(ParsedCheck::GreaterThan { ref column, value }) if column == "price" && value == 0.0)
        );
        assert!(
            matches!(parse_check(&pg, "100 < age"), Some(ParsedCheck::GreaterThan { ref column, value }) if column == "age" && value == 100.0)
        );
        assert!(
            matches!(parse_check(&pg, "(balance >= (- 5))"), Some(ParsedCheck::GreaterThanOrEqual { value, .. }) if value == -5.0)
        );
        assert!(
            matches!(parse_check(&pg, "(start_date < end_date)"), Some(ParsedCheck::ColumnLessThan { ref left, ref right, null_guard: false, .. }) if left == "start_date" && right == "end_date")
        );
        assert!(
            matches!(parse_check(&pg, "(length(name) > 0)"), Some(ParsedCheck::MinLength { ref column, min: 0 }) if column == "name")
        );
    }

    #[test]
    fn null_guards_on_compared_columns_reduce_to_the_column_order() {
        let pg = PostgreSqlDialect {};
        let mysql = MySqlDialect {};
        for (dialect, sql) in [
            (&pg as &dyn Dialect, "left_on IS NULL OR hired_on < left_on"),
            // pg_get_constraintdef parenthesizes every operand.
            (&pg, "((left_on IS NULL) OR (hired_on < left_on))"),
            (&mysql, "((`left_on` is null) or (`hired_on` < `left_on`))"),
            (&pg, "hired_on < left_on OR left_on IS NULL"),
            (&pg, "hired_on IS NULL OR hired_on < left_on"),
            (&pg, "left_on IS NULL OR left_on > hired_on"),
            (
                &pg,
                "hired_on IS NULL OR left_on IS NULL OR hired_on < left_on",
            ),
            // Unquoted names fold in PostgreSQL. MySQL and SQLite columns
            // ignore case.
            (&pg, "LEFT_ON IS NULL OR hired_on < left_on"),
            (&mysql, "(`LEFT_ON` is null) or (`hired_on` < `left_on`)"),
        ] {
            assert!(
                matches!(
                    parse_check(dialect, sql),
                    Some(ParsedCheck::ColumnLessThan { ref left, ref right, .. })
                        if left == "hired_on" && right == "left_on"
                ),
                "{sql}"
            );
        }
        // A guard on another column, a non-NULL test or a second comparison
        // changes the meaning. Leave those to the database.
        for sql in [
            "status IS NULL OR hired_on < left_on",
            "left_on IS NOT NULL OR hired_on < left_on",
            "left_on IS NULL OR status = 'gone'",
            "left_on IS NULL OR hired_on < left_on OR hired_on > 5",
            "left_on IS NULL OR left_on IS NULL",
            "left_on IS NULL AND hired_on < left_on",
        ] {
            assert!(parse_check(&pg, sql).is_none(), "{sql}");
        }
    }

    #[test]
    fn casts_that_can_reorder_values_are_marked() {
        // As text, '10' sorts before '9'. Numeric and temporal casts keep the
        // order. The renderings are PostgreSQL's and MySQL's catalog text.
        let pg = PostgreSqlDialect {};
        let mysql = MySqlDialect {};
        for (dialect, sql, reordering) in [
            (
                &pg as &dyn Dialect,
                "CAST(a AS TEXT) < CAST(b AS TEXT)",
                true,
            ),
            (&pg, "((a)::text < (b)::text)", true),
            (&mysql, "CAST(a AS CHAR) < CAST(b AS CHAR)", true),
            (&pg, "((a)::numeric < b)", false),
            (&pg, "((a)::timestamp without time zone < b)", false),
            (&mysql, "(cast(`a` as signed) < cast(`b` as signed))", false),
            (&pg, "((b IS NULL) OR ((a)::numeric < b))", false),
        ] {
            assert!(
                matches!(
                    parse_check(dialect, sql),
                    Some(ParsedCheck::ColumnLessThan { ref left, ref right, reordering_cast, .. })
                        if left == "a" && right == "b" && reordering_cast == reordering
                ),
                "{sql}: {:?}",
                parse_check(dialect, sql)
            );
        }
        // MySQL's catalog adds a character set the parser does not read, so
        // the database validates that rendering, as it did in v2.6.0.
        assert!(mysql_check(
            "(cast(`a` as char charset latin1) < cast(`b` as char charset latin1))"
        )
        .is_none());
        // A guarded order SeedKit could not honor stays with the database.
        for sql in [
            "b IS NULL OR CAST(a AS TEXT) < CAST(b AS TEXT)",
            "((b IS NULL) OR ((a)::text < (b)::text))",
            "b IS NULL OR lower(a) < lower(b)",
        ] {
            assert!(parse_check(&pg, sql).is_none(), "{sql}");
        }
    }

    #[test]
    fn sqlite_keeps_every_check_constraint() {
        let checks = sqlite_checks(
            "CREATE TABLE t (
                age INT CHECK (age BETWEEN 3 AND 6),
                code TEXT CHECK (lower(code) = code),
                status TEXT,
                CONSTRAINT known_status CHECK (status IN ('a', 'b'))
            )",
            &mut Default::default(),
        );
        let summary: Vec<(String, bool)> = checks
            .iter()
            .map(|c| (c.expression.clone(), c.parsed.is_some()))
            .collect();
        assert_eq!(
            summary,
            [
                ("age BETWEEN 3 AND 6".to_string(), true),
                // Kept for drift detection even though generation can't use it.
                ("lower(code) = code".to_string(), false),
                ("status IN ('a', 'b')".to_string(), true),
            ]
        );
        assert_eq!(checks[2].name.as_deref(), Some("known_status"));
    }

    #[test]
    fn decodes_escaped_mysql_catalog_text() {
        let catalog = r"(`status` in (_utf8mb4\'trialing\',_utf8mb4\'it\\\'s paused\'))";
        assert!(
            matches!(mysql_check(catalog), Some(ParsedCheck::InValues {values,..}) if values == ["trialing","it's paused"])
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
                matches!(parse_check(dialect, sql), Some(ParsedCheck::InValues { column, values }) if column == "Status" && values == ["a,b","it's ok"])
            );
        }
        for expr in [
            "x NOT IN (1,2)",
            "x IN (1, other_column)",
            "x IN (1,2) OR y = 3",
        ] {
            assert!(parse_check(&pg, expr).is_none());
        }
    }
}
