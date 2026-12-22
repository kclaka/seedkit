use indexmap::IndexMap;
use sqlparser::ast::{
    BinaryOperator, ColumnOption, Expr, Ident, InTarget, Statement, TableConstraint, UnaryOperator,
    Value,
};
use sqlparser::dialect::{Dialect, MySqlDialect, PostgreSqlDialect, SQLiteDialect};
use sqlparser::parser::Parser;
use sqlparser::tokenizer::{Token, Tokenizer};

use super::types::{CheckConstraint, Column, DatabaseType, ParsedCheck};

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

fn membership(expr: &Expr, scope: Scope) -> Option<ParsedCheck> {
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
        column: scope.name(name),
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

fn column_ident(expr: &Expr) -> Option<&Ident> {
    match inner(expr) {
        Expr::Identifier(name) => Some(name),
        Expr::CompoundIdentifier(parts) => parts.last(),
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
fn comparison(expr: &Expr) -> Option<(&Ident, Bound)> {
    let Expr::BinaryOp { left, op, right } = inner(expr) else {
        return None;
    };
    let (column, value, column_on_left) = match (column_ident(left), number(right)) {
        (Some(column), Some(value)) => (column, value, true),
        _ => (column_ident(right)?, number(left)?, false),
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
fn range(expr: &Expr, scope: Scope) -> Option<ParsedCheck> {
    match inner(expr) {
        Expr::Between {
            expr,
            negated: false,
            low,
            high,
        } => Some(ParsedCheck::Between {
            column: scope.name(column_ident(expr)?),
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
            // Released generators compared the names as written. Keep that,
            // so both readings parse the same checks.
            if column.value != other.value {
                return None;
            }
            let column = scope.name(column);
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
            let column = scope.name(column);
            Some(match bound {
                Bound::Low(value, true) => ParsedCheck::GreaterThanOrEqual { column, value },
                Bound::Low(value, false) => ParsedCheck::GreaterThan { column, value },
                Bound::High(value, true) => ParsedCheck::LessThanOrEqual { column, value },
                Bound::High(value, false) => ParsedCheck::LessThan { column, value },
            })
        }
    }
}

/// What the parser knows about the table a CHECK belongs to: its database,
/// which decides how names resolve, and its columns' types.
#[derive(Clone, Copy)]
pub(super) struct Scope<'a> {
    pub database: DatabaseType,
    pub columns: Option<&'a IndexMap<String, Column>>,
    /// Name columns as released generators did: as written.
    pub released: bool,
}

impl<'a> Scope<'a> {
    pub fn new(database: DatabaseType, columns: &'a IndexMap<String, Column>) -> Self {
        Self {
            database,
            columns: Some(columns),
            released: false,
        }
    }

    /// The same table, read as released generators read it.
    pub fn released(self) -> Self {
        Self {
            released: true,
            ..self
        }
    }

    /// The name a check records for a column reference.
    fn name(self, column: &Ident) -> String {
        if self.released {
            column.value.clone()
        } else {
            self.resolved(column)
        }
    }

    fn dialect(self) -> Box<dyn Dialect> {
        match self.database {
            DatabaseType::PostgreSQL => Box::new(PostgreSqlDialect {}),
            DatabaseType::MySQL => Box::new(MySqlDialect {}),
            DatabaseType::SQLite => Box::new(SQLiteDialect {}),
        }
    }

    /// Whether two identifiers name the same column. PostgreSQL folds an
    /// unquoted name to lower case and keeps a quoted one. MySQL and SQLite
    /// compare column names ignoring case.
    fn same_column(self, a: &Ident, b: &Ident) -> bool {
        match self.database {
            DatabaseType::PostgreSQL => folded(a) == folded(b),
            DatabaseType::MySQL | DatabaseType::SQLite => a.value.eq_ignore_ascii_case(&b.value),
        }
    }

    /// The declared name of the column an identifier names. Without the
    /// table's columns, the spelling the database would resolve it to.
    fn resolved(self, name: &Ident) -> String {
        match self.column(name) {
            Some(column) => column.name.clone(),
            None if self.database == DatabaseType::PostgreSQL => folded(name).into_owned(),
            None => name.value.clone(),
        }
    }

    /// The column an identifier names, if the table declares it.
    fn column(self, name: &Ident) -> Option<&'a Column> {
        let columns = self.columns?;
        if self.database == DatabaseType::PostgreSQL {
            return columns.get(folded(name).as_ref());
        }
        columns.get(&name.value).or_else(|| {
            let mut matches = columns
                .values()
                .filter(|c| c.name.eq_ignore_ascii_case(&name.value));
            match (matches.next(), matches.next()) {
                (Some(only), None) => Some(only),
                _ => None,
            }
        })
    }
}

/// A PostgreSQL identifier as the catalog stores it.
fn folded(name: &Ident) -> std::borrow::Cow<'_, str> {
    if name.quote_style.is_some() {
        name.value.as_str().into()
    } else {
        name.value.to_ascii_lowercase().into()
    }
}

/// Whether casting the column to `target` keeps the strict order of its
/// values: the same type, or a widening that keeps every value distinct.
/// Anything else, including a column of unknown type, is left to the database.
fn keeps_order(scope: Scope, column: &Ident, target: &sqlparser::ast::DataType) -> bool {
    use super::types::DataType::*;
    let Some(source) = scope.column(column) else {
        return false;
    };
    let target = target.to_string().to_ascii_lowercase();
    let from = &source.data_type;
    let unsigned = source.mysql_unsigned == Some(true);
    if scope.database == DatabaseType::MySQL {
        // MySQL converts to 64-bit integers. UNSIGNED wraps negative values.
        if target.starts_with("signed") {
            return from.is_integer() && !(unsigned && *from == BigInt);
        }
        if target.starts_with("unsigned") {
            return from.is_integer() && unsigned;
        }
    }
    // A length, precision or scale can round or truncate.
    if target.contains('(') {
        return false;
    }
    let to = super::types::DataType::from_raw(&target);
    let widening = matches!(
        (from, &to),
        (SmallInt, SmallInt | Integer | BigInt)
            | (Integer | Serial, Integer | BigInt)
            | (BigInt | BigSerial, BigInt)
            | (Float, Float | Double)
            | (Double, Double)
    );
    widening
        || match scope.database {
            DatabaseType::PostgreSQL => matches!(
                (from, &to),
                (
                    SmallInt | Integer | Serial | BigInt | BigSerial | Numeric,
                    Numeric
                ) | (SmallInt | Integer | Serial, Double)
                    | (Date, Date | Timestamp)
                    | (Time, Time)
                    | (Timestamp, Timestamp)
                    | (TimestampTz, TimestampTz)
            ),
            // DECIMAL means DECIMAL(10,0), and DATETIME and TIME round to
            // whole seconds. Introspection does not report a column's
            // fractional digits, so only dates widen safely.
            DatabaseType::MySQL => matches!(
                (from, &to),
                (SmallInt | Integer, Numeric | Double) | (Date, Date | Timestamp)
            ),
            // SQLite stores dates as text, which a numeric cast truncates.
            DatabaseType::SQLite => false,
        }
}

/// A compared column, through any parentheses and casts, and whether the
/// casts can reorder its values. As text, '10' sorts before '9'.
fn compared_column<'e>(expr: &'e Expr, scope: Scope) -> Option<(&'e Ident, bool)> {
    let mut casts = Vec::new();
    let mut expr = expr;
    let column = loop {
        match expr {
            Expr::Nested(inner) => expr = inner,
            Expr::Cast {
                expr: inner,
                data_type,
                ..
            } => {
                casts.push(data_type);
                expr = inner;
            }
            Expr::Identifier(name) => break name,
            Expr::CompoundIdentifier(parts) => break parts.last()?,
            _ => return None,
        }
    };
    let reordering = casts
        .iter()
        .any(|target| !keeps_order(scope, column, target));
    Some((column, reordering))
}

/// The columns of an order between two columns, written from either side.
struct Order<'e> {
    left: &'e Ident,
    right: &'e Ident,
    /// A cast can reorder the values.
    reordering_cast: bool,
    /// `<=` or `>=`: equal values pass.
    or_equal: bool,
}

fn order_operands<'e>(expr: &'e Expr, scope: Scope) -> Option<Order<'e>> {
    let Expr::BinaryOp { left, op, right } = inner(expr) else {
        return None;
    };
    let ((left, left_cast), (right, right_cast)) = (
        compared_column(left, scope)?,
        compared_column(right, scope)?,
    );
    let (left, right, or_equal) = match op {
        BinaryOperator::Lt => (left, right, false),
        BinaryOperator::Gt => (right, left, false),
        BinaryOperator::LtEq => (left, right, true),
        BinaryOperator::GtEq => (right, left, true),
        _ => return None,
    };
    Some(Order {
        left,
        right,
        reordering_cast: left_cast || right_cast,
        or_equal,
    })
}

/// Which column orders a reading accepts. Released generators parsed only
/// strict ones; an extended reading adds those that allow equal values.
#[derive(Clone, Copy, PartialEq)]
enum Orders {
    Strict,
    OrEqual,
}

impl Orders {
    /// The order's check, if this reading covers it. An order through a
    /// reordering cast is only recorded for the readings released generators
    /// made, which compared the stored values.
    fn check(self, order: Order, scope: Scope, null_guard: bool) -> Option<ParsedCheck> {
        if order.or_equal != (self == Self::OrEqual) || (order.or_equal && order.reordering_cast) {
            return None;
        }
        Some(ParsedCheck::ColumnLessThan {
            left: scope.name(order.left),
            right: scope.name(order.right),
            null_guard,
            reordering_cast: order.reordering_cast,
            or_equal: order.or_equal,
        })
    }
}

/// `left < right` between two columns, such as `start_date < end_date`.
fn column_order(expr: &Expr, scope: Scope, orders: Orders) -> Option<ParsedCheck> {
    orders.check(order_operands(expr, scope)?, scope, false)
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

/// The column an `IS NULL` test names. A cast keeps NULL as NULL.
fn tested_column(expr: &Expr) -> Option<&Ident> {
    match expr {
        Expr::Nested(expr) | Expr::Cast { expr, .. } => tested_column(expr),
        Expr::Identifier(name) => Some(name),
        Expr::CompoundIdentifier(parts) => parts.last(),
        _ => None,
    }
}

/// A column order with `IS NULL` guards on its own columns, such as
/// `left_on IS NULL OR hired_on < left_on`. Any other disjunction can accept
/// rows the order rejects, so the database alone validates it.
fn guarded_order(expr: &Expr, scope: Scope, reading: Orders) -> Option<ParsedCheck> {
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
    let order = order_operands(order, scope)?;
    if order.reordering_cast
        || !guards.iter().all(|guard| {
            matches!(guard, Expr::IsNull(operand)
            if tested_column(operand).is_some_and(|c| {
                scope.same_column(c, order.left) || scope.same_column(c, order.right)
            }))
        })
    {
        return None;
    }
    reading.check(order, scope, true)
}

/// The column inside `length(column)`, `char_length` or `character_length`.
fn measured_column(expr: &Expr) -> Option<&Ident> {
    let Expr::Function(function) = inner(expr) else {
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
    column_ident(arg)
}

/// `length(column) > N`, or `char_length` / `character_length`.
fn min_length(expr: &Expr, scope: Scope) -> Option<ParsedCheck> {
    let Expr::BinaryOp {
        left,
        op: BinaryOperator::Gt,
        right,
    } = inner(expr)
    else {
        return None;
    };
    Some(ParsedCheck::MinLength {
        column: scope.name(measured_column(left)?),
        min: literal(right)?.parse().ok()?,
    })
}

/// The other ways to require a minimum length: `length(column) >= N`, the
/// length on the right as in `N <= length(column)`, and `column <> ''`.
/// Recorded as the longest length the check rejects, as `min_length` does.
fn other_min_length(expr: &Expr, scope: Scope) -> Option<ParsedCheck> {
    let Expr::BinaryOp { left, op, right } = inner(expr) else {
        return None;
    };
    let count = |expr: &Expr| literal(expr)?.parse::<usize>().ok();
    // MySQL renders a string as `_utf8mb4''`, which `literal` reads through.
    let empty = |expr: &Expr| {
        !matches!(inner(expr), Expr::Value(v) if matches!(v.value, Value::Number(..) | Value::Boolean(_)))
            && literal(expr).is_some_and(|text| text.is_empty())
    };
    let (column, min) = match op {
        BinaryOperator::GtEq => (measured_column(left)?, count(right)?.checked_sub(1)?),
        BinaryOperator::Lt => (measured_column(right)?, count(left)?),
        BinaryOperator::LtEq => (measured_column(right)?, count(left)?.checked_sub(1)?),
        BinaryOperator::NotEq if empty(right) => (column_ident(left)?, 0),
        BinaryOperator::NotEq if empty(left) => (column_ident(right)?, 0),
        _ => return None,
    };
    Some(ParsedCheck::MinLength {
        column: scope.name(column),
        min,
    })
}

/// Interpret a parsed CHECK expression, if generation can honor it.
pub(super) fn parse_check_expr(expr: &Expr, scope: Scope) -> Option<ParsedCheck> {
    membership(expr, scope)
        .or_else(|| range(expr, scope))
        .or_else(|| column_order(expr, scope, Orders::Strict))
        .or_else(|| guarded_order(expr, scope, Orders::Strict))
        .or_else(|| min_length(expr, scope))
}

/// A reading of a CHECK that `parse_check_expr` leaves to the database.
/// Only generators from checks-v7 apply it, so released locks replay as
/// they were made.
pub(super) fn extended_check_expr(expr: &Expr, scope: Scope) -> Option<ParsedCheck> {
    if parse_check_expr(expr, scope).is_some() {
        return None;
    }
    column_order(expr, scope, Orders::OrEqual)
        .or_else(|| guarded_order(expr, scope, Orders::OrEqual))
        .or_else(|| other_min_length(expr, scope))
}

/// Both readings of a CHECK expression as a database renders it: the one
/// every generator applies, and the extended one.
pub(super) fn parse_readings(
    scope: Scope,
    clause: &str,
) -> (Option<ParsedCheck>, Option<ParsedCheck>) {
    match parse_expression(scope.dialect().as_ref(), clause) {
        Some(expr) => (
            parse_check_expr(&expr, scope),
            extended_check_expr(&expr, scope),
        ),
        None => (None, None),
    }
}

/// Parse a CHECK expression as a database renders it.
#[cfg(test)]
pub(super) fn parse_check(scope: Scope, clause: &str) -> Option<ParsedCheck> {
    parse_check_expr(&parse_expression(scope.dialect().as_ref(), clause)?, scope)
}

/// Both readings of a MySQL CHECK clause.
pub(super) fn mysql_check(
    clause: &str,
    columns: &IndexMap<String, Column>,
) -> (Option<ParsedCheck>, Option<ParsedCheck>) {
    let scope = Scope::new(DatabaseType::MySQL, columns);
    let readings = parse_readings(scope, clause);
    if readings != (None, None) {
        return readings;
    }
    (|| {
        // MySQL 8.4's information_schema escapes the entire CHECK_CLAUSE as a
        // string literal, including its delimiters. Decode one layer with the
        // MySQL tokenizer so apostrophes and backslashes in labels survive.
        let Expr::Value(value) = parse_expression(&MySqlDialect {}, &format!("'{clause}'"))? else {
            return None;
        };
        let Value::SingleQuotedString(decoded) = value.value else {
            return None;
        };
        Some(parse_readings(scope, &decoded))
    })()
    .unwrap_or((None, None))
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
        .map(|(name, expr)| {
            let scope = Scope::new(DatabaseType::SQLite, columns);
            CheckConstraint {
                released: None,
                extended: extended_check_expr(expr, scope),
                name: name.map(|n| n.value.clone()),
                expression: expr.to_string(),
                parsed: parse_check_expr(expr, scope),
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A scope without column types, where every cast is suspect.
    fn bare(database: DatabaseType) -> Scope<'static> {
        Scope {
            database,
            columns: None,
            released: false,
        }
    }
    #[test]
    fn extended_readings_cover_what_released_generators_left_to_the_database() {
        let pg = bare(DatabaseType::PostgreSQL);
        let my = bare(DatabaseType::MySQL);
        let order = |scope, sql| match parse_readings(scope, sql) {
            (
                None,
                Some(ParsedCheck::ColumnLessThan {
                    left,
                    right,
                    null_guard,
                    reordering_cast: false,
                    or_equal: true,
                }),
            ) => Some((left, right, null_guard)),
            _ => None,
        };
        let pair = |l: &str, r: &str, guard| Some((l.to_string(), r.to_string(), guard));
        assert_eq!(
            order(pg, "(discount <= price)"),
            pair("discount", "price", false)
        );
        assert_eq!(
            order(pg, "price >= discount"),
            pair("discount", "price", false)
        );
        assert_eq!(order(my, "(`a` <= `b`)"), pair("a", "b", false));
        assert_eq!(
            order(pg, "((left_on IS NULL) OR (left_on >= joined))"),
            pair("joined", "left_on", true)
        );
        // A cast that can reorder the values stays with the database.
        assert_eq!(parse_readings(pg, "(a)::text <= (b)::text"), (None, None));
        // A guard on another column can accept rows the order rejects.
        assert_eq!(parse_readings(pg, "c IS NULL OR a <= b"), (None, None));

        let longer_than = |scope, sql| match parse_readings(scope, sql) {
            (None, Some(ParsedCheck::MinLength { column, min })) => Some((column, min)),
            _ => None,
        };
        let name = |min| Some(("name".to_string(), min));
        assert_eq!(longer_than(pg, "(char_length(name) >= 3)"), name(2));
        assert_eq!(longer_than(pg, "3 <= length(name)"), name(2));
        assert_eq!(longer_than(pg, "3 < length(name)"), name(3));
        assert_eq!(longer_than(pg, "(name <> ''::text)"), name(0));
        assert_eq!(longer_than(my, "(`name` <> _utf8mb4'')"), name(0));
        // Every length is at least zero, so there is nothing to enforce.
        assert_eq!(parse_readings(pg, "length(name) >= 0"), (None, None));
        // A maximum length is not a minimum.
        assert_eq!(parse_readings(pg, "length(name) <= 3"), (None, None));
        assert_eq!(parse_readings(pg, "name <> 'x'"), (None, None));
    }

    #[test]
    fn released_readings_never_gain_an_extended_one() {
        let pg = bare(DatabaseType::PostgreSQL);
        for sql in [
            "a < b",
            "length(name) > 2",
            "b IS NULL OR a < b",
            "age >= 3",
        ] {
            let (parsed, extended) = parse_readings(pg, sql);
            assert!(parsed.is_some() && extended.is_none(), "{sql}");
        }
    }

    #[test]
    fn parses_between_and_how_each_database_renders_it() {
        let pg = bare(DatabaseType::PostgreSQL);
        for (dialect, sql) in [
            (pg, "age BETWEEN 3 AND 6"),
            // PostgreSQL stores BETWEEN as a conjunction.
            (pg, "((age >= 3) AND (age <= 6))"),
            (pg, "3 <= age AND age <= 6"),
            (bare(DatabaseType::MySQL), "(`age` between 3 and 6)"),
            (bare(DatabaseType::SQLite), "age BETWEEN 3 AND 6"),
        ] {
            assert!(
                matches!(parse_check(dialect, sql), Some(ParsedCheck::Between { ref column, low, high }) if column == "age" && low == 3.0 && high == 6.0),
                "{sql}"
            );
        }
        // Exclusive bounds become the nearest inclusive ones.
        let Some(ParsedCheck::Between { low, high, .. }) =
            parse_check(pg, "(age > 3) AND (age < 6)")
        else {
            panic!("exclusive range not parsed");
        };
        assert!(low > 3.0 && low < 3.001 && high < 6.0 && high > 5.999);
        // Not a single range on one column.
        assert!(parse_check(pg, "age NOT BETWEEN 3 AND 6").is_none());
        assert!(parse_check(pg, "age >= 3 AND height <= 6").is_none());
    }

    #[test]
    fn parses_comparisons_through_casts_and_in_either_order() {
        let pg = bare(DatabaseType::PostgreSQL);
        // PostgreSQL casts the literal when the column is numeric.
        assert!(
            matches!(parse_check(pg, "(price > (0)::numeric)"), Some(ParsedCheck::GreaterThan { ref column, value }) if column == "price" && value == 0.0)
        );
        assert!(
            matches!(parse_check(pg, "100 < age"), Some(ParsedCheck::GreaterThan { ref column, value }) if column == "age" && value == 100.0)
        );
        assert!(
            matches!(parse_check(pg, "(balance >= (- 5))"), Some(ParsedCheck::GreaterThanOrEqual { value, .. }) if value == -5.0)
        );
        assert!(
            matches!(parse_check(pg, "(start_date < end_date)"), Some(ParsedCheck::ColumnLessThan { ref left, ref right, null_guard: false, .. }) if left == "start_date" && right == "end_date")
        );
        assert!(
            matches!(parse_check(pg, "(length(name) > 0)"), Some(ParsedCheck::MinLength { ref column, min: 0 }) if column == "name")
        );
    }

    #[test]
    fn null_guards_on_compared_columns_reduce_to_the_column_order() {
        let pg = bare(DatabaseType::PostgreSQL);
        let mysql = bare(DatabaseType::MySQL);
        for (dialect, sql) in [
            (pg, "left_on IS NULL OR hired_on < left_on"),
            // pg_get_constraintdef parenthesizes every operand.
            (pg, "((left_on IS NULL) OR (hired_on < left_on))"),
            (mysql, "((`left_on` is null) or (`hired_on` < `left_on`))"),
            (pg, "hired_on < left_on OR left_on IS NULL"),
            (pg, "hired_on IS NULL OR hired_on < left_on"),
            (pg, "left_on IS NULL OR left_on > hired_on"),
            (
                pg,
                "hired_on IS NULL OR left_on IS NULL OR hired_on < left_on",
            ),
            // Unquoted names fold in PostgreSQL. MySQL and SQLite columns
            // ignore case.
            (pg, "LEFT_ON IS NULL OR hired_on < left_on"),
            (mysql, "(`LEFT_ON` is null) or (`hired_on` < `left_on`)"),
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
            assert!(parse_check(pg, sql).is_none(), "{sql}");
        }
    }

    /// Columns with the given declared types. A trailing `unsigned` marks a
    /// MySQL unsigned integer.
    fn typed(columns: &[(&str, &str)]) -> IndexMap<String, Column> {
        columns
            .iter()
            .map(|(name, raw)| {
                let base = raw.strip_suffix(" unsigned");
                let data_type = super::super::types::DataType::from_raw(base.unwrap_or(raw));
                let mut column = Column::new(name.to_string(), data_type, raw.to_string());
                column.mysql_unsigned = base.map(|_| true);
                (name.to_string(), column)
            })
            .collect()
    }

    #[test]
    fn casts_keep_order_only_for_known_conversions() {
        use DatabaseType::*;
        // (database, column types, check, whether a cast can reorder values)
        // (name, declared type) pairs.
        type Columns<'a> = &'a [(&'a str, &'a str)];
        let cases: &[(DatabaseType, Columns, &str, bool)] = &[
            // A time or a date drops part of a timestamp.
            (
                PostgreSQL,
                &[("a", "timestamp"), ("b", "timestamp")],
                "CAST(a AS TIME) < CAST(b AS TIME)",
                true,
            ),
            (
                PostgreSQL,
                &[("a", "timestamp"), ("b", "timestamp")],
                "CAST(a AS DATE) < CAST(b AS DATE)",
                true,
            ),
            (
                PostgreSQL,
                &[("a", "date"), ("b", "timestamp")],
                "((a)::timestamp without time zone < b)",
                false,
            ),
            // Rounding to whole numbers or a declared scale.
            (
                PostgreSQL,
                &[("a", "numeric"), ("b", "numeric")],
                "CAST(a AS INTEGER) < CAST(b AS INTEGER)",
                true,
            ),
            (
                PostgreSQL,
                &[("a", "numeric"), ("b", "numeric")],
                "CAST(a AS NUMERIC(10,2)) < b",
                true,
            ),
            (
                PostgreSQL,
                &[("a", "integer"), ("b", "numeric")],
                "((a)::numeric < b)",
                false,
            ),
            (
                PostgreSQL,
                &[("a", "integer"), ("b", "double precision")],
                "((a)::double precision < b)",
                false,
            ),
            // A double cannot hold every bigint.
            (
                PostgreSQL,
                &[("a", "bigint"), ("b", "double precision")],
                "((a)::double precision < b)",
                true,
            ),
            (
                PostgreSQL,
                &[("a", "integer"), ("b", "integer")],
                "((a)::text < (b)::text)",
                true,
            ),
            // Without the column's type, a cast is suspect.
            (PostgreSQL, &[("b", "numeric")], "((c)::numeric < b)", true),
            // UNSIGNED wraps negative values. SIGNED keeps a signed integer.
            (
                MySQL,
                &[("a", "int"), ("b", "int")],
                "(cast(`a` as unsigned) < cast(`b` as unsigned))",
                true,
            ),
            (
                MySQL,
                &[("a", "int unsigned"), ("b", "int unsigned")],
                "(cast(`a` as unsigned) < cast(`b` as unsigned))",
                false,
            ),
            (
                MySQL,
                &[("a", "int"), ("b", "int")],
                "(cast(`a` as signed) < cast(`b` as signed))",
                false,
            ),
            // MySQL's DECIMAL and DATETIME default to no fractional digits.
            (
                MySQL,
                &[("a", "decimal(12,4)"), ("b", "decimal(12,4)")],
                "CAST(a AS DECIMAL) < CAST(b AS DECIMAL)",
                true,
            ),
            (
                MySQL,
                &[("a", "datetime(6)"), ("b", "datetime(6)")],
                "CAST(a AS DATETIME) < CAST(b AS DATETIME)",
                true,
            ),
            // Introspection reports DATETIME(6) as datetime, so the source
            // precision is unknown.
            (
                MySQL,
                &[("a", "datetime"), ("b", "datetime")],
                "CAST(a AS DATETIME) < CAST(b AS DATETIME)",
                true,
            ),
            // SQLite stores dates as text, which a numeric cast truncates.
            (
                SQLite,
                &[("a", "date"), ("b", "date")],
                "CAST(a AS DATE) < CAST(b AS DATE)",
                true,
            ),
            (
                SQLite,
                &[("a", "integer"), ("b", "integer")],
                "CAST(a AS INTEGER) < CAST(b AS INTEGER)",
                false,
            ),
        ];
        for (database, columns, sql, reordering) in cases {
            let columns = typed(columns);
            let parsed = parse_check(Scope::new(*database, &columns), sql);
            let found = match parsed {
                Some(ParsedCheck::ColumnLessThan {
                    reordering_cast, ..
                }) => reordering_cast,
                ref other => panic!("{sql}: {other:?}"),
            };
            assert_eq!(found, *reordering, "{database:?} {sql}");
        }
        // MySQL's catalog adds a character set the parser does not read, so
        // the database validates that rendering, as it did in v2.6.0.
        assert!(mysql_check(
            "(cast(`a` as char charset latin1) < cast(`b` as char charset latin1))",
            &IndexMap::new()
        )
        .0
        .is_none());
        // A guarded order SeedKit could not honor stays with the database.
        let timestamps = typed(&[("a", "timestamp"), ("b", "timestamp")]);
        let pg = Scope::new(PostgreSQL, &timestamps);
        for sql in [
            "b IS NULL OR CAST(a AS TIME) < CAST(b AS TIME)",
            "((b IS NULL) OR ((a)::text < (b)::text))",
            "b IS NULL OR lower(a) < lower(b)",
        ] {
            assert!(parse_check(pg, sql).is_none(), "{sql}");
        }
        let mixed = typed(&[("a", "integer"), ("b", "numeric")]);
        assert!(matches!(
            parse_check(
                Scope::new(PostgreSQL, &mixed),
                "((b IS NULL) OR ((a)::numeric < b))"
            ),
            Some(ParsedCheck::ColumnLessThan {
                null_guard: true,
                reordering_cast: false,
                ..
            })
        ));
    }

    #[test]
    fn guards_resolve_names_as_their_database_does() {
        use DatabaseType::*;
        // PostgreSQL keeps a quoted name's case and folds the others, so "B"
        // is another column. MySQL and SQLite ignore case in column names.
        for (database, sql, guarded) in [
            (PostgreSQL, r#""B" IS NULL OR a < b"#, false),
            (PostgreSQL, r#"(("B" IS NULL) OR (a < b))"#, false),
            (PostgreSQL, "B IS NULL OR a < b", true),
            (PostgreSQL, r#""b" IS NULL OR a < b"#, true),
            (MySQL, "(`B` is null) or (`a` < `b`)", true),
            (SQLite, r#""B" IS NULL OR a < b"#, true),
        ] {
            let parsed = parse_check(bare(database), sql);
            assert_eq!(parsed.is_some(), guarded, "{database:?} {sql}: {parsed:?}");
        }
        // Operands resolve the same way: unquoted B is the column b.
        let columns = typed(&[("a", "integer"), ("b", "integer"), ("B", "integer")]);
        assert!(matches!(
            parse_check(Scope::new(PostgreSQL, &columns), "b IS NULL OR a < B"),
            Some(ParsedCheck::ColumnLessThan { ref left, ref right, null_guard: true, .. })
                if left == "a" && right == "b"
        ));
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
            matches!(mysql_check(catalog, &IndexMap::new()).0, Some(ParsedCheck::InValues {values,..}) if values == ["trialing","it's paused"])
        );
    }

    #[test]
    fn reads_database_renderings_and_skips_nonliteral_checks() {
        let pg = bare(DatabaseType::PostgreSQL);
        for (dialect, sql) in [
            (
                pg,
                r#"(("Status")::text = ANY ((ARRAY['a,b'::varchar, 'it''s ok'::varchar])::text[]))"#,
            ),
            (
                bare(DatabaseType::MySQL),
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
            assert!(parse_check(pg, expr).is_none());
        }
    }
}
