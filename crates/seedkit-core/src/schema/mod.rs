mod checks;
pub mod ddl;
pub mod introspect;
#[cfg(feature = "database")]
pub mod mysql;
#[cfg(feature = "database")]
pub mod postgres;
#[cfg(feature = "database")]
pub mod sqlite;
pub mod types;

use std::collections::HashMap;

use types::DatabaseSchema;

/// Whether a table is one SQLite creates for itself, such as `sqlite_sequence`
/// for AUTOINCREMENT or `sqlite_stat1` for ANALYZE. SQLite reserves every name
/// starting with `sqlite_`, in any case, for these.
pub(crate) fn is_internal_table(name: &str) -> bool {
    name.get(..7)
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case("sqlite_"))
}

/// The name in `names` that `name` refers to: an exact match, otherwise the
/// one name that matches ignoring case. Unresolvable names are kept as is.
fn resolve<'a>(names: impl Iterator<Item = &'a String> + Clone, name: &str) -> Option<String> {
    if names.clone().any(|n| n == name) {
        return None;
    }
    let mut matches = names.filter(|n| n.eq_ignore_ascii_case(name));
    match (matches.next(), matches.next()) {
        (Some(only), None) => Some(only.clone()),
        _ => None,
    }
}

/// Point table and column references at the names the tables declare,
/// ignoring case where the database does. SQLite treats table and column
/// names case-insensitively and MySQL column names; a foreign key written
/// `REFERENCES users(ID)` against `Users (id)` would otherwise point at no
/// table. Exact matches always win, and references take the declared
/// spelling, which generated SQL then uses.
pub(crate) fn resolve_names_ignoring_case(schema: &mut DatabaseSchema) {
    let tables: Vec<String> = schema.tables.keys().cloned().collect();
    let columns: HashMap<String, Vec<String>> = schema
        .tables
        .iter()
        .map(|(name, table)| (name.clone(), table.columns.keys().cloned().collect()))
        .collect();
    let fix = |names: &[String], name: &mut String| {
        if let Some(found) = resolve(names.iter(), name) {
            *name = found;
        }
    };
    for (table_name, table) in schema.tables.iter_mut() {
        let own = &columns[table_name];
        if let Some(pk) = &mut table.primary_key {
            pk.columns.iter_mut().for_each(|c| fix(own, c));
        }
        for unique in &mut table.unique_constraints {
            unique.columns.iter_mut().for_each(|c| fix(own, c));
        }
        for check in &mut table.check_constraints {
            for parsed in check
                .parsed
                .iter_mut()
                .chain(check.released.iter_mut())
                .chain(check.extended.iter_mut())
            {
                parsed.columns_mut().into_iter().for_each(|c| fix(own, c));
            }
            if check.released == check.parsed {
                check.released = None;
            }
        }
        for fk in &mut table.foreign_keys {
            fk.source_columns.iter_mut().for_each(|c| fix(own, c));
            if fk.referenced_schema.is_some() {
                continue;
            }
            fix(&tables, &mut fk.referenced_table);
            if let Some(target) = columns.get(&fk.referenced_table) {
                fk.referenced_columns
                    .iter_mut()
                    .for_each(|c| fix(target, c));
            }
        }
    }
}
