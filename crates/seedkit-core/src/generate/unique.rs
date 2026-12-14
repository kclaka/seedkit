use std::collections::{HashMap, HashSet};

use indexmap::IndexMap;

use crate::generate::predicate::RowFilter;
use crate::generate::random::GeneratorVersion;
use crate::generate::value::Value;
use crate::schema::types::{Table, UniqueConstraint};

/// Use distinct parents first for any unique key. Only a recognized
/// partial predicate can allow reuse after all parents have been paired.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum KeyMode {
    Ordinary,
    Partial,
    Distinct,
}

impl KeyMode {
    pub(super) fn pick<'a, T>(
        self,
        pool: &'a [T],
        index: usize,
        rng: &mut impl rand::Rng,
    ) -> Option<&'a T> {
        use rand::prelude::IndexedRandom;
        match self {
            Self::Distinct => pool.get(index),
            Self::Partial => pool.get(index).or_else(|| pool.choose(rng)),
            Self::Ordinary => pool.choose(rng),
        }
    }
}

/// A partial unique index whose WHERE clause can be evaluated: its columns
/// are unique only among rows the clause matches.
struct PartialUnique {
    columns: Vec<String>,
    predicate: String,
    filter: RowFilter,
    /// Tracker key: the columns plus the predicate, so a partial index never
    /// shares values with a full one on the same columns.
    key: Vec<String>,
}

/// Tracks generated values for unique constraint enforcement.
pub struct UniqueTracker {
    version: GeneratorVersion,
    /// Compile constraint names once. Lookups borrow both names and slices.
    ids: HashMap<String, HashMap<Vec<String>, usize>>,
    seen: Vec<HashSet<Key>>,
    /// Partial unique indexes, by table.
    partial: HashMap<String, Vec<PartialUnique>>,
    /// Maximum retries before giving up.
    pub max_retries: usize,
}

impl UniqueTracker {
    pub fn new() -> Self {
        Self::with_version(GeneratorVersion::default())
    }

    pub(super) fn with_version(version: GeneratorVersion) -> Self {
        Self {
            version,
            ids: HashMap::new(),
            seen: Vec::new(),
            partial: HashMap::new(),
            max_retries: 1000,
        }
    }

    pub(super) fn key_mode(&self, table: &Table, columns: &[String]) -> KeyMode {
        let same =
            |key: &[String]| key.len() == columns.len() && key.iter().all(|c| columns.contains(c));
        if table
            .primary_key
            .as_ref()
            .is_some_and(|pk| same(&pk.columns))
        {
            return KeyMode::Distinct;
        }
        let mut mode = KeyMode::Ordinary;
        for index in table.unique_constraints.iter().filter(|u| same(&u.columns)) {
            if !self.version.uses_constraints() || !self.is_partial(&table.name, index) {
                return KeyMode::Distinct;
            }
            mode = KeyMode::Partial;
        }
        mode
    }

    pub(super) fn forget_single(&mut self, table: &str, column: &String) {
        if let Some(keys) = self.ids.get_mut(table) {
            keys.remove(std::slice::from_ref(column));
        }
    }

    pub(super) fn release(&mut self, table: &str) {
        if let Some(ids) = self.ids.get(table) {
            for &id in ids.values() {
                self.seen[id] = HashSet::new();
            }
        }
    }

    /// Recheck final rows after replacing temporary NULLs in cyclic references.
    pub(super) fn clear_values(&mut self) {
        for seen in &mut self.seen {
            seen.clear();
        }
    }

    /// Probe before reserving any key, so retries cannot collide with their own
    /// discarded candidates. Return the columns that need another parent.
    pub(super) fn collision_columns(
        &self,
        table: &Table,
        row: &IndexMap<String, Value>,
    ) -> Option<Vec<String>> {
        for (key, values) in self.partial_keys(&table.name, row) {
            if self.contains(&table.name, key, &values) {
                // The last element distinguishes indexes by their predicate.
                return Some(key[..key.len() - 1].to_vec());
            }
        }
        self.full_keys(table, row).find_map(|(columns, values)| {
            self.contains(&table.name, columns, &values)
                .then(|| columns.to_vec())
        })
    }

    fn full_keys<'a, 'b: 'a>(
        &'a self,
        table: &'b Table,
        row: &'b IndexMap<String, Value>,
    ) -> impl Iterator<Item = (&'b [String], Vec<&'b Value>)> + 'a {
        table
            .unique_constraints
            .iter()
            .filter(|u| !self.is_partial(&table.name, u))
            .map(|u| &u.columns)
            .chain(table.primary_key.iter().map(|pk| &pk.columns))
            .filter_map(move |columns| {
                let values: Option<Vec<_>> = columns
                    .iter()
                    .map(|c| row.get(c).filter(|v| !v.is_null()))
                    .collect();
                Some((columns.as_slice(), values?))
            })
    }

    pub(super) fn reserve_row(&mut self, table: &Table, row: &IndexMap<String, Value>) {
        self.insert_partial(&table.name, row);
        if let Some(keys) = self.ids.get(table.name.as_str()) {
            for (cols, &id) in keys {
                // Partial keys include a sentinel and are reserved above.
                if cols.last().is_some_and(|c| c.starts_with('\0')) {
                    continue;
                }
                let key = if let [col] = cols.as_slice() {
                    row.get(col)
                        .filter(|v| !v.is_null())
                        .map(|v| Key::single(v, self.version))
                } else {
                    let values: Option<Box<[_]>> = cols
                        .iter()
                        .map(|col| {
                            row.get(col)
                                .filter(|v| !v.is_null())
                                .map(|v| Key::single(v, self.version))
                        })
                        .collect();
                    values.map(Key::Tuple)
                };
                if let Some(key) = key {
                    self.seen[id].insert(key);
                }
            }
        }
    }

    pub fn register_constraint(&mut self, table_name: &str, columns: &[String]) {
        self.ids
            .entry(table_name.to_owned())
            .or_default()
            .entry(columns.to_vec())
            .or_insert_with(|| {
                self.seen.push(HashSet::new());
                self.seen.len() - 1
            });
    }
    fn id(&self, table: &str, columns: &[String]) -> Option<usize> {
        self.ids.get(table)?.get(columns).copied()
    }
    pub fn contains(&self, table_name: &str, columns: &[String], values: &[&Value]) -> bool {
        self.id(table_name, columns)
            .is_some_and(|i| self.seen[i].contains(&Key::new(values, self.version)))
    }
    pub fn try_insert(&mut self, table_name: &str, columns: &[String], values: &[&Value]) -> bool {
        self.id(table_name, columns)
            .is_none_or(|i| self.seen[i].insert(Key::new(values, self.version)))
    }

    /// Check if a single-column value is unique.
    pub fn try_insert_single(
        &mut self,
        table_name: &str,
        column_name: &str,
        value: &Value,
    ) -> bool {
        self.try_insert(table_name, &[column_name.to_string()], &[value])
    }

    /// Register a partial unique index, enforced only for matching rows.
    pub fn register_partial(
        &mut self,
        table_name: &str,
        columns: &[String],
        predicate: &str,
        filter: RowFilter,
    ) {
        let mut key = columns.to_vec();
        key.push(format!("\0WHERE {predicate}"));
        self.register_constraint(table_name, &key);
        self.partial
            .entry(table_name.to_owned())
            .or_default()
            .push(PartialUnique {
                columns: columns.to_vec(),
                predicate: predicate.to_owned(),
                filter,
                key,
            });
    }

    /// Whether a constraint is tracked as a partial index (rather than on
    /// every row).
    pub fn is_partial(&self, table_name: &str, unique: &UniqueConstraint) -> bool {
        unique.predicate.as_ref().is_some_and(|predicate| {
            self.partial.get(table_name).is_some_and(|indexes| {
                indexes
                    .iter()
                    .any(|p| p.columns == unique.columns && &p.predicate == predicate)
            })
        })
    }

    /// The row's key for each partial index it falls under.
    fn partial_keys<'a>(
        &'a self,
        table_name: &str,
        row: &'a IndexMap<String, Value>,
    ) -> impl Iterator<Item = (&'a Vec<String>, Vec<&'a Value>)> + 'a {
        self.partial
            .get(table_name)
            .into_iter()
            .flatten()
            .filter(move |p| p.filter.matches_for(row, self.version))
            .filter_map(move |p| {
                let values: Option<Vec<&Value>> = p
                    .columns
                    .iter()
                    .map(|c| row.get(c).filter(|v| !v.is_null()))
                    .collect();
                Some((&p.key, values?))
            })
    }

    /// Whether the row repeats a key among the rows of a partial index it
    /// falls under.
    pub fn partial_collision(&self, table_name: &str, row: &IndexMap<String, Value>) -> bool {
        self.partial_keys(table_name, row)
            .any(|(key, values)| self.contains(table_name, key, &values))
    }

    /// Record the row's keys for the partial indexes it falls under.
    pub fn insert_partial(&mut self, table_name: &str, row: &IndexMap<String, Value>) {
        let Some(indexes) = self.partial.get(table_name) else {
            return;
        };
        for p in indexes
            .iter()
            .filter(|p| p.filter.matches_for(row, self.version))
        {
            let values: Option<Vec<_>> = p
                .columns
                .iter()
                .map(|c| row.get(c).filter(|v| !v.is_null()))
                .collect();
            if let Some(values) = values {
                let id = self.ids[table_name][&p.key];
                self.seen[id].insert(Key::new(&values, self.version));
            }
        }
    }

    pub fn count(&self, table_name: &str, columns: &[String]) -> usize {
        self.id(table_name, columns)
            .map_or(0, |i| self.seen[i].len())
    }
}

impl Default for UniqueTracker {
    fn default() -> Self {
        Self::new()
    }
}

#[derive(Hash, PartialEq, Eq)]
enum Key {
    Int(i64),
    Real(u64),
    Text(Box<str>),
    Tuple(Box<[Key]>),
}
impl Key {
    fn single(value: &Value, version: GeneratorVersion) -> Self {
        match value {
            Value::Int(i) => Self::Int(*i),
            Value::Float(f) if version == GeneratorVersion::DomainsV6 => {
                Self::Real(if *f == 0.0 { 0 } else { f.to_bits() })
            }
            Value::Float(f) => Self::Text(format!("{f:.10}").into_boxed_str()),
            Value::String(s) => Self::Text(s.as_ref().into()),
            _ => Self::Text(value.to_unique_key().into_boxed_str()),
        }
    }
    fn new(values: &[&Value], version: GeneratorVersion) -> Self {
        if let [v] = values {
            Self::single(v, version)
        } else {
            Self::Tuple(values.iter().map(|v| Self::single(v, version)).collect())
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::borrow::Cow;

    #[test]
    fn compound_values_preserve_component_boundaries() {
        let mut tracker = UniqueTracker::new();
        let columns = vec!["a".to_owned(), "b".to_owned()];
        tracker.register_constraint("pairs", &columns);
        let string = |s: &'static str| Value::String(Cow::Borrowed(s));
        assert!(tracker.try_insert("pairs", &columns, &[&string("a|b"), &string("c")]));
        assert!(!tracker.contains("pairs", &columns, &[&string("a"), &string("b|c")]));
    }

    #[test]
    fn test_unique_tracking() {
        let mut tracker = UniqueTracker::new();
        tracker.register_constraint("users", &["email".to_string()]);

        let v1 = Value::String(Cow::Owned("test@example.com".to_string()));
        assert!(tracker.try_insert_single("users", "email", &v1));

        // Same value should fail
        assert!(!tracker.try_insert_single("users", "email", &v1));

        // Different value should succeed
        let v2 = Value::String(Cow::Owned("other@example.com".to_string()));
        assert!(tracker.try_insert_single("users", "email", &v2));
    }

    #[test]
    fn test_composite_unique() {
        let mut tracker = UniqueTracker::new();
        let cols = vec!["first_name".to_string(), "last_name".to_string()];
        tracker.register_constraint("users", &cols);

        let v1 = Value::String(Cow::Owned("John".to_string()));
        let v2 = Value::String(Cow::Owned("Doe".to_string()));
        assert!(tracker.try_insert("users", &cols, &[&v1, &v2]));

        // Same combo should fail
        assert!(!tracker.try_insert("users", &cols, &[&v1, &v2]));

        // Different combo should succeed
        let v3 = Value::String(Cow::Owned("Jane".to_string()));
        assert!(tracker.try_insert("users", &cols, &[&v3, &v2]));
    }
}
