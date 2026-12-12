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
    /// Map from constraint key (table + columns) to set of seen values.
    constraints: HashMap<(String, Vec<String>), HashSet<Vec<String>>>,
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
            constraints: HashMap::new(),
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

    /// Recheck final rows after replacing temporary NULLs in cyclic references.
    pub(super) fn clear_values(&mut self) {
        for seen in self.constraints.values_mut() {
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
        for (columns, values) in self.full_keys(table, row).collect::<Vec<_>>() {
            self.try_insert(&table.name, columns, &values);
        }
    }

    /// Register a unique constraint to track.
    pub fn register_constraint(&mut self, table_name: &str, columns: &[String]) {
        let key = constraint_key(table_name, columns);
        self.constraints.entry(key).or_default();
    }

    /// Check a candidate without reserving its values before the whole row is accepted.
    pub fn contains(&self, table_name: &str, columns: &[String], values: &[&Value]) -> bool {
        self.constraints
            .get(&constraint_key(table_name, columns))
            .is_some_and(|seen| seen.contains(&value_key(values)))
    }

    /// Check if a value (or composite value) has been seen before.
    /// If not, record it and return true. If duplicate, return false.
    pub fn try_insert(&mut self, table_name: &str, columns: &[String], values: &[&Value]) -> bool {
        let key = constraint_key(table_name, columns);

        if let Some(seen) = self.constraints.get_mut(&key) {
            seen.insert(value_key(values))
        } else {
            // Constraint not registered, allow anything
            true
        }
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
        let keys: Vec<(Vec<String>, Vec<String>)> = self
            .partial_keys(table_name, row)
            .map(|(key, values)| (key.clone(), value_key(&values)))
            .collect();
        for (key, values) in keys {
            if let Some(seen) = self.constraints.get_mut(&constraint_key(table_name, &key)) {
                seen.insert(values);
            }
        }
    }

    /// Get the number of unique values tracked for a constraint.
    pub fn count(&self, table_name: &str, columns: &[String]) -> usize {
        let key = constraint_key(table_name, columns);
        self.constraints.get(&key).map(|s| s.len()).unwrap_or(0)
    }
}

impl Default for UniqueTracker {
    fn default() -> Self {
        Self::new()
    }
}

fn constraint_key(table_name: &str, columns: &[String]) -> (String, Vec<String>) {
    (table_name.to_owned(), columns.to_vec())
}

fn value_key(values: &[&Value]) -> Vec<String> {
    values.iter().map(|v| v.to_unique_key()).collect()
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
