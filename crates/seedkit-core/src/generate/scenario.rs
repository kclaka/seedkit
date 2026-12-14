//! Named fixture sizes and relationships between generated rows.

use std::collections::{BTreeMap, HashMap};

use anyhow::{ensure, Context, Result};
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha12Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use super::engine::GeneratedData;
use super::plan::{GenerationPlan, GenerationStrategy, TableGenerationPlan};
use super::value::Value;
use crate::schema::types::{DatabaseSchema, Table};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct NamedScenario {
    pub name: String,
    pub definition: Scenario,
}

#[derive(Default, Debug, Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Scenario {
    pub rows: BTreeMap<String, usize>,
    /// Ordered scalar overrides within the table's planned rows.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub records: BTreeMap<String, Vec<BTreeMap<String, crate::config::FixtureValue>>>,
    /// "child.fk" -> exact number of children for every generated parent.
    pub per_parent: BTreeMap<String, usize>,
    pub scope: BTreeMap<String, Scope>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scope {
    /// FK column on the child that selects the anchor (e.g. a task's project).
    pub via: String,
    /// Scope FK on the anchor table (e.g. projects.workspace_id).
    pub parent_scope: String,
    /// Scope FK on the target table (e.g. members.workspace_id).
    pub target_scope: String,
}

#[derive(Clone, Debug)]
struct Relation {
    column: String,
    target: String,
    key: String,
}

impl Relation {
    fn resolve(table: &Table, column: &str) -> Result<Self> {
        let mut matches = table.local_foreign_keys().filter(|fk| {
            fk.source_columns.as_slice() == [column] && fk.referenced_columns.len() == 1
        });
        let fk = matches.next().with_context(|| {
            format!(
                "{}.{} must be a single-column foreign key",
                table.name, column
            )
        })?;
        ensure!(
            matches.next().is_none(),
            "Ambiguous foreign key {}.{column}",
            table.name
        );
        Ok(Self {
            column: column.into(),
            target: fk.referenced_table.clone(),
            key: fk.referenced_columns[0].clone(),
        })
    }
}

#[derive(Clone, Debug)]
struct ScopedReference {
    reference: Relation,
    via: Relation,
    parent_scope: String,
    target_scope: String,
}

#[derive(Clone, Debug, Default)]
pub struct TableRules {
    per_parent: Option<(Relation, usize)>,
    scopes: Vec<ScopedReference>,
}

impl Scenario {
    /// Resolve names and counts before generating any rows. Process table sizes
    /// in dependency order so nested per-parent counts compose exactly.
    pub fn apply(
        &self,
        plan: &mut GenerationPlan,
        schema: &DatabaseSchema,
    ) -> crate::error::Result<()> {
        self.apply_inner(plan, schema)
            .map_err(|e| crate::error::SeedKitError::Config {
                message: e.to_string(),
            })
    }

    fn apply_inner(&self, plan: &mut GenerationPlan, schema: &DatabaseSchema) -> Result<()> {
        let mut rules: BTreeMap<String, TableRules> = BTreeMap::new();
        for name in self.rows.keys().chain(self.records.keys()) {
            ensure!(
                schema.tables.contains_key(name),
                "Unknown scenario table {name}"
            );
        }
        for (path, &count) in &self.per_parent {
            let (child, relation) = resolve_path(schema, path)?;
            let entry = rules.entry(child.name.clone()).or_default();
            ensure!(
                entry.per_parent.is_none() && !self.rows.contains_key(&child.name),
                "Multiple row counts for {}",
                child.name
            );
            ensure!(
                count <= 1 || !unique(child, &relation.column),
                "Per-parent count {count} violates unique foreign key {path}"
            );
            entry.per_parent = Some((relation, count));
        }
        for (path, scope) in &self.scope {
            let (child, reference) = resolve_path(schema, path)?;
            let via = Relation::resolve(child, &scope.via)?;
            let anchor = schema
                .tables
                .get(&via.target)
                .context("Scenario anchor is outside the selected schema")?;
            let target = schema
                .tables
                .get(&reference.target)
                .context("Scenario target is outside the selected schema")?;
            let a = Relation::resolve(anchor, &scope.parent_scope)?;
            let b = Relation::resolve(target, &scope.target_scope)?;
            ensure!(
                a.target == b.target && a.key == b.key,
                "Scope columns for {path} must reference the same table and key"
            );
            let entry = rules.entry(child.name.clone()).or_default();
            ensure!(
                entry
                    .per_parent
                    .as_ref()
                    .is_none_or(|(r, _)| r.column != reference.column),
                "{path} cannot have both a per-parent count and a scope"
            );
            entry.scopes.push(ScopedReference {
                reference,
                via,
                parent_scope: a.column,
                target_scope: b.column,
            });
        }
        let mut counts = BTreeMap::new();
        for table in &mut plan.table_plans {
            if let Some(&count) = self.rows.get(&table.table_name) {
                table.row_count = count;
                table.sampled_ratio = None;
            } else if let Some(sampled) = &table.sampled_ratio {
                // The parent may itself have a scenario count or a sampled ratio.
                let count = counts.get(&sampled.parent).with_context(|| {
                    format!(
                        "Scenario requires {} before {}",
                        sampled.parent, table.table_name
                    )
                })?;
                table.row_count = sampled.scale(*count);
            }
            if let Some(rule) = rules.get(&table.table_name) {
                for relation in rule
                    .per_parent
                    .iter()
                    .map(|(r, _)| r)
                    .chain(rule.scopes.iter().flat_map(|s| [&s.reference, &s.via]))
                {
                    ensure!(
                        counts.contains_key(&relation.target),
                        "Scenario requires {} before {}",
                        relation.target,
                        table.table_name
                    );
                    let configured = table
                        .column_plans
                        .iter()
                        .find(|c| c.column_name == relation.column)
                        .is_some_and(|c| {
                            matches!(
                                c.strategy,
                                GenerationStrategy::ForeignKeyReference { .. }
                                    | GenerationStrategy::SharedPrimaryKey { .. }
                            )
                        });
                    ensure!(
                        configured,
                        "Conflicting or deferred relationship {}.{}",
                        table.table_name,
                        relation.column
                    );
                }
                for s in &rule.scopes {
                    ensure!(
                        !rule
                            .scopes
                            .iter()
                            .any(|other| other.reference.column == s.via.column),
                        "Scoped column {}.{} cannot also be a scope anchor",
                        table.table_name,
                        s.via.column
                    );
                }
                if let Some((relation, each)) = &rule.per_parent {
                    table.sampled_ratio = None;
                    let count: usize = counts[&relation.target];
                    table.row_count = count
                        .checked_mul(*each)
                        .context("Scenario row count overflow")?;
                }
            }
            if let Some(records) = self.records.get(&table.table_name) {
                ensure!(
                    records.len() <= table.row_count,
                    "{} scenario records exceed the {} planned rows for {}",
                    records.len(),
                    table.row_count,
                    table.table_name
                );
                let source = &schema.tables[&table.table_name];
                for (index, record) in records.iter().enumerate() {
                    let mut fixed = BTreeMap::new();
                    for (name, literal) in record {
                        let column = source.columns.get(name).with_context(|| {
                            format!(
                                "Unknown scenario column {}.{name} in record {}",
                                source.name,
                                index + 1
                            )
                        })?;
                        ensure!(!column.is_auto_increment && !column.data_type.is_serial()
                            && table.column_plans.iter().any(|c| &c.column_name == name && !matches!(c.strategy, GenerationStrategy::Skip))
                            && !source.foreign_keys.iter().any(|fk| fk.source_columns.contains(name)),
                            "Scenario record {} cannot assign database- or relationship-managed column {}.{name}",index+1,source.name);
                        ensure!(
                            literal.fits(column),
                            "Value for {}.{name} in scenario record {} is incompatible with {}",
                            source.name,
                            index + 1,
                            column.raw_type
                        );
                        fixed.insert(name.clone(), literal.to_value());
                    }
                    table.records.push(fixed);
                }
            }
            counts.insert(table.table_name.clone(), table.row_count);
        }
        counts
            .values()
            .try_fold(0usize, |total, &count| total.checked_add(count))
            .context("Scenario total row count overflow")?;
        plan.scenario = rules;
        Ok(())
    }
}

fn resolve_path<'a>(schema: &'a DatabaseSchema, path: &str) -> Result<(&'a Table, Relation)> {
    let (name, column) = path
        .rsplit_once('.')
        .with_context(|| format!("Expected table.column in scenario: {path}"))?;
    let table = schema
        .tables
        .get(name)
        .with_context(|| format!("Unknown scenario table {name}"))?;
    Ok((table, Relation::resolve(table, column)?))
}

fn unique(table: &Table, column: &str) -> bool {
    table
        .unique_constraints
        .iter()
        .any(|u| u.columns.as_slice() == [column])
        || table
            .primary_key
            .as_ref()
            .is_some_and(|p| p.columns.as_slice() == [column])
}

struct Parents<'a> {
    table: &'a Table,
    rows: &'a [indexmap::IndexMap<String, Value>],
    offset: u64,
}

impl<'a> Parents<'a> {
    fn get(
        table: &str,
        data: &'a GeneratedData,
        schema: &'a DatabaseSchema,
        offset: u64,
    ) -> Result<Self> {
        Ok(Self {
            table: schema
                .tables
                .get(table)
                .context("Missing scenario parent table")?,
            rows: data
                .tables
                .get(table)
                .with_context(|| format!("Scenario parent {table} has not been generated"))?,
            offset,
        })
    }

    fn value(&self, row: usize, column: &str) -> Option<Value> {
        if let Some(v) = self.rows[row].get(column) {
            return (!v.is_null()).then(|| v.clone());
        }
        let c = self.table.columns.get(column)?;
        (c.is_auto_increment || c.data_type.is_serial())
            .then(|| Value::Int((self.offset + row as u64 + 1) as i64))
    }
}

fn rng_for(seed: u64, table: &str, column: &str) -> ChaCha12Rng {
    let mut domain = Sha256::new();
    domain.update(seed.to_le_bytes());
    for name in [table, column] {
        domain.update((name.len() as u64).to_le_bytes());
        domain.update(name.as_bytes());
    }
    ChaCha12Rng::from_seed(domain.finalize().into())
}

fn pick(candidates: &mut Vec<Value>, distinct: bool, rng: &mut ChaCha12Rng) -> Option<Value> {
    if candidates.is_empty() {
        return None;
    }
    let index = rng.random_range(0..candidates.len());
    Some(if distinct {
        candidates.swap_remove(index)
    } else {
        candidates[index].clone()
    })
}

impl TableRules {
    pub(super) fn bind(
        &self,
        table: &TableGenerationPlan,
        data: &GeneratedData,
        schema: &DatabaseSchema,
        seed: u64,
        offset: u64,
    ) -> Result<TableGenerationPlan> {
        let mut bound = table.clone();
        if table.row_count == 0 {
            return Ok(bound);
        }
        let child = &schema.tables[&table.table_name];
        let mut assigned = BTreeMap::new();
        if let Some((relation, each)) = &self.per_parent {
            let parents = Parents::get(&relation.target, data, schema, offset)?;
            let mut values = Vec::with_capacity(table.row_count);
            for i in 0..parents.rows.len() {
                // Preview can stop partway through a parent's children.
                if values.len() == table.row_count {
                    break;
                }
                let key = parents.value(i, &relation.key).with_context(|| {
                    format!(
                        "Missing key {}.{} at parent row {i}",
                        relation.target, relation.key
                    )
                })?;
                values.extend(std::iter::repeat_n(
                    key,
                    (*each).min(table.row_count - values.len()),
                ));
            }
            assigned.insert(relation.column.clone(), values);
        }
        for scope in &self.scopes {
            let anchor = Parents::get(&scope.via.target, data, schema, offset)?;
            let target = Parents::get(&scope.reference.target, data, schema, offset)?;
            let mut anchor_scopes = HashMap::new();
            let mut anchors = Vec::new();
            for i in 0..anchor.rows.len() {
                if let (Some(key), Some(group)) = (
                    anchor.value(i, &scope.via.key),
                    anchor.value(i, &scope.parent_scope),
                ) {
                    anchor_scopes.insert(key.to_unique_key(), group.to_unique_key());
                    anchors.push(key);
                }
            }
            if !assigned.contains_key(&scope.via.column) {
                let mut rng = rng_for(seed, &table.table_name, &scope.via.column);
                let distinct = unique(child, &scope.via.column);
                let keys = (0..table.row_count)
                    .map(|_| {
                        pick(&mut anchors, distinct, &mut rng).with_context(|| {
                            format!(
                                "No eligible scenario anchor for {}.{}",
                                child.name, scope.via.column
                            )
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                assigned.insert(scope.via.column.clone(), keys);
            }
            let mut eligible: HashMap<String, Vec<Value>> = HashMap::new();
            for i in 0..target.rows.len() {
                if let (Some(key), Some(group)) = (
                    target.value(i, &scope.reference.key),
                    target.value(i, &scope.target_scope),
                ) {
                    eligible.entry(group.to_unique_key()).or_default().push(key);
                }
            }
            let distinct = unique(child, &scope.reference.column);
            let mut rng = rng_for(seed, &table.table_name, &scope.reference.column);
            let mut values = Vec::with_capacity(table.row_count);
            for anchor_key in &assigned[&scope.via.column] {
                let key = anchor_key.to_unique_key();
                let value = anchor_scopes
                    .get(&key)
                    .and_then(|g| eligible.get_mut(g))
                    .and_then(|pool| pick(pool, distinct, &mut rng))
                    .with_context(|| {
                        format!(
                            "No same-scope parent for {}.{} via {}.{} = {key}",
                            child.name, scope.reference.column, scope.via.target, scope.via.key
                        )
                    })?;
                values.push(value);
            }
            assigned.insert(scope.reference.column.clone(), values);
        }
        for c in &mut bound.column_plans {
            if let Some(values) = assigned.remove(&c.column_name) {
                c.strategy = GenerationStrategy::ReferenceKeys(values);
                c.null_probability = 0.0;
            }
        }
        Ok(bound)
    }
}
