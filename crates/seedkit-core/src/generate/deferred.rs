//! Complete cyclic foreign keys after all parent pools are available.
use super::engine::{failed_check, DeferredUpdate, GeneratedData, MAX_ROW_RETRIES};
use super::foreign_key::ForeignKeyPool;
use super::plan::{GenerationPlan, GenerationStrategy};
use super::random::RandomStreams;
use super::unique::{KeyMode, UniqueTracker};
use super::value::Value;
use crate::error::{Result, SeedKitError};
use crate::graph::topo::DeferredEdge;
use crate::schema::types::DatabaseSchema;
use rand::Rng;

pub(super) fn validate(plan: &GenerationPlan, schema: &DatabaseSchema) -> Result<()> {
    for edge in &plan.deferred_edges {
        let Some(source) = plan
            .table_plans
            .iter()
            .find(|t| t.table_name == edge.source_table && t.row_count > 0)
        else {
            continue;
        };
        for name in &edge.source_columns {
            if !schema.tables[&edge.source_table].columns[name].nullable {
                return Err(SeedKitError::UnbreakableCycle {
                    tables: format!("{}.{} -> {}", edge.source_table, name, edge.target_table),
                });
            }
            if source.column_plans.iter().any(|column| {
                column.column_name == *name
                    && matches!(
                        column.strategy,
                        GenerationStrategy::ValueList { .. }
                            | GenerationStrategy::Pattern(_)
                            | GenerationStrategy::Range { .. }
                    )
            }) {
                return Err(SeedKitError::Config {
                    message: format!("Cannot set values, pattern or range for deferred foreign key {}.{name}. It must be NULL during INSERT. Remove the override or choose another nullable key in graph.break_cycle_at.", edge.source_table),
                });
            }
        }
    }
    Ok(())
}

// Old locks draw once per edge and row, in edge order, including rows
// whose INSERT already consumed a null draw in the sequential generator.
fn resolve_legacy(
    plan: &GenerationPlan,
    schema: &DatabaseSchema,
    generated: &mut GeneratedData,
    fk_pool: &ForeignKeyPool,
    streams: &mut RandomStreams,
) {
    for edge in &plan.deferred_edges {
        let Some(rows) = generated.tables.get(&edge.source_table) else {
            continue;
        };
        let key = edge.source_columns.join("\0");
        for row_index in 0..rows.len() {
            let rng = streams.stream(&edge.source_table, row_index, 0, "deferred", &key);
            let values = if let [col] = edge.target_columns.as_slice() {
                fk_pool
                    .pick_reference(&edge.target_table, col, rng)
                    .map(|v| vec![v])
            } else {
                use rand::prelude::IndexedRandom;
                fk_pool
                    .tuples(&edge.target_table, &edge.target_columns)
                    .choose(rng)
                    .cloned()
            };
            let Some(values) = values else { continue };
            for (column, value) in edge.source_columns.iter().zip(values) {
                if !schema.tables[&edge.source_table].columns[column].is_generated {
                    generated.deferred_updates.push(DeferredUpdate {
                        table_name: edge.source_table.clone(),
                        row_index,
                        column_name: column.clone(),
                        value,
                    });
                }
            }
        }
    }
}

struct Assignment<'a> {
    edge: &'a DeferredEdge,
    mode: KeyMode,
    key: String,
    null_rate: f64,
}

impl Assignment<'_> {
    fn values(
        &self,
        pool: &ForeignKeyPool,
        streams: &mut RandomStreams,
        row: usize,
        attempt: usize,
    ) -> Option<Vec<Value>> {
        let edge = self.edge;
        // A uniqueness retry must not change a deliberate NULL decision.
        if self.null_rate > 0.0
            && streams
                .stream(&edge.source_table, row, 0, "deferred-null", &self.key)
                .random_bool(self.null_rate)
        {
            return None;
        }
        let rng = streams.stream(&edge.source_table, row, attempt, "deferred", &self.key);
        let target = &edge.target_table;
        let unique_self = target == &edge.source_table && self.mode != KeyMode::Ordinary;
        let pick = |len: usize, rng: &mut RandomStreams| {
            if len == 0 || (unique_self && len == 1) {
                return None;
            }
            if attempt == 0 && self.mode != KeyMode::Ordinary {
                if row < len {
                    return Some(if unique_self { (row + 1) % len } else { row });
                }
                if self.mode == KeyMode::Distinct {
                    return None;
                }
            }
            if unique_self && row < len {
                Some((row + rng.random_range(1..len)) % len)
            } else {
                Some(rng.random_range(0..len))
            }
        };
        if let [column] = edge.target_columns.as_slice() {
            let parents = pool.get_pool(target, column)?;
            Some(vec![parents[pick(parents.len(), rng)?].clone()])
        } else {
            let parents = pool.tuples(target, &edge.target_columns);
            Some(parents[pick(parents.len(), rng)?].clone())
        }
    }
}

pub(super) fn resolve(
    plan: &GenerationPlan,
    schema: &DatabaseSchema,
    generated: &mut GeneratedData,
    pool: &ForeignKeyPool,
    streams: &mut RandomStreams,
    tracker: &mut UniqueTracker,
) -> Result<()> {
    if plan.deferred_edges.is_empty() {
        return Ok(());
    }
    if !plan.generator_version.uses_constraints() {
        resolve_legacy(plan, schema, generated, pool, streams);
        return Ok(());
    }

    // Rebuild uniqueness from completed rows instead of the INSERT placeholders.
    tracker.clear_values();
    for source in &plan.table_plans {
        let name = &source.table_name;
        let table = &schema.tables[name];
        let assignments: Vec<_> = plan
            .deferred_edges
            .iter()
            .filter(|e| e.source_table == *name)
            .map(|edge| Assignment {
                edge,
                mode: tracker.key_mode(table, &edge.source_columns),
                key: edge.source_columns.join("\0"),
                null_rate: source
                    .column_plans
                    .iter()
                    .filter(|c| edge.source_columns.contains(&c.column_name))
                    .map(|c| c.null_probability)
                    .fold(0.0_f64, f64::max),
            })
            .collect();
        if assignments.is_empty() {
            continue;
        }
        for (row_index, row) in generated.tables[name].iter().enumerate() {
            let mut completed = row.clone();
            let mut collision: Option<Vec<String>> = None;
            // Retry the conflicting relationships together. On the last pass
            // keep their INSERT placeholders, preserving unrelated assignments.
            for attempt in 0..=MAX_ROW_RETRIES + 1 {
                for assignment in &assignments {
                    let columns = &assignment.edge.source_columns;
                    if collision
                        .as_ref()
                        .is_some_and(|key| !columns.iter().any(|c| key.contains(c)))
                    {
                        continue;
                    }
                    let values = if attempt > MAX_ROW_RETRIES {
                        None
                    } else {
                        assignment.values(pool, streams, row_index, attempt)
                    };
                    for (i, column) in columns.iter().enumerate() {
                        if !table.columns[column].is_generated {
                            let value = values.as_ref().map_or(Value::Null, |v| v[i].clone());
                            completed.insert(column.clone(), value);
                        }
                    }
                }
                collision = tracker.collision_columns(table, &completed);
                if collision.is_none() {
                    break;
                }
            }
            if collision.is_some() {
                // A partial index may depend on the deferred value only in its
                // predicate. In that case the key itself cannot be resampled.
                completed = row.clone();
                if tracker.collision_columns(table, &completed).is_some() {
                    return Err(SeedKitError::Config {
                        message: format!(
                            "Deferred updates violate uniqueness in {name} at row {row_index}"
                        ),
                    });
                }
            }
            if let Some(check) = failed_check(table, &completed, plan.generator_version) {
                return Err(SeedKitError::Config {
                    message: format!(
                        "Deferred updates violate CHECK ({check}) in {name} at row {row_index}"
                    ),
                });
            }
            tracker.reserve_row(table, &completed);
            for (column, value) in completed {
                if row.get(&column) != Some(&value) {
                    generated.deferred_updates.push(DeferredUpdate {
                        table_name: name.clone(),
                        row_index,
                        column_name: column,
                        value,
                    });
                }
            }
        }
    }
    Ok(())
}
