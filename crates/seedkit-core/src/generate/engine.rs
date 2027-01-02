use crate::generate::random::{GeneratorVersion, RandomStreams};
use indexmap::IndexMap;
use rand::Rng;
use std::borrow::Cow;
use tracing::{debug, warn};

use crate::config::FixtureValue;
use crate::error::{Result, SeedKitError};
use crate::generate::foreign_key::ForeignKeyPool;
use crate::generate::locale::Locale;
use crate::generate::plan::*;
use crate::generate::predicate::RowFilter;
use crate::generate::providers::generate_localized;
use crate::generate::unique::{KeyMode, UniqueTracker};
use crate::generate::value::Value;
use crate::sample::stats::ColumnDistribution;
use crate::schema::types::{DataType, DatabaseSchema, DatabaseType, ParsedCheck, Table};

/// The result of generating data for all tables.
#[derive(Debug)]
pub struct GeneratedData {
    /// Map from table name to generated rows.
    /// Each row is an IndexMap (not HashMap) to preserve column insertion order,
    /// which ensures deterministic JSON/CSV output for lockfile reproducibility.
    pub tables: IndexMap<String, Vec<IndexMap<String, Value>>>,
    /// Deferred FK updates to execute after all inserts.
    pub deferred_updates: Vec<DeferredUpdate>,
}

/// A deferred FK update (for cycle-breaking).
#[derive(Debug)]
pub struct DeferredUpdate {
    pub table_name: String,
    pub row_index: usize,
    pub column_name: String,
    pub value: Value,
}

/// Progress reporting batch size — avoids terminal I/O overhead on every row.
const PROGRESS_BATCH_SIZE: usize = 100;

pub type Progress<'a> = Option<&'a dyn Fn(&str, usize, usize)>;

/// Execute a generation plan and produce all the data.
///
/// Omitted auto-increment keys have logical IDs starting at `sequence_offset + 1`.
/// Direct insertion resolves them to the keys the database assigns. Standalone
/// exports require the destination to allocate the planned IDs in row order.
pub fn execute_plan(
    plan: &GenerationPlan,
    schema: &DatabaseSchema,
    progress_callback: Progress<'_>,
) -> Result<GeneratedData> {
    generate(plan, schema, progress_callback, None)
}

/// Acyclic plans can discard completed rows after projecting their parent keys.
/// Scenario bindings and cycle resolution still need access to previous rows.
pub fn can_stream(plan: &GenerationPlan) -> bool {
    plan.scenario.is_empty()
        && plan.deferred_edges.is_empty()
        && plan.table_plans.iter().all(|t| {
            t.column_plans.iter().all(|c| {
                !matches!(
                    c.strategy,
                    GenerationStrategy::AutoIncrement | GenerationStrategy::Skip
                ) || (c.null_probability == 0.0
                    && t.records.iter().all(|r| !r.contains_key(&c.column_name)))
            })
        })
}

pub(crate) type Row = IndexMap<String, Value>;

/// A contiguous part of a table, including the empty batch for zero rows.
pub(crate) struct Batch<'a> {
    pub table: &'a TableGenerationPlan,
    pub start: usize,
    pub rows: &'a mut Vec<Row>,
}

type Consumer<'a> = dyn FnMut(Batch<'_>) -> Result<()> + 'a;

pub(crate) fn stream(
    plan: &GenerationPlan,
    schema: &DatabaseSchema,
    progress: Progress<'_>,
    mut consume: impl FnMut(Batch<'_>) -> Result<()>,
) -> Result<()> {
    if !can_stream(plan) {
        return Err(SeedKitError::Config {
            message: "This plan requires generation in memory".into(),
        });
    }
    generate(plan, schema, progress, Some(&mut consume)).map(drop)
}

fn generate(
    plan: &GenerationPlan,
    schema: &DatabaseSchema,
    progress_callback: Progress<'_>,
    mut consume: Option<&mut Consumer<'_>>,
) -> Result<GeneratedData> {
    super::deferred::validate(plan, schema)?;
    let mut streams = RandomStreams::new(plan.seed, plan.generator_version);
    let mut fk_pool = ForeignKeyPool::new();
    let mut consumers =
        std::collections::HashMap::<&str, std::collections::BTreeSet<&[String]>>::new();
    let mut last_use = std::collections::HashMap::new();
    for (index, source) in plan.table_plans.iter().enumerate() {
        if let Some(table) = schema.tables.get(&source.table_name) {
            for fk in table.local_foreign_keys() {
                last_use.insert(fk.referenced_table.as_str(), index);
                consumers
                    .entry(&fk.referenced_table)
                    .or_default()
                    .insert(&fk.referenced_columns);
            }
        }
    }
    let mut unique_tracker = UniqueTracker::with_version(plan.generator_version);
    let mut generated = GeneratedData {
        tables: IndexMap::new(),
        deferred_updates: Vec::new(),
    };

    // Check all counts and register unique constraints before allocating rows.
    for table_plan in &plan.table_plans {
        if let Some(message) = table_plan.sampled_count_warning() {
            return Err(SeedKitError::Config { message });
        }
        if let Some(table) = schema.tables.get(&table_plan.table_name) {
            for uc in &table.unique_constraints {
                let Some(predicate) = &uc.predicate else {
                    unique_tracker.register_constraint(&table_plan.table_name, &uc.columns);
                    continue;
                };
                match RowFilter::parse(predicate) {
                    Some(filter) => unique_tracker.register_partial(
                        &table_plan.table_name,
                        &uc.columns,
                        predicate,
                        filter,
                    ),
                    None => {
                        // Uniqueness on every row satisfies the partial index too.
                        warn!(
                            "Partial unique index {} on {}({}) has a WHERE clause SeedKit can't evaluate ({predicate}); enforcing it on every row",
                            uc.name.as_deref().unwrap_or("(unnamed)"),
                            table_plan.table_name,
                            uc.columns.join(", ")
                        );
                        unique_tracker.register_constraint(&table_plan.table_name, &uc.columns);
                    }
                }
            }
            // Also register PK as unique
            if let Some(pk) = &table.primary_key {
                unique_tracker.register_constraint(&table_plan.table_name, &pk.columns);
            }
        }
    }

    let total_rows = plan.total_rows();
    let mut rows_generated = 0usize;

    for (table_index, table_plan) in plan.table_plans.iter().enumerate() {
        let mut table_rows = Vec::new();
        let batch_size = if consume.is_some() {
            1000
        } else {
            table_plan.row_count.max(1)
        };
        table_rows
            .try_reserve_exact(batch_size.min(table_plan.row_count))
            .map_err(|_| SeedKitError::Config {
                message: format!(
                    "Cannot allocate {} rows for {}. Reduce the row count.",
                    table_plan.row_count, table_plan.table_name
                ),
            })?;
        let bound;
        let table_plan = if let Some(rules) = plan.scenario.get(&table_plan.table_name) {
            bound = rules
                .bind(
                    table_plan,
                    &generated,
                    schema,
                    plan.seed,
                    plan.sequence_offset,
                )
                .map_err(|err| SeedKitError::Config {
                    message: err.to_string(),
                })?;
            &bound
        } else {
            table_plan
        };
        let mut layout = Layout::new(
            table_plan,
            schema,
            &unique_tracker,
            plan.generator_version,
            &streams,
        )?;
        streams.prepare(table_plan);
        let table = schema.tables.get(&table_plan.table_name);
        if table_plan.records.is_empty() && plan.deferred_edges.is_empty() {
            // The sequence is injective. It does not need a second copy of
            // every integer in a hash set. Composite and partial keys remain.
            for col in &table_plan.column_plans {
                if matches!(col.strategy, GenerationStrategy::UniqueInteger { .. }) {
                    unique_tracker.forget_single(&table_plan.table_name, &col.column_name);
                }
            }
        }
        let mut start: usize = 0;
        loop {
            let end = start.saturating_add(batch_size).min(table_plan.row_count);
            table_rows.resize_with(end - start, || IndexMap::with_capacity(layout.fields.len()));
            for (i, row) in table_rows.iter_mut().enumerate() {
                let row_idx = start + i;
                generate_row(
                    row,
                    &layout,
                    row_idx,
                    &mut streams,
                    &fk_pool,
                    &mut unique_tracker,
                    RowSettings {
                        schema,
                        table_plan,
                        base_time: plan.base_time,
                        locale: plan.locale,
                        version: plan.generator_version,
                    },
                )?;

                layout.accept(row, row_idx, table_plan);
                rows_generated += 1;

                // Batched progress reporting — only call every N rows to reduce I/O overhead
                if let Some(cb) = progress_callback {
                    if rows_generated.is_multiple_of(PROGRESS_BATCH_SIZE)
                        || rows_generated == total_rows
                    {
                        cb(&table_plan.table_name, rows_generated, total_rows);
                    }
                }
            }

            if let Some(table) = table {
                if let Some(keys) = consumers.get(table.name.as_str()) {
                    let offset = plan
                        .sequence_offset
                        .checked_add(start as u64)
                        .filter(|v| {
                            v.checked_add(table_rows.len() as u64)
                                .is_some_and(|end| end <= i64::MAX as u64)
                        })
                        .ok_or_else(|| {
                            SeedKitError::Other(
                                "Generated key exceeds the supported integer range".into(),
                            )
                        })?;
                    fk_pool.record_table(table, &table_rows, keys, offset);
                }
            }
            if let Some(cb) = consume.as_mut() {
                cb(Batch {
                    table: table_plan,
                    start,
                    rows: &mut table_rows,
                })?;
            }
            if end == table_plan.row_count {
                break;
            }
            start = end;
        }
        unique_tracker.release(&table_plan.table_name);
        if consume.is_none() {
            generated
                .tables
                .insert(table_plan.table_name.clone(), table_rows);
        }
        if plan.deferred_edges.is_empty() {
            if let Some(table) = table {
                for fk in table.local_foreign_keys() {
                    if last_use.get(fk.referenced_table.as_str()) == Some(&table_index) {
                        fk_pool.release(&fk.referenced_table);
                    }
                }
            }
        }
    }

    super::deferred::resolve(
        plan,
        schema,
        &mut generated,
        &fk_pool,
        &mut streams,
        &mut unique_tracker,
    )?;
    Ok(generated)
}

/// Settings shared by every row of a run.
#[derive(Clone, Copy)]
struct RowSettings<'a> {
    schema: &'a DatabaseSchema,
    table_plan: &'a TableGenerationPlan,
    version: GeneratorVersion,
    /// Pinned timestamp that temporal values are derived from.
    base_time: chrono::NaiveDateTime,
    locale: Locale,
}

/// Maximum attempts to regenerate an entire row when a composite unique
/// constraint collision is detected.
pub(super) const MAX_ROW_RETRIES: usize = 50;

/// Attempts to regenerate a semantic value that falls outside the column's
/// CHECK bounds before drawing uniformly from within them.
const BOUNDED_RETRIES: usize = 20;

fn outside(value: &Value, (low, high): (f64, f64)) -> bool {
    let number = match value {
        Value::Int(i) => *i as f64,
        Value::Float(f) => *f,
        _ => return false,
    };
    number < low || number > high
}

/// The column's checks, with a one-sided bound closed off near its limit,
/// so `age > 100` draws ages just above 100 rather than anywhere up to the
/// type's maximum.
fn near_bound((low, high): (f64, f64)) -> (f64, f64) {
    let span = |limit: f64| 100_f64.max(limit.abs() * 0.5);
    if low.is_finite() && !high.is_finite() {
        (low, low + span(low))
    } else if high.is_finite() && !low.is_finite() {
        (high - span(high), high)
    } else {
        (low, high)
    }
}

/// Check supported predicates on complete values. SQL accepts an unknown
/// CHECK result (e.g. a NULL operand). Omitted values belong to the database.
pub(super) fn failed_check<'a>(
    table: &'a Table,
    row: &IndexMap<String, Value>,
    version: GeneratorVersion,
) -> Option<&'a str> {
    table.check_constraints.iter().find_map(|check| {
        let parsed = version.rule(check)?;
        let failed = match parsed {
            ParsedCheck::ColumnLessThan {
                left,
                right,
                or_equal,
                ..
            } => {
                use std::cmp::Ordering;
                let order = match (row.get(left)?, row.get(right)?) {
                    (Value::Int(a), Value::Int(b)) => Some(a.cmp(b)),
                    (Value::Float(a), Value::Float(b)) => a.partial_cmp(b),
                    (Value::Int(a), Value::Float(b)) => (*a as f64).partial_cmp(b),
                    (Value::Float(a), Value::Int(b)) => a.partial_cmp(&(*b as f64)),
                    (Value::Date(a), Value::Date(b)) => Some(a.cmp(b)),
                    (Value::Timestamp(a), Value::Timestamp(b)) => {
                        Some(a.and_utc().timestamp().cmp(&b.and_utc().timestamp()))
                    }
                    (Value::Time(a), Value::Time(b)) => Some(a.cmp(b)),
                    // Only the database knows the collation for text comparisons.
                    _ => return None,
                };
                match order {
                    Some(Ordering::Less) => false,
                    Some(Ordering::Equal) => !or_equal,
                    // An unordered pair (NaN) fails a strict order, as before.
                    Some(Ordering::Greater) | None => true,
                }
            }
            ParsedCheck::MinLength { column, min } => {
                matches!(row.get(column), Some(Value::String(s)) if s.chars().count() <= *min)
            }
            _ => false,
        };
        failed.then_some(check.expression.as_str())
    })
}

// Base 36 stays distinct under case-insensitive collations. Keep the
// low digits when bounded and left-pad for strict minimum-length checks.
fn unique_text(index: usize, offset: u64, min: usize, max: Option<u32>) -> Value {
    const DIGITS: &[u8; 36] = b"0123456789abcdefghijklmnopqrstuvwxyz";
    let mut n = u128::from(offset) + index as u128;
    let max = max.unwrap_or(u32::MAX) as usize;
    let mut digits = [b'0'; 13]; // 13 digits cover u64::MAX plus the offset.
    let mut width = 0;
    while n != 0 && width < max {
        width += 1;
        digits[digits.len() - width] = DIGITS[(n % 36) as usize];
        n /= 36;
    }
    let width = width.max(8).min(max);
    let key = std::str::from_utf8(&digits[digits.len() - width..]).expect("ASCII digits");
    Value::String(Cow::Owned(format!("{key:0>min$}")))
}

struct Field<'a> {
    max_chars: Option<usize>,
    integer: bool,
    parent_mode: KeyMode,
    column: Option<&'a crate::schema::types::Column>,
    unique: bool,
    ticks: Option<super::numeric::Ticks>,
    bounds: Option<(f64, f64)>,
    sequence: Option<Sequence>,
    weights: Vec<f64>,
}

/// Only advance after accepting the complete row. A retry, pinned record
/// or NULL must not consume a position in a finite key space.
struct Sequence {
    domain: super::numeric::Ticks,
    offset: u64,
    cursor: u128,
    pinned: std::collections::HashSet<i64>,
}
impl Sequence {
    fn value(&self) -> Option<i64> {
        (self.cursor < self.domain.count()).then(|| {
            (self.domain.low as i128
                + ((self.cursor + self.offset as u128) % self.domain.count()) as i128)
                as i64
        })
    }
    fn skip_pins(&mut self) {
        while self.value().is_some_and(|v| self.pinned.contains(&v)) {
            self.cursor += 1;
        }
    }
}

struct Layout<'a> {
    fields: Vec<Field<'a>>,
    composite_constraints: Vec<&'a Vec<String>>,
}
impl<'a> Layout<'a> {
    fn new(
        table_plan: &TableGenerationPlan,
        schema: &'a DatabaseSchema,
        unique_tracker: &UniqueTracker,
        version: GeneratorVersion,
        streams: &RandomStreams,
    ) -> Result<Self> {
        let mut composite_constraints = Vec::new();
        if let Some(table) = schema.tables.get(&table_plan.table_name) {
            for columns in table
                .unique_constraints
                .iter()
                .filter(|u| !unique_tracker.is_partial(&table_plan.table_name, u))
                .map(|u| &u.columns)
                .chain(table.primary_key.iter().map(|pk| &pk.columns))
            {
                let grouped = columns.len() > 1
                    || table_plan.column_plans.iter().any(|c| {
                        matches!(c.strategy, GenerationStrategy::CompositeReference)
                            && columns.contains(&c.column_name)
                    });
                if grouped && !composite_constraints.contains(&columns) {
                    composite_constraints.push(columns);
                }
            }
        }

        let table = schema.tables.get(&table_plan.table_name);
        let mut fields = Vec::with_capacity(table_plan.column_plans.len());
        for c in &table_plan.column_plans {
            let column = table.and_then(|t| t.columns.get(&c.column_name));
            let unique = table.is_some_and(|t| {
                let single = |cols: &[String]| cols == [c.column_name.as_str()];
                t.primary_key.as_ref().is_some_and(|p| single(&p.columns))
                    || t.unique_constraints
                        .iter()
                        .any(|u| single(&u.columns) && !unique_tracker.is_partial(&t.name, u))
            });
            let ticks = column.and_then(|col| c.range_ticks(col));
            let no_value = || SeedKitError::Config {
                message: format!(
                    "No representable numeric value for {}.{} within its range and checks",
                    table_plan.table_name, c.column_name
                ),
            };
            if version.uses_domains_v6()
                && matches!(c.strategy, GenerationStrategy::Range { .. })
                && ticks.is_none()
            {
                return Err(no_value());
            }
            // Changing column order or adding an unrelated field must not
            // change a sequence or consume any row's random draws.
            let key_offset =
                || streams.field_key(&table_plan.table_name, "unique-key", &c.column_name);
            let sequence_domain = match &c.strategy {
                GenerationStrategy::UniqueInteger { domain, offset } => {
                    Some((domain.ok_or_else(no_value)?, *offset))
                }
                GenerationStrategy::Range { .. } if unique && version.uses_domains_v6() => {
                    Some((ticks.ok_or_else(no_value)?, key_offset()))
                }
                GenerationStrategy::EnumValue { values }
                    if unique && version.uses_domains_v6() && !values.is_empty() =>
                {
                    Some((
                        super::numeric::Ticks {
                            low: 0,
                            high: values.len() as i64 - 1,
                            scale: None,
                        },
                        key_offset(),
                    ))
                }
                _ => None,
            };
            let sequence = if let Some((domain, offset)) = sequence_domain {
                let pinned = table_plan
                    .records
                    .iter()
                    .filter_map(|r| {
                        let v = r.get(&c.column_name)?;
                        match (&c.strategy, v) {
                            (GenerationStrategy::EnumValue { values }, Value::String(s)) => values
                                .iter()
                                .position(|v| v == s.as_ref())
                                .map(|i| i as i64),
                            (_, Value::Float(f)) => {
                                Some((f * 10_f64.powi(domain.scale.unwrap_or(0) as i32)).round()
                                    as i64)
                            }
                            (_, Value::Int(i)) => {
                                i.checked_mul(10i64.pow(domain.scale.unwrap_or(0)))
                            }
                            _ => None,
                        }
                    })
                    .collect();
                let mut seq = Sequence {
                    domain,
                    offset,
                    cursor: 0,
                    pinned,
                };
                seq.skip_pins();
                Some(seq)
            } else {
                None
            };
            let weights = match &c.strategy {
                GenerationStrategy::ValueList {
                    weights: Some(w), ..
                } => cumulative(w.iter().copied()),
                GenerationStrategy::Distribution {
                    distribution: ColumnDistribution::Categorical { values },
                } => cumulative(values.iter().map(|(_, w)| *w)),
                _ => Vec::new(),
            };
            fields.push(Field {
                max_chars: column
                    .filter(|c| c.data_type.is_string())
                    .and_then(|c| c.max_length)
                    .map(|n| n as usize),
                integer: column.is_some_and(|c| c.data_type.is_integer()),
                parent_mode: table
                    .filter(|_| matches!(c.strategy, GenerationStrategy::SharedPrimaryKey { .. }))
                    .map_or(KeyMode::Ordinary, |t| {
                        unique_tracker.key_mode(t, std::slice::from_ref(&c.column_name))
                    }),
                weights,
                column,
                unique,
                ticks,
                bounds: {
                    let checks = super::numeric::check_bounds(&c.check_constraints);
                    // A role such as a price or a salary can be larger than
                    // its column holds. identifiers-v9 keeps it inside the
                    // type as well as inside the checks.
                    let by_role = matches!(
                        c.strategy,
                        GenerationStrategy::SemanticProvider
                            | GenerationStrategy::Correlated { .. }
                    );
                    let domain = column
                        .filter(|_| by_role && version.uses_identifiers_v9())
                        .and_then(super::numeric::NumericFallback::for_column)
                        .and_then(|kind| kind.type_bounds());
                    match (checks, domain) {
                        (Some((low, high)), Some((min, max))) => {
                            Some((low.max(min), high.min(max)))
                        }
                        (checks, domain) => checks.or(domain),
                    }
                },
                sequence,
            });
        }
        Ok(Self {
            fields,
            composite_constraints,
        })
    }

    fn accept(&mut self, row: &IndexMap<String, Value>, index: usize, table: &TableGenerationPlan) {
        for (field, col) in self.fields.iter_mut().zip(&table.column_plans) {
            if let Some(seq) = &mut field.sequence {
                if !table
                    .records
                    .get(index)
                    .is_some_and(|r| r.contains_key(&col.column_name))
                    && row.get(&col.column_name).is_some_and(|v| !v.is_null())
                {
                    seq.cursor += 1;
                    seq.skip_pins();
                }
            }
        }
    }
}

/// Generate a single row for a table, with full retry for composite unique
/// constraint collisions.
///
/// The outer loop retries the entire row if a composite constraint fires.
/// Single-column unique constraints are retried at the column level (cheaper).
fn generate_row(
    row: &mut Row,
    layout: &Layout,
    row_index: usize,
    streams: &mut RandomStreams,
    fk_pool: &ForeignKeyPool,
    unique_tracker: &mut UniqueTracker,
    settings: RowSettings,
) -> Result<()> {
    let RowSettings {
        schema, table_plan, ..
    } = settings;
    let composite_constraints = &layout.composite_constraints;
    let mut attempts = 0;
    loop {
        generate_row_candidate(
            row,
            layout,
            (row_index, attempts),
            streams,
            fk_pool,
            unique_tracker,
            settings,
        )?;

        // Retry before reserving any keys. Independent column generators
        // cannot enforce comparisons between values in the same row.
        if let Some(check) = schema
            .tables
            .get(&table_plan.table_name)
            .filter(|_| settings.version.uses_constraints())
            .and_then(|table| failed_check(table, row, settings.version))
        {
            attempts += 1;
            if attempts >= MAX_ROW_RETRIES {
                return Err(SeedKitError::Config {
                    message: format!("Cannot satisfy CHECK ({check}) in {} at row {row_index} after {attempts} attempts", table_plan.table_name),
                });
            }
            continue;
        }

        // Check all composite unique constraints against the candidate row.
        let mut collision = false;
        for columns in composite_constraints {
            let values: Vec<&Value> = columns.iter().filter_map(|col| row.get(col)).collect();

            if values.len() == columns.len()
                && values.iter().all(|v| !v.is_null())
                && unique_tracker.contains(&table_plan.table_name, columns, &values)
            {
                collision = true;
                break;
            }
        }

        // Partial unique indexes apply only to the rows they match.
        collision = collision || unique_tracker.partial_collision(&table_plan.table_name, row);

        if !collision {
            if let Some(table) = schema.tables.get(&table_plan.table_name) {
                unique_tracker.reserve_row(table, row);
            }
            return Ok(());
        }

        attempts += 1;
        if attempts >= MAX_ROW_RETRIES {
            // Find which constraint failed for the error message
            let failed_cols = composite_constraints
                .iter()
                .map(|cols| cols.join(", "))
                .collect::<Vec<_>>()
                .join("; ");
            return Err(SeedKitError::CompositeUniqueExhausted {
                table: table_plan.table_name.clone(),
                columns: failed_cols,
                row_index,
                max_retries: MAX_ROW_RETRIES,
            });
        }

        debug!(
            "Composite unique collision on {} at row {}, retrying (attempt {}/{})",
            table_plan.table_name, row_index, attempts, MAX_ROW_RETRIES
        );
    }
}

/// Resolve the plan's typed provider, including the legacy lock paths.
fn generate_field(
    settings: RowSettings,
    col_plan: &ColumnGenerationPlan,
    field: &Field,
    rng: &mut RandomStreams,
    index: usize,
    max_chars: Option<usize>,
) -> Result<Value> {
    let RowSettings {
        table_plan,
        locale,
        version,
        base_time,
        ..
    } = settings;

    if let Some(allowed) = &col_plan.allowed_values {
        use rand::prelude::IndexedRandom;
        return allowed
            .choose(rng)
            .cloned()
            .or_else(|| col_plan.nullable.then_some(Value::Null))
            .ok_or_else(|| SeedKitError::Config {
                message: format!(
                    "No value satisfies the CHECK lists for {}.{}",
                    table_plan.table_name, col_plan.column_name
                ),
            });
    }
    match &col_plan.strategy {
        GenerationStrategy::ClientId(id) => {
            return Ok(super::client_id::generate(*id, rng, base_time))
        }
        GenerationStrategy::UniqueText {
            offset,
            min_length,
            max_length,
        } => {
            if *min_length > max_length.unwrap_or(u32::MAX) as usize {
                return Err(SeedKitError::Config { message: format!(
                            "{}.{} needs at least {min_length} characters, exceeding its declared length",
                            table_plan.table_name, col_plan.column_name
                        ) });
            }
            // Preserve the row number when fitting a generated label to a short column.
            if col_plan.semantic_type.is_label() {
                let suffix = format!(" {}", offset % 100_000 + index as u64 + 1);
                if max_chars.is_none_or(|width| width > suffix.len()) {
                    let label = generate_localized(
                        locale,
                        col_plan.semantic_type,
                        rng,
                        index,
                        &[],
                        base_time,
                    );
                    if let Value::String(label) =
                        fit_length(label, max_chars.map(|width| width - suffix.len()))
                    {
                        let mut text = label.into_owned();
                        text.push_str(&suffix);
                        if text.chars().count() >= *min_length {
                            return Ok(Value::String(Cow::Owned(text)));
                        }
                    }
                }
            }
            return Ok(unique_text(index, *offset, *min_length, *max_length));
        }
        GenerationStrategy::MySqlBirthDate => {
            // Birth dates are stored at midnight. The epoch itself is
            // reserved, so the first complete day is January 2, 1970.
            let first = chrono::NaiveDate::from_ymd_opt(1970, 1, 2).unwrap();
            let latest = base_time.date() - chrono::Months::new(18 * 12);
            if latest < first {
                return Err(SeedKitError::Config { message: format!(
                            "No adult birth date fits MySQL TIMESTAMP for {}.{}. Choose a later --as-of or use DATE.",
                            table_plan.table_name, col_plan.column_name
                        ) });
            }
            let days = rng.random_range(0..=(latest - first).num_days());
            return Ok(Value::Date(first + chrono::Duration::days(days)));
        }
        GenerationStrategy::Typed(kind) => {
            return Ok(kind.sample(rng, col_plan.semantic_type, index, base_time, locale))
        }
        GenerationStrategy::Pattern(pattern) => {
            return Ok(Value::String(Cow::Owned(pattern.sample(rng, index))))
        }
        GenerationStrategy::Range { .. } if version.uses_domains_v6() => {
            return Ok(field.ticks.expect("validated range").sample(rng))
        }
        GenerationStrategy::Range { min, max, decimals } => {
            return Ok(sample_range(rng, *min, *max, *decimals))
        }
        _ => {}
    }
    if let GenerationStrategy::NumericFallback(kind) = &col_plan.strategy {
        kind.sample(rng, &col_plan.check_constraints)
            .ok_or_else(|| SeedKitError::Config {
                message: format!(
                    "No representable numeric value for {}.{} within its checks",
                    table_plan.table_name, col_plan.column_name
                ),
            })
    } else {
        let value = generate_localized(
            locale,
            col_plan.semantic_type,
            rng,
            index,
            if version.uses_domains_v6() {
                &[]
            } else {
                &col_plan.check_constraints
            },
            base_time,
        );
        let value = if col_plan.semantic_type == crate::classify::semantic::SemanticType::Ssn {
            fit_ssn(value, max_chars)
        } else {
            value
        };
        Ok(fit_length(value, max_chars))
    }
}

/// All inputs for one cell, including the original provider for retries.
/// The row decides omissions and nulls before asking a cell for a value.
struct Cell<'a> {
    settings: RowSettings<'a>,
    col_plan: &'a ColumnGenerationPlan,
    field: &'a Field<'a>,
    row_index: usize,
    fk_pool: &'a ForeignKeyPool,
    unique_tracker: &'a UniqueTracker,
}

impl Cell<'_> {
    fn store(&self, value: Value) -> Value {
        let RowSettings {
            schema, version, ..
        } = self.settings;
        let col_plan = self.col_plan;
        let Field {
            integer, column, ..
        } = *self.field;
        match value {
            Value::Timestamp(t)
                if version.uses_semantics_v5()
                    && integer
                    && schema.database_type == DatabaseType::SQLite =>
            {
                Value::Int(t.and_utc().timestamp())
            }
            Value::Timestamp(t)
                if version.uses_semantics_v5()
                    && column.is_some_and(|c| c.data_type == DataType::Date) =>
            {
                Value::Date(t.date())
            }
            Value::Float(x)
                if integer
                    && (version.uses_constraints()
                        || matches!(
                            col_plan.strategy,
                            GenerationStrategy::Distribution { .. }
                        )) =>
            {
                Value::Int(x.round() as i64)
            }
            Value::Bool(b) if integer && version.uses_constraints() => Value::Int(i64::from(b)),
            other => other,
        }
    }

    fn provider(&self, rng: &mut RandomStreams, index: usize) -> Result<Value> {
        let col_plan = self.col_plan;
        let value = generate_field(
            self.settings,
            col_plan,
            self.field,
            rng,
            index,
            self.field.max_chars,
        )?;
        if matches!(col_plan.strategy, GenerationStrategy::SemanticProvider)
            && col_plan.allowed_values.is_none()
        {
            return Ok(self.store(value));
        }
        Ok(value)
    }

    fn initial(&self, rng: &mut RandomStreams, correlated_values: &mut Row) -> Result<Value> {
        let col_plan = self.col_plan;
        let row_index = self.row_index;
        let value = match &col_plan.strategy {
            GenerationStrategy::CompositeReference => unreachable!("assigned as a tuple"),
            GenerationStrategy::UniqueInteger { .. } => unreachable!("assigned from sequence"),
            GenerationStrategy::ExternalReference { target } => {
                if !col_plan.nullable {
                    return Err(SeedKitError::Config {
                        message: format!("{}.{} references {target} outside the generation plan. Include the parent or configure [[existing_parents]] for this relationship", self.settings.table_plan.table_name, col_plan.column_name),
                    });
                }
                Value::Null
            }
            GenerationStrategy::Unsupported { type_name } => {
                if !col_plan.nullable {
                    return Err(SeedKitError::Config {
                        message: super::typed::unsupported_message(
                            &self.settings.table_plan.table_name,
                            &col_plan.column_name,
                            type_name,
                            self.settings.schema.database_type,
                            true,
                        ),
                    });
                }
                Value::Null
            }
            GenerationStrategy::ReferenceKeys(keys) => keys[row_index % keys.len()].clone(),
            GenerationStrategy::Skip | GenerationStrategy::AutoIncrement => {
                unreachable!("omitted columns")
            }
            GenerationStrategy::Deferred => {
                // Insert NULL for now, will be updated later
                Value::Null
            }
            GenerationStrategy::SharedPrimaryKey {
                referenced_table,
                referenced_column,
            } => {
                // Pair each child with a distinct generated parent. A second
                // independently allocated sequence can refer to older parents.
                let mode = self.field.parent_mode;
                let parents = self
                    .fk_pool
                    .get_pool(referenced_table, referenced_column)
                    .unwrap_or_default();
                match mode.pick(parents, row_index, rng) {
                    Some(parent) => parent.clone(),
                    None if col_plan.nullable && mode == KeyMode::Partial => Value::Null,
                    None => return Err(SeedKitError::Other(format!(
                        "No distinct parent in {referenced_table}.{referenced_column} for {}.{} row {row_index}",
                        self.settings.table_plan.table_name, col_plan.column_name
                    ))),
                }
            }
            GenerationStrategy::ForeignKeyReference {
                referenced_table,
                referenced_column,
            } => match self
                .fk_pool
                .pick_reference(referenced_table, referenced_column, rng)
            {
                Some(v) => v,
                None => {
                    if col_plan.nullable {
                        Value::Null
                    } else {
                        return Err(SeedKitError::ForeignKeyResolution {
                            source_table: self.settings.table_plan.table_name.clone(),
                            source_column: col_plan.column_name.clone(),
                            target_table: referenced_table.clone(),
                            target_column: referenced_column.clone(),
                        });
                    }
                }
            },
            GenerationStrategy::EnumValue { values } => {
                if values.is_empty() {
                    Value::Null
                } else {
                    let idx = rng.random_range(0..values.len());
                    Value::String(Cow::Owned(values[idx].clone()))
                }
            }
            GenerationStrategy::Correlated { .. } => {
                // Use pre-generated correlated value
                let value = correlated_values
                    .shift_remove(&col_plan.column_name)
                    .unwrap_or_else(|| {
                        generate_localized(
                            self.settings.locale,
                            col_plan.semantic_type,
                            rng,
                            row_index,
                            &col_plan.check_constraints,
                            self.settings.base_time,
                        )
                    });
                fit_length(value, self.field.max_chars)
            }
            GenerationStrategy::SemanticProvider
            | GenerationStrategy::ClientId(_)
            | GenerationStrategy::MySqlBirthDate
            | GenerationStrategy::UniqueText { .. }
            | GenerationStrategy::NumericFallback(_)
            | GenerationStrategy::Typed(_)
            | GenerationStrategy::Pattern(_)
            | GenerationStrategy::Range { .. } => self.provider(rng, row_index)?,
            GenerationStrategy::ValueList { values, .. } => {
                pick_literal(values, &self.field.weights, rng)
            }
            GenerationStrategy::Distribution { ref distribution } => fit_length(
                sample_distribution(distribution, &self.field.weights, rng),
                self.field.max_chars,
            ),
        };

        Ok(match col_plan.strategy {
            GenerationStrategy::Distribution { .. } | GenerationStrategy::Correlated { .. } => {
                self.store(value)
            }
            _ => value,
        })
    }

    fn bounded(&self, value: Value, rng: &mut RandomStreams) -> Result<Value> {
        let col_plan = self.col_plan;
        let row_index = self.row_index;
        let Some(bounds) = self.field.bounds else {
            return Ok(value);
        };
        if !matches!(
            col_plan.strategy,
            GenerationStrategy::SemanticProvider | GenerationStrategy::Correlated { .. }
        ) || !outside(&value, bounds)
        {
            return Ok(value);
        }
        // V1–V5 must consume the historical provider draws on replay.
        // identifiers-v9 draws again too, so a salary that is too large for
        // NUMERIC(7,2) becomes a smaller salary rather than any small number.
        let version = self.settings.version;
        if (!version.uses_domains_v6() || version.uses_identifiers_v9())
            && matches!(col_plan.strategy, GenerationStrategy::SemanticProvider)
        {
            for _ in 0..BOUNDED_RETRIES {
                let candidate = self.provider(rng, row_index)?;
                if !outside(&candidate, bounds) {
                    return Ok(candidate);
                }
            }
        }
        let Some(kind) = self
            .field
            .column
            .and_then(super::numeric::NumericFallback::for_column)
        else {
            return Ok(value);
        };
        kind.sample_bounds(rng, near_bound(bounds))
            .ok_or_else(|| SeedKitError::Config {
                message: format!(
                    "No representable numeric value for {}.{} within its checks",
                    self.settings.table_plan.table_name, col_plan.column_name
                ),
            })
    }

    fn distinct(&self, mut value: Value, rng: &mut RandomStreams) -> Result<Value> {
        let col_plan = self.col_plan;
        let row_index = self.row_index;

        if self.field.unique && !value.is_null() {
            let mut col_attempts = 0;
            while self.unique_tracker.contains(
                &self.settings.table_plan.table_name,
                std::slice::from_ref(&col_plan.column_name),
                &[&value],
            ) {
                col_attempts += 1;
                if matches!(col_plan.strategy, GenerationStrategy::ReferenceKeys(_))
                    || col_attempts >= self.unique_tracker.max_retries
                {
                    return Err(SeedKitError::UniqueExhausted {
                        table: self.settings.table_plan.table_name.clone(),
                        column: col_plan.column_name.clone(),
                        row_index,
                        max_retries: self.unique_tracker.max_retries,
                    });
                }
                value = match &col_plan.strategy {
                    GenerationStrategy::ValueList { values, .. } => {
                        pick_literal(values, &self.field.weights, rng)
                    }
                    GenerationStrategy::SharedPrimaryKey {
                        referenced_table,
                        referenced_column,
                    }
                    | GenerationStrategy::ForeignKeyReference {
                        referenced_table,
                        referenced_column,
                    } => self
                        .fk_pool
                        .pick_reference(referenced_table, referenced_column, rng)
                        .ok_or_else(|| SeedKitError::ForeignKeyResolution {
                            source_table: self.settings.table_plan.table_name.clone(),
                            source_column: col_plan.column_name.clone(),
                            target_table: referenced_table.clone(),
                            target_column: referenced_column.clone(),
                        })?,
                    GenerationStrategy::Distribution { distribution }
                        if self.settings.version.uses_domains_v6() =>
                    {
                        self.store(fit_length(
                            sample_distribution(distribution, &self.field.weights, rng),
                            self.field.max_chars,
                        ))
                    }
                    GenerationStrategy::EnumValue { values }
                        if self.settings.version.uses_domains_v6() =>
                    {
                        Value::String(values[rng.random_range(0..values.len())].clone().into())
                    }
                    _ => self.provider(rng, row_index + col_attempts)?,
                };
            }
        }
        Ok(value)
    }

    fn validate(&self, value: &Value) -> Result<()> {
        if value.is_null() {
            return Ok(());
        }
        let col_plan = self.col_plan;
        let row_index = self.row_index;
        let valid = match &col_plan.strategy {
            GenerationStrategy::EnumValue { values } => {
                matches!(value, Value::String(s) if values.iter().any(|v| v==s.as_ref()))
            }
            GenerationStrategy::Distribution {
                distribution: ColumnDistribution::Numeric { .. },
            } => matches!(value, Value::Int(_) | Value::Float(_)),
            _ => true,
        };
        if !valid || self.field.bounds.is_some_and(|b| outside(value, b)) {
            return Err(SeedKitError::Config {
                message: format!(
                    "Generated value violates the type or CHECK bounds of {}.{} at row {row_index}. If replaying an old lock, generate a fresh lock",
                    self.settings.table_plan.table_name, col_plan.column_name
                ),
            });
        }
        // Relative dates can cross a storage boundary even with a valid pin.
        let time = match value {
            Value::Timestamp(t) => Some(*t),
            Value::Date(d) => Some(d.and_time(chrono::NaiveTime::MIN)),
            _ => None,
        };
        if let Some(reason) = time
            .zip(self.field.column)
            .and_then(|(t, c)| time_range_error(self.settings.schema.database_type, c, t))
        {
            return Err(SeedKitError::Config { message: format!(
                "Generated date outside the range for {}.{}. {reason}. Choose an --as-of farther from the boundary.",
                self.settings.table_plan.table_name, col_plan.column_name
            ) });
        }

        Ok(())
    }
}

/// Generate a single candidate row (columns only, no composite unique check).
fn generate_row_candidate(
    row: &mut Row,
    layout: &Layout,
    (row_index, attempt): (usize, usize),
    streams: &mut RandomStreams,
    fk_pool: &ForeignKeyPool,
    unique_tracker: &mut UniqueTracker,
    settings: RowSettings,
) -> Result<()> {
    let RowSettings {
        table_plan,
        base_time,
        locale,
        version,
        ..
    } = settings;
    // Keep the column names and map storage across batches and retries.
    // Only the values change in a fixed layout. Rebuild a tail if the
    // emitted columns change (e.g. nullable defaults in legacy locks).
    let mut cursor = 0;
    let mut put = |name: &String, value: Value| {
        if let Some((_, slot)) = row.get_index_mut(cursor).filter(|(key, _)| *key == name) {
            *slot = value;
        } else {
            row.truncate(cursor);
            row.insert(name.clone(), value);
        }
        cursor += 1;
    };

    // First pass: generate correlated groups
    let mut correlated_values: IndexMap<String, Value> = IndexMap::new();
    for (i, group_plan) in table_plan.correlation_groups.iter().enumerate() {
        let rng = streams.field(
            table_plan.column_plans.len() + i,
            &table_plan.table_name,
            row_index,
            attempt,
            "group",
            &group_plan.stream_name,
        );
        let group_values = crate::generate::correlated::generate_for_version(
            group_plan, row_index, rng, base_time, locale, version,
        );
        for (col_name, value) in group_values {
            correlated_values.insert(col_name, value);
        }
    }

    let record = table_plan.records.get(row_index);
    for (i, col_plan) in table_plan.column_plans.iter().enumerate() {
        if let Some(value) = record.and_then(|r| r.get(&col_plan.column_name)) {
            if version.uses_domains_v6()
                && layout.fields[i].bounds.is_some_and(|b| outside(value, b))
            {
                return Err(SeedKitError::Config {
                    message: format!(
                        "Scenario value outside CHECK bounds for {}.{} at row {row_index}",
                        table_plan.table_name, col_plan.column_name
                    ),
                });
            }
            if unique_tracker.contains(
                &table_plan.table_name,
                std::slice::from_ref(&col_plan.column_name),
                &[value],
            ) {
                return Err(SeedKitError::Config {
                    message: format!(
                        "Duplicate fixed value for {}.{} in scenario record {}",
                        table_plan.table_name,
                        col_plan.column_name,
                        row_index + 1
                    ),
                });
            }
            put(&col_plan.column_name, value.clone());
            continue;
        }
        if matches!(col_plan.strategy, GenerationStrategy::CompositeReference) {
            continue;
        }
        let field = &layout.fields[i];
        if matches!(
            col_plan.strategy,
            GenerationStrategy::AutoIncrement | GenerationStrategy::Skip
        ) && col_plan.null_probability == 0.0
        {
            continue;
        }
        let rng = streams.field(
            i,
            &table_plan.table_name,
            row_index,
            attempt,
            "column",
            &col_plan.column_name,
        );
        if col_plan.draw_null(rng, version) {
            put(&col_plan.column_name, Value::Null);
            continue;
        }

        if let Some(seq) = &field.sequence {
            let n = seq.value().ok_or_else(|| SeedKitError::UniqueExhausted {
                table: table_plan.table_name.clone(),
                column: col_plan.column_name.clone(),
                row_index,
                max_retries: 0,
            })?;
            let value = match &col_plan.strategy {
                GenerationStrategy::EnumValue { values } => {
                    Value::String(values[n as usize].clone().into())
                }
                _ => seq.domain.value(n),
            };
            put(&col_plan.column_name, value);
            continue;
        }

        if matches!(
            col_plan.strategy,
            GenerationStrategy::AutoIncrement | GenerationStrategy::Skip
        ) {
            continue;
        }
        let cell = Cell {
            settings,
            col_plan,
            field,
            row_index,
            fk_pool,
            unique_tracker,
        };
        let value = cell.initial(rng, &mut correlated_values)?;
        let value = cell.bounded(value, rng)?;
        let value = cell.distinct(value, rng)?;
        cell.validate(&value)?;
        put(&col_plan.column_name, value);
    }

    row.truncate(cursor);
    assign_composite(
        row,
        settings,
        streams,
        fk_pool,
        unique_tracker,
        row_index,
        attempt,
    )?;
    for col in &table_plan.column_plans {
        if let (Some(allowed), Some(value)) = (&col.allowed_values, row.get(&col.column_name)) {
            if !value.is_null() && !allowed.contains(value) {
                return Err(SeedKitError::Config {
                    message: format!(
                        "Value for {}.{} is outside its CHECK list on row {row_index}",
                        table_plan.table_name, col.column_name
                    ),
                });
            }
        }
    }
    Ok(())
}

fn assign_composite(
    row: &mut IndexMap<String, Value>,
    settings: RowSettings,
    streams: &mut RandomStreams,
    fk_pool: &ForeignKeyPool,
    unique_tracker: &UniqueTracker,
    row_index: usize,
    attempt: usize,
) -> Result<()> {
    let RowSettings {
        table_plan, schema, ..
    } = settings;
    if table_plan
        .column_plans
        .iter()
        .any(|c| matches!(c.strategy, GenerationStrategy::CompositeReference))
    {
        let table = &schema.tables[&table_plan.table_name];
        for fk in table.local_foreign_keys() {
            if fk.source_columns.len() < 2
                || !table_plan.column_plans.iter().any(|c| {
                    matches!(c.strategy, GenerationStrategy::CompositeReference)
                        && fk.source_columns.contains(&c.column_name)
                })
            {
                continue;
            }
            let pool = fk_pool.tuples(&fk.referenced_table, &fk.referenced_columns);
            let fixed = fk
                .source_columns
                .iter()
                .enumerate()
                .filter_map(|(i, name)| row.get(name).map(|v| (i, v)))
                .collect::<Vec<_>>();
            let all_nullable = fk
                .source_columns
                .iter()
                .all(|col| table.columns[col].nullable);
            let edge = fk.source_columns.join("\0");
            let rng = streams.stream(
                &table_plan.table_name,
                row_index,
                attempt,
                "composite",
                &edge,
            );
            let values = if fixed.is_empty() {
                unique_tracker
                    .key_mode(table, &fk.source_columns)
                    .pick(pool, row_index, rng)
            } else {
                use rand::seq::IteratorRandom;
                pool.iter()
                    .filter(|tuple| fixed.iter().all(|(i, v)| &tuple[*i] == *v))
                    .choose(rng)
            };
            if let Some(tuple) = values {
                row.extend(
                    fk.source_columns
                        .iter()
                        .zip(tuple)
                        .filter(|(c, _)| !table.columns[*c].is_generated)
                        .map(|(c, v)| (c.clone(), v.clone())),
                );
            } else if all_nullable && fixed.is_empty() {
                row.extend(
                    fk.source_columns
                        .iter()
                        .filter(|c| !table.columns[*c].is_generated)
                        .map(|c| (c.clone(), Value::Null)),
                );
            } else {
                return Err(SeedKitError::ForeignKeyResolution {
                    source_table: table.name.clone(),
                    source_column: fk.source_columns.join(", "),
                    target_table: fk.referenced_table.clone(),
                    target_column: fk.referenced_columns.join(", "),
                });
            }
        }
    }
    Ok(())
}

/// Shorten generated text to a bounded column's character limit. PostgreSQL
/// and MySQL reject longer values. Configured literals are left unchanged.
fn fit_length(value: Value, max_chars: Option<usize>) -> Value {
    let end = match (&value, max_chars) {
        (Value::String(text), Some(max)) => text.char_indices().nth(max).map(|(end, _)| end),
        _ => None,
    };
    match (value, end) {
        (Value::String(text), Some(end)) => Value::String(Cow::Owned(text[..end].to_owned())),
        (value, _) => value,
    }
}

/// An SSN is 11 characters with its dashes. A shorter column, such as
/// CHAR(9), holds the digits alone.
fn fit_ssn(value: Value, max_chars: Option<usize>) -> Value {
    match (value, max_chars) {
        (Value::String(text), Some(max)) if max < text.len() => {
            Value::String(Cow::Owned(text.replace('-', "")))
        }
        (value, _) => value,
    }
}

/// A number in `[min, max]`: a whole number when `decimals` is `None`,
/// otherwise rounded to that many decimal places without leaving the range.
fn sample_range(rng: &mut impl Rng, min: f64, max: f64, decimals: Option<u32>) -> Value {
    match decimals {
        None => {
            let (low, high) = integer_bounds(min, max);
            Value::Int(if low <= high {
                rng.random_range(low..=high)
            } else {
                min.round() as i64
            })
        }
        Some(places) => {
            let scale = 10f64.powi(places as i32);
            let raw = if min < max {
                rng.random_range(min..=max)
            } else {
                min
            };
            let rounded = (raw * scale).round() / scale;
            Value::Float(if rounded > max {
                (max * scale).floor() / scale
            } else if rounded < min {
                (min * scale).ceil() / scale
            } else {
                rounded
            })
        }
    }
}

// Match the historical sum order, strict upper bound, and RNG consumption.
fn cumulative(weights: impl Iterator<Item = f64>) -> Vec<f64> {
    weights
        .scan(0.0, |sum, w| {
            *sum += w.max(0.0);
            Some(*sum)
        })
        .collect()
}

fn weighted_index(prefix: &[f64], len: usize, rng: &mut impl Rng) -> usize {
    let Some(&total) = prefix.last().filter(|&&w| w > 0.) else {
        return rng.random_range(0..len);
    };
    let roll = rng.random::<f64>() * total;
    prefix.partition_point(|v| *v <= roll).min(len - 1)
}

fn pick_literal(values: &[FixtureValue], prefix: &[f64], rng: &mut impl Rng) -> Value {
    if values.is_empty() {
        return Value::Null;
    }
    if values.len() == 1 && !prefix.is_empty() {
        return values[0].to_value();
    }
    values[weighted_index(prefix, values.len(), rng)].to_value()
}

fn sample_distribution(
    distribution: &ColumnDistribution,
    prefix: &[f64],
    rng: &mut impl Rng,
) -> Value {
    match distribution {
        ColumnDistribution::Categorical { values } => {
            if values.is_empty() {
                return Value::Null;
            }
            Value::String(
                values[weighted_index(prefix, values.len(), rng)]
                    .0
                    .clone()
                    .into(),
            )
        }
        ColumnDistribution::Numeric {
            min,
            max,
            mean,
            stddev,
        } => {
            if *stddev <= 0.0 || min == max {
                // No variance — return the mean (clamped)
                let val = mean.clamp(*min, *max);
                return Value::Float(val);
            }
            // Box-Muller transform for normal distribution
            let normal = box_muller_normal(rng);
            let raw = mean + stddev * normal;
            let clamped = raw.clamp(*min, *max);
            Value::Float(clamped)
        }
        ColumnDistribution::Ratio { .. } => {
            // Ratios affect row counts at plan level, not individual values
            Value::Null
        }
    }
}

/// Box-Muller transform: generate a standard normal random variable.
fn box_muller_normal(rng: &mut impl Rng) -> f64 {
    let u1: f64 = rng.random::<f64>().max(f64::MIN_POSITIVE); // avoid log(0)
    let u2: f64 = rng.random::<f64>();
    (-2.0 * u1.ln()).sqrt() * (2.0 * std::f64::consts::PI * u2).cos()
}

#[cfg(test)]
mod tests {
    use super::*;
    fn generate_from_distribution(dist: &ColumnDistribution, rng: &mut impl Rng) -> Value {
        sample_distribution(dist, &[], rng)
    }
    use crate::schema::types::*;
    use rand::rngs::StdRng;
    use rand::SeedableRng;
    use std::borrow::Cow;

    /// Build a minimal plan with a single table + single column using the given strategy.
    fn single_column_plan(
        table: &str,
        column: &str,
        strategy: GenerationStrategy,
        row_count: usize,
    ) -> GenerationPlan {
        GenerationPlan {
            scenario: Default::default(),
            table_plans: vec![TableGenerationPlan {
                records: Vec::new(),
                table_name: table.to_string(),
                row_count,
                sampled_ratio: None,
                column_plans: vec![ColumnGenerationPlan {
                    column_name: column.to_string(),
                    semantic_type: crate::classify::semantic::SemanticType::Unknown,
                    strategy,
                    nullable: false,
                    null_probability: 0.0,
                    allowed_values: None,
                    check_constraints: Vec::new(),
                }],
                correlation_groups: Vec::new(),
            }],
            deferred_edges: Vec::new(),
            seed: 42,
            default_row_count: row_count,
            base_time: chrono::Utc::now().naive_utc(),
            generator_version: Default::default(),
            sequence_offset: 0,
            locale: Default::default(),
        }
    }

    fn empty_schema() -> DatabaseSchema {
        let mut schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "test".to_string());
        let table = Table::new("items".to_string());
        schema.tables.insert("items".to_string(), table);
        schema
    }

    #[test]
    fn test_value_list_uniform_distribution() {
        let plan = single_column_plan(
            "items",
            "color",
            GenerationStrategy::ValueList {
                values: vec!["red".into(), "blue".into(), "green".into()],
                weights: None,
            },
            300,
        );
        let schema = empty_schema();
        let data = execute_plan(&plan, &schema, None).unwrap();
        let rows = &data.tables["items"];
        assert_eq!(rows.len(), 300);

        // All values should be from the list
        for row in rows {
            let val = row.get("color").unwrap();
            match val {
                Value::String(s) => {
                    assert!(
                        s == "red" || s == "blue" || s == "green",
                        "Unexpected value: {}",
                        s
                    );
                }
                _ => panic!("Expected String, got {:?}", val),
            }
        }

        // Each value should appear at least once (with 300 rows and 3 values, extremely likely)
        let count_red = rows
            .iter()
            .filter(|r| r.get("color") == Some(&Value::String(Cow::Owned("red".into()))))
            .count();
        let count_blue = rows
            .iter()
            .filter(|r| r.get("color") == Some(&Value::String(Cow::Owned("blue".into()))))
            .count();
        let count_green = rows
            .iter()
            .filter(|r| r.get("color") == Some(&Value::String(Cow::Owned("green".into()))))
            .count();
        assert!(count_red > 0, "red should appear");
        assert!(count_blue > 0, "blue should appear");
        assert!(count_green > 0, "green should appear");
        assert_eq!(count_red + count_blue + count_green, 300);
    }

    #[test]
    fn test_value_list_weighted_distribution() {
        // 90% "a", 10% "b" — over 1000 rows, "a" should dominate
        let plan = single_column_plan(
            "items",
            "tag",
            GenerationStrategy::ValueList {
                values: vec!["a".into(), "b".into()],
                weights: Some(vec![0.9, 0.1]),
            },
            1000,
        );
        let schema = empty_schema();
        let data = execute_plan(&plan, &schema, None).unwrap();
        let rows = &data.tables["items"];

        let count_a = rows
            .iter()
            .filter(|r| r.get("tag") == Some(&Value::String(Cow::Owned("a".into()))))
            .count();
        // With 90% weight over 1000 rows, "a" should appear at least 700 times
        assert!(
            count_a > 700,
            "Expected >700 'a' values with 0.9 weight, got {}",
            count_a
        );
    }

    #[test]
    fn test_value_list_single_value() {
        let plan = single_column_plan(
            "items",
            "status",
            GenerationStrategy::ValueList {
                values: vec!["active".into()],
                weights: Some(vec![1.0]),
            },
            10,
        );
        let schema = empty_schema();
        let data = execute_plan(&plan, &schema, None).unwrap();
        let rows = &data.tables["items"];

        for row in rows {
            assert_eq!(
                row.get("status"),
                Some(&Value::String(Cow::Owned("active".into())))
            );
        }
    }

    #[test]
    fn test_value_list_empty_produces_null() {
        let plan = single_column_plan(
            "items",
            "empty_col",
            GenerationStrategy::ValueList {
                values: Vec::new(),
                weights: None,
            },
            5,
        );
        let schema = empty_schema();
        let data = execute_plan(&plan, &schema, None).unwrap();
        let rows = &data.tables["items"];

        for row in rows {
            assert_eq!(row.get("empty_col"), Some(&Value::Null));
        }
    }

    #[test]
    fn test_value_list_deterministic_with_seed() {
        let strategy = GenerationStrategy::ValueList {
            values: vec!["x".into(), "y".into(), "z".into()],
            weights: Some(vec![0.33, 0.33, 0.34]),
        };
        let plan1 = single_column_plan("items", "val", strategy.clone(), 50);
        let plan2 = single_column_plan("items", "val", strategy, 50);

        let schema = empty_schema();
        let data1 = execute_plan(&plan1, &schema, None).unwrap();
        let data2 = execute_plan(&plan2, &schema, None).unwrap();

        // Same seed = same output
        let vals1: Vec<_> = data1.tables["items"]
            .iter()
            .map(|r| r.get("val").unwrap().clone())
            .collect();
        let vals2: Vec<_> = data2.tables["items"]
            .iter()
            .map(|r| r.get("val").unwrap().clone())
            .collect();
        assert_eq!(vals1, vals2, "Same seed should produce identical output");
    }

    #[test]
    fn test_weighted_pick_all_zeros_uniform_fallback() {
        let values = vec!["a".into(), "b".into(), "c".into()];
        let weights = cumulative([0.0, 0.0, 0.0].into_iter());
        let mut rng = StdRng::seed_from_u64(42);

        // Should not panic — falls back to uniform
        let mut results = std::collections::HashSet::new();
        for _ in 0..100 {
            if let Value::String(s) = pick_literal(&values, &weights, &mut rng) {
                results.insert(s.to_string());
            }
        }
        // All values should appear in uniform distribution over 100 picks
        assert!(results.len() > 1, "Uniform fallback should produce variety");
    }

    #[test]
    fn test_weighted_pick_negative_weights_clamped() {
        let values = vec!["a".into(), "b".into()];
        let weights = cumulative([-1.0, 1.0].into_iter());
        let mut rng = StdRng::seed_from_u64(42);

        // Negative weight clamped to 0, so only "b" should ever appear
        for _ in 0..50 {
            if let Value::String(s) = pick_literal(&values, &weights, &mut rng) {
                assert_eq!(s.as_ref(), "b", "Negative weight should be clamped to 0");
            }
        }
    }

    // --- Distribution strategy tests ---

    #[test]
    fn test_distribution_strategy_categorical() {
        let plan = single_column_plan(
            "items",
            "status",
            GenerationStrategy::Distribution {
                distribution: ColumnDistribution::Categorical {
                    values: vec![
                        ("active".to_string(), 0.8),
                        ("inactive".to_string(), 0.15),
                        ("suspended".to_string(), 0.05),
                    ],
                },
            },
            500,
        );
        let schema = empty_schema();
        let data = execute_plan(&plan, &schema, None).unwrap();
        let rows = &data.tables["items"];
        assert_eq!(rows.len(), 500);

        // All values should be from the distribution
        for row in rows {
            match row.get("status").unwrap() {
                Value::String(s) => {
                    assert!(
                        s == "active" || s == "inactive" || s == "suspended",
                        "Unexpected value: {}",
                        s
                    );
                }
                other => panic!("Expected String, got {:?}", other),
            }
        }

        // "active" should dominate with 0.8 weight
        let count_active = rows
            .iter()
            .filter(|r| r.get("status") == Some(&Value::String(Cow::Owned("active".into()))))
            .count();
        assert!(
            count_active > 300,
            "Expected >300 'active' with 0.8 weight, got {}",
            count_active
        );
    }

    #[test]
    fn test_distribution_strategy_numeric_clamped() {
        let plan = single_column_plan(
            "items",
            "price",
            GenerationStrategy::Distribution {
                distribution: ColumnDistribution::Numeric {
                    min: 0.0,
                    max: 100.0,
                    mean: 50.0,
                    stddev: 15.0,
                },
            },
            1000,
        );
        let schema = empty_schema();
        let data = execute_plan(&plan, &schema, None).unwrap();
        let rows = &data.tables["items"];

        let mut values: Vec<f64> = Vec::new();
        for row in rows {
            match row.get("price").unwrap() {
                Value::Float(f) => {
                    assert!(*f >= 0.0, "Value should be >= min (0.0): {}", f);
                    assert!(*f <= 100.0, "Value should be <= max (100.0): {}", f);
                    values.push(*f);
                }
                other => panic!("Expected Float, got {:?}", other),
            }
        }

        // Mean should be roughly 50.0
        let actual_mean: f64 = values.iter().sum::<f64>() / values.len() as f64;
        assert!(
            (actual_mean - 50.0).abs() < 10.0,
            "Mean should be roughly 50.0, got {}",
            actual_mean
        );
    }

    #[test]
    fn test_normal_distribution_within_bounds() {
        let mut rng = StdRng::seed_from_u64(42);
        // Generate 1000 samples and verify all are within bounds
        for _ in 0..1000 {
            let val = generate_from_distribution(
                &ColumnDistribution::Numeric {
                    min: 10.0,
                    max: 20.0,
                    mean: 15.0,
                    stddev: 3.0,
                },
                &mut rng,
            );
            if let Value::Float(f) = val {
                assert!((10.0..=20.0).contains(&f), "Out of bounds: {}", f);
            } else {
                panic!("Expected Float, got {:?}", val);
            }
        }
    }

    #[test]
    fn test_distribution_zero_stddev_returns_mean() {
        let mut rng = StdRng::seed_from_u64(42);
        let val = generate_from_distribution(
            &ColumnDistribution::Numeric {
                min: 0.0,
                max: 100.0,
                mean: 42.5,
                stddev: 0.0,
            },
            &mut rng,
        );
        assert_eq!(val, Value::Float(42.5));
    }

    #[test]
    fn test_distribution_empty_categorical_produces_null() {
        let mut rng = StdRng::seed_from_u64(42);
        let val = generate_from_distribution(
            &ColumnDistribution::Categorical { values: vec![] },
            &mut rng,
        );
        assert_eq!(val, Value::Null);
    }

    #[test]
    fn test_distribution_ratio_produces_null() {
        // Ratio distributions affect row counts, not values
        let mut rng = StdRng::seed_from_u64(42);
        let val = generate_from_distribution(
            &ColumnDistribution::Ratio {
                related_table: "users".to_string(),
                ratio: 3.2,
            },
            &mut rng,
        );
        assert_eq!(val, Value::Null);
    }
}
