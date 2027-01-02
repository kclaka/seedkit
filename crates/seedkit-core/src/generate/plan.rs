use std::collections::{BTreeMap, HashMap, HashSet};

use crate::classify::correlations::group_columns;
use crate::classify::rules::classification_changed;
use crate::classify::semantic::{CorrelationGroup, SemanticType};
use crate::config::ColumnConfig;
use crate::generate::numeric::{NumericFallback, Ticks};
use crate::generate::providers::{ORDER_STATUSES, PAYMENT_STATUSES, TASK_STATUSES};
use crate::generate::random::{GeneratorVersion, RandomStreams};
use crate::generate::value::Value;
use crate::graph::topo::DeferredEdge;
use crate::sample::stats::{ColumnDistribution, DistributionProfile};
use crate::schema::types::{Column, DataType, DatabaseSchema, DatabaseType, ParsedCheck, Table};

/// Schema, settings and optional replay inputs for a generation run.
pub struct PlanInputs<'a> {
    pub schema: &'a DatabaseSchema,
    pub classifications: &'a BTreeMap<(String, String), SemanticType>,
    pub insertion_order: &'a [String],
    pub deferred_edges: Vec<DeferredEdge>,
    pub default_row_count: usize,
    pub table_row_overrides: &'a BTreeMap<String, usize>,
    pub seed: u64,
    pub base_time: Option<chrono::NaiveDateTime>,
    pub column_overrides: &'a BTreeMap<String, ColumnConfig>,
    pub distribution_profiles: Option<&'a [DistributionProfile]>,
    pub locked_version: Option<GeneratorVersion>,
}

/// The complete generation plan for all tables.
#[derive(Debug, Clone)]
pub struct GenerationPlan {
    /// Compiled scenario relationships keyed by child table.
    pub scenario: BTreeMap<String, super::scenario::TableRules>,
    /// Tables in insertion order (respects FK dependencies).
    pub table_plans: Vec<TableGenerationPlan>,
    /// Deferred FK edges to resolve after all inserts.
    pub deferred_edges: Vec<DeferredEdge>,
    /// Global seed for deterministic generation.
    pub seed: u64,
    pub generator_version: GeneratorVersion,
    /// Default row count per table (can be overridden per-table).
    pub default_row_count: usize,
    /// Pinned base timestamp for deterministic temporal generation.
    /// Captured once at plan creation time (or read from lockfile),
    /// so regeneration from a lockfile produces identical timestamps
    /// regardless of when it runs.
    pub base_time: chrono::NaiveDateTime,
    /// Offset added to synthesized auto-increment IDs.
    ///
    /// When seeding into an empty database with reset sequences, this is 0
    /// (the default). When seeding into a database where sequences already
    /// have a known starting value, set this to that value so FK references
    /// match the real database-assigned IDs.
    ///
    /// Pass a nonzero offset to `insert_direct_with_offset` when inserting directly.
    pub sequence_offset: u64,
    /// Locale for names, places, companies, and phone numbers.
    pub locale: crate::generate::locale::Locale,
}

/// Generation plan for a single table.
#[derive(Debug, Clone)]
pub struct TableGenerationPlan {
    /// Field overrides for the first scenario rows, in declaration order.
    pub records: Vec<BTreeMap<String, crate::generate::value::Value>>,
    pub table_name: String,
    pub row_count: usize,
    /// Retained so a scenario can resize the parent before the child is finalized.
    pub sampled_ratio: Option<SampledRatio>,
    pub column_plans: Vec<ColumnGenerationPlan>,
    pub correlation_groups: Vec<CorrelationGroupPlan>,
}

#[derive(Debug, Clone)]
pub struct SampledRatio {
    pub parent: String,
    pub ratio: f64,
}

impl SampledRatio {
    pub(super) fn scale(&self, count: usize) -> usize {
        (count as f64 * self.ratio).round() as usize
    }
}

impl TableGenerationPlan {
    /// Preview can show the full estimate without allocating it. Writes
    /// require an explicit count above the limit.
    pub fn sampled_count_warning(&self) -> Option<String> {
        const MAX_SAMPLED_ROWS: usize = 1_000_000;
        self.sampled_ratio.as_ref()?;
        (self.row_count > MAX_SAMPLED_ROWS).then(|| {
            format!(
                "Sampled ratios would generate {} rows for {}, above the limit of {MAX_SAMPLED_ROWS}. Reduce the parent count or set --table-rows {}=COUNT explicitly.",
                self.row_count, self.table_name, self.table_name
            )
        })
    }

    /// Whether generation keeps to a parsed check rather than leaving it to
    /// the database. Row checks compare two columns' generated values, which
    /// works only for values of the same orderable kind.
    pub fn honors(&self, table: &Table, check: &ParsedCheck, version: GeneratorVersion) -> bool {
        if !version.enforces(check) {
            return false;
        }
        let ParsedCheck::ColumnLessThan {
            left,
            right,
            reordering_cast,
            ..
        } = check
        else {
            return true;
        };
        // Released locks compare the stored values instead, which is not
        // the order the database checks.
        if *reordering_cast {
            return false;
        }
        let kind = |name: &String| {
            let column = table.columns.get(name)?;
            self.column_plans
                .iter()
                .find(|c| c.column_name == *name)?
                .order_kind(column)
        };
        version.uses_constraints() && kind(left).is_some_and(|k| kind(right) == Some(k))
    }
}

/// The kinds of value whose order the engine checks within a row.
#[derive(Clone, Copy, PartialEq, Eq)]
enum OrderKind {
    Number,
    Date,
    Timestamp,
    Time,
}

fn order_kind(data_type: &DataType) -> Option<OrderKind> {
    match data_type {
        t if t.is_numeric() => Some(OrderKind::Number),
        DataType::Date => Some(OrderKind::Date),
        DataType::Timestamp | DataType::TimestampTz => Some(OrderKind::Timestamp),
        DataType::Time => Some(OrderKind::Time),
        _ => None,
    }
}

/// Both columns store values the engine can order against each other.
/// The semantic type of each column SeedKit writes.
fn semantic_fields<'a>(
    table: &'a Table,
    semantic_of: &impl Fn(&String, &String) -> Option<SemanticType>,
) -> Vec<(&'a String, SemanticType)> {
    table
        .columns
        .iter()
        .filter(|(_, column)| !column.is_generated)
        .filter_map(|(name, _)| semantic_of(&table.name, name).map(|st| (name, st)))
        .collect()
}

/// City columns that no correlation group covers, such as `customers.city`
/// in a table without a state or postal code. names-v8 draws them from the
/// address data. A key, a reference or a configured column keeps its own
/// generator.
fn lone_cities<'a>(
    table: &'a Table,
    fields: &[(&'a String, SemanticType)],
    column_overrides: &BTreeMap<String, ColumnConfig>,
) -> Vec<&'a String> {
    if !fields.iter().any(|(_, st)| *st == SemanticType::City) {
        return Vec::new();
    }
    let grouped: Vec<String> = group_columns(fields.iter().copied(), true)
        .into_values()
        .flatten()
        .map(|(name, _)| name)
        .collect();
    fields
        .iter()
        .filter(|(name, st)| {
            let column = &table.columns[*name];
            *st == SemanticType::City
                && !grouped.contains(name)
                && !column.is_auto_increment
                && !single_key(table, column)
                && !table
                    .local_foreign_keys()
                    .any(|fk| fk.source_columns.contains(name))
                && !column_overrides.contains_key(&format!("{}.{name}", table.name))
        })
        .map(|(name, _)| *name)
        .collect()
}

/// Whether the table needs a rule only checks-v7 applies: an extended
/// reading of a check that the engine can compare, or a column type that
/// generator fills in its own syntax. Other plans keep a generator that
/// earlier releases can replay.
fn needs_checks_v7(table: &Table, database: DatabaseType) -> bool {
    table
        .check_constraints
        .iter()
        .any(|check| match &check.extended {
            Some(ParsedCheck::ColumnLessThan { left, right, .. }) => orderable(table, left, right),
            Some(_) => true,
            None => false,
        })
        || table.columns.values().any(|column| {
            !column.is_generated
                && !column.is_auto_increment
                && crate::generate::typed::TypedFallback::since_checks_v7(column, database)
                    .is_some()
        })
}

fn orderable(table: &Table, left: &str, right: &str) -> bool {
    let kind = |name| {
        table
            .columns
            .get(name)
            .and_then(|c| order_kind(&c.data_type))
    };
    kind(left).is_some_and(|k| kind(right) == Some(k))
}

/// Generation plan for a single column.
#[derive(Debug, Clone)]
pub struct ColumnGenerationPlan {
    pub column_name: String,
    pub semantic_type: SemanticType,
    pub strategy: GenerationStrategy,
    pub nullable: bool,
    /// Probability of generating NULL (0.0 to 1.0), only if nullable.
    pub null_probability: f64,
    /// Intersection of literal IN constraints, converted to the column type.
    pub allowed_values: Option<Vec<Value>>,
    /// Check constraints that apply to this column.
    pub check_constraints: Vec<ParsedCheck>,
}

/// How a column's value should be generated.
#[derive(Debug, Clone)]
pub enum GenerationStrategy {
    /// Auto-incrementing (serial/bigserial) — skip, let DB handle it.
    AutoIncrement,
    /// Off-schema parent without an explicitly configured key pool.
    ExternalReference { target: String },
    /// Reference a value from a parent table's column.
    ForeignKeyReference {
        referenced_table: String,
        referenced_column: String,
    },
    /// This column is assigned together with the other columns of its foreign key.
    CompositeReference,
    /// Pair a unique foreign key with parent keys in insertion order.
    SharedPrimaryKey {
        referenced_table: String,
        referenced_column: String,
    },
    /// Use the semantic type's provider to generate a value.
    SemanticProvider,
    /// Adult birthdays that fit the signed Unix timestamp range.
    MySqlBirthDate,
    /// A client-generated key with a format specified by the input schema.
    ClientId(crate::schema::types::ClientId),
    /// A compact row key for otherwise unclassified unique text.
    UniqueText {
        offset: u64,
        min_length: usize,
        max_length: Option<u32>,
    },
    /// Generate an unclassified numeric column within its storage type.
    NumericFallback(NumericFallback),
    /// Walk the full legal integer interval once, starting at a seeded offset.
    UniqueInteger { domain: Option<Ticks>, offset: u64 },
    /// Build a value in the syntax of an array, interval, XML, range, or point column.
    Typed(crate::generate::typed::TypedFallback),
    /// Pick from a fixed list of enum values.
    EnumValue { values: Vec<String> },
    /// Generate as part of a correlation group — handled by the group.
    Correlated { group_index: usize },
    /// Deferred — insert NULL now, UPDATE later (for cycle-breaking).
    Deferred,
    /// Skip entirely (e.g., generated columns, columns with server defaults).
    Skip,
    /// The column's type has no generator. A nullable column gets NULL and a
    /// required one stops generation.
    Unsupported { type_name: String },
    /// Text from a configured `pattern`.
    Pattern(crate::generate::pattern::Pattern),
    /// A number in a configured `range`; whole numbers when `decimals` is `None`.
    Range {
        min: f64,
        max: f64,
        decimals: Option<u32>,
    },
    /// Pick from a user-configured value list (from seedkit.toml).
    /// Distinct from EnumValue which comes from database schema enum types.
    ValueList {
        values: Vec<crate::config::FixtureValue>,
        weights: Option<Vec<f64>>,
    },
    /// Keys bound by a scenario or existing-parent pool, in child row order.
    /// Reusable pools cycle, and components of a tuple share their row index.
    ReferenceKeys(Vec<crate::generate::value::Value>),
    /// Generate from a sampled production distribution profile.
    Distribution { distribution: ColumnDistribution },
}

/// Plan for generating correlated column values.
#[derive(Debug, Clone)]
pub struct CorrelationGroupPlan {
    pub group: CorrelationGroup,
    /// Named once per plan. An unprefixed group retains its historical stream.
    pub stream_name: String,
    pub columns: Vec<(String, SemanticType)>,
}

/// Both live MySQL types and DDL map TIMESTAMP and DATETIME to Timestamp.
/// Only the former stores seconds in the signed Unix timestamp range.
fn mysql_timestamp(db: DatabaseType, col: &Column) -> bool {
    db == DatabaseType::MySQL && col.raw_type.eq_ignore_ascii_case("timestamp")
}

pub fn time_range_error(
    db: DatabaseType,
    col: &Column,
    time: chrono::NaiveDateTime,
) -> Option<&'static str> {
    use chrono::Datelike;
    if mysql_timestamp(db, col) {
        return (!(1..=i64::from(i32::MAX)).contains(&time.and_utc().timestamp())).then_some(
            "MySQL TIMESTAMP requires 1970-01-01T00:00:01Z through 2038-01-19T03:14:07Z",
        );
    }
    if matches!(
        col.data_type,
        DataType::Timestamp | DataType::TimestampTz | DataType::Date
    ) {
        if db == DatabaseType::MySQL && !(1000..=9999).contains(&time.year()) {
            return Some("MySQL DATE and DATETIME require years 1000–9999");
        }
        if !(1..=9999).contains(&time.year()) {
            return Some("generated dates require years 0001–9999");
        }
    }
    None
}

pub(super) fn integer_bounds(min: f64, max: f64) -> (i64, i64) {
    (min.ceil() as i64, max.floor() as i64)
}

impl ColumnGenerationPlan {
    /// The kind of value this plan writes, if the engine can order it.
    /// Literal lists and labels stay text, and omitted columns belong to the
    /// database.
    fn order_kind(&self, column: &Column) -> Option<OrderKind> {
        use crate::config::FixtureValue;
        let kind = order_kind(&column.data_type)?;
        let numbers = |all: bool| (kind == OrderKind::Number && all).then_some(kind);
        if let Some(allowed) = &self.allowed_values {
            return numbers(
                allowed
                    .iter()
                    .all(|v| matches!(v, Value::Int(_) | Value::Float(_))),
            );
        }
        match &self.strategy {
            GenerationStrategy::ValueList { values, .. } => numbers(
                values
                    .iter()
                    .all(|v| matches!(v, FixtureValue::Integer(_) | FixtureValue::Float(_))),
            ),
            GenerationStrategy::Distribution {
                distribution: ColumnDistribution::Categorical { .. },
            }
            | GenerationStrategy::AutoIncrement
            | GenerationStrategy::Skip
            | GenerationStrategy::Unsupported { .. }
            | GenerationStrategy::ExternalReference { .. }
            | GenerationStrategy::ReferenceKeys(_)
            | GenerationStrategy::Pattern(_)
            | GenerationStrategy::EnumValue { .. }
            | GenerationStrategy::UniqueText { .. }
            | GenerationStrategy::ClientId(_)
            | GenerationStrategy::Typed(_) => None,
            _ => Some(kind),
        }
    }

    /// Upper bounds for providers with a finite domain. Integer ranges use the
    /// same inclusive endpoints as the sampler, even at the limits of i64.
    pub fn distinct_capacity(&self) -> Option<usize> {
        match &self.strategy {
            GenerationStrategy::ValueList { values, weights } => {
                // An all-zero weight list falls back to uniform selection.
                let weights = weights.as_ref().filter(|w| w.iter().any(|&v| v > 0.0));
                Some(
                    values
                        .iter()
                        .enumerate()
                        .filter(|(i, _)| {
                            weights.is_none_or(|w| w.get(*i).is_some_and(|&v| v > 0.0))
                        })
                        .map(|(_, v)| v.to_value().to_unique_key())
                        .collect::<HashSet<_>>()
                        .len(),
                )
            }
            GenerationStrategy::UniqueText {
                min_length,
                max_length: Some(width),
                ..
            } => {
                if *min_length > *width as usize {
                    Some(0)
                } else {
                    36usize.checked_pow(*width)
                }
            }
            GenerationStrategy::UniqueInteger { domain, .. } => {
                domain.map_or(Some(0), |d| usize::try_from(d.count()).ok())
            }
            GenerationStrategy::EnumValue { values } => Some(values.len()),
            _ if self.allowed_values.is_some() => self.allowed_values.as_ref().map(Vec::len),
            GenerationStrategy::Range {
                min,
                max,
                decimals: None,
            } => {
                let (lo, hi) = integer_bounds(*min, *max);
                usize::try_from((hi as i128 - lo as i128 + 1).max(0)).ok()
            }
            GenerationStrategy::SemanticProvider => match self.semantic_type {
                SemanticType::BooleanFlag => Some(2),
                SemanticType::OrderStatus => Some(ORDER_STATUSES.len()),
                SemanticType::PaymentStatus => Some(PAYMENT_STATUSES.len()),
                SemanticType::TaskStatus => Some(TASK_STATUSES.len()),
                _ => None,
            },
            _ => None,
        }
    }

    pub fn range_ticks(&self, column: &Column) -> Option<Ticks> {
        let GenerationStrategy::Range { min, max, decimals } = self.strategy else {
            return None;
        };
        Ticks::for_range(column, &self.check_constraints, Some((min, max)), decimals)
    }

    pub(super) fn draw_null(&self, rng: &mut impl rand::Rng, version: GeneratorVersion) -> bool {
        self.nullable
            && self.null_probability > 0.0
            && (!version.uses_constraints()
                || !matches!(self.strategy, GenerationStrategy::Deferred))
            && rng.random::<f64>() < self.null_probability
    }
}

impl GenerationPlan {
    /// Estimate how many non-NULL values the generator needs, excluding fixed records.
    /// For positional foreign keys only the rows past the parent pool matter.
    pub fn non_null_demand(
        &self,
        table: &TableGenerationPlan,
        column: &ColumnGenerationPlan,
        start: usize,
    ) -> usize {
        let fixed = |i: usize| {
            table
                .records
                .get(i)
                .is_some_and(|r| r.contains_key(&column.column_name))
        };
        let rows = table.row_count.saturating_sub(start);
        let rate = column.null_probability;
        if rate == 1.0 || rows == 0 {
            return 0;
        }
        // Independent field streams let us replay the first NULL draw cheaply.
        // Bound the work even on billion-row plans. V1 shares one stream across
        // every field, so predicting its draws would require full generation.
        if rate == 0.0 || rows > 4096 || self.generator_version == GeneratorVersion::SequentialV1 {
            let pinned = (start..table.records.len().min(table.row_count))
                .filter(|&i| fixed(i))
                .count();
            let free = rows - pinned;
            return free.saturating_sub((free as f64 * rate).round() as usize);
        }
        let mut streams = RandomStreams::new(self.seed, self.generator_version);
        (start..table.row_count)
            .filter(|&i| {
                !fixed(i)
                    && !column.draw_null(
                        streams.stream(&table.table_name, i, 0, "column", &column.column_name),
                        self.generator_version,
                    )
            })
            .count()
    }

    /// Progress reporting must not wrap on very large plans.
    pub fn total_rows(&self) -> usize {
        self.table_plans
            .iter()
            .fold(0, |total, t| total.saturating_add(t.row_count))
    }

    /// Build a generation plan from a schema and classification results.
    ///
    /// `base_time` is pinned at plan creation so temporal values are deterministic.
    /// When restoring from a lockfile, pass the lockfile's stored `base_time`.
    /// When creating fresh, pass `None` to capture the current wall-clock time.
    #[allow(clippy::too_many_arguments)]
    pub fn build(
        schema: &DatabaseSchema,
        classifications: &BTreeMap<(String, String), SemanticType>,
        insertion_order: &[String],
        deferred_edges: Vec<DeferredEdge>,
        default_row_count: usize,
        table_row_overrides: &BTreeMap<String, usize>,
        seed: u64,
        base_time: Option<chrono::NaiveDateTime>,
        column_overrides: &BTreeMap<String, ColumnConfig>,
        distribution_profiles: Option<&[DistributionProfile]>,
    ) -> Self {
        Self::build_with_version(
            schema,
            classifications,
            insertion_order,
            deferred_edges,
            default_row_count,
            table_row_overrides,
            seed,
            base_time,
            column_overrides,
            distribution_profiles,
            None,
        )
    }

    /// Select the lock's generator before calculating counts or choosing column strategies.
    #[allow(clippy::too_many_arguments)]
    pub fn build_with_version(
        schema: &DatabaseSchema,
        classifications: &BTreeMap<(String, String), SemanticType>,
        insertion_order: &[String],
        deferred_edges: Vec<DeferredEdge>,
        default_row_count: usize,
        table_row_overrides: &BTreeMap<String, usize>,
        seed: u64,
        base_time: Option<chrono::NaiveDateTime>,
        column_overrides: &BTreeMap<String, ColumnConfig>,
        distribution_profiles: Option<&[DistributionProfile]>,
        locked_version: Option<GeneratorVersion>,
    ) -> Self {
        Self::compile(PlanInputs {
            schema,
            classifications,
            insertion_order,
            deferred_edges,
            default_row_count,
            table_row_overrides,
            seed,
            base_time,
            column_overrides,
            distribution_profiles,
            locked_version,
        })
    }

    /// Build a plan from named inputs. Existing positional constructors are
    /// retained for consumers of the library.
    pub fn compile(inputs: PlanInputs<'_>) -> Self {
        let PlanInputs {
            schema,
            classifications,
            insertion_order,
            deferred_edges,
            default_row_count,
            table_row_overrides,
            seed,
            base_time,
            column_overrides,
            distribution_profiles,
            locked_version,
        } = inputs;
        let deferred_columns: HashMap<(&str, &str), bool> = deferred_edges
            .iter()
            .flat_map(|e| {
                e.source_columns
                    .iter()
                    .map(move |col| (e.source_table.as_str(), col.as_str()))
            })
            .map(|k| (k, true))
            .collect();

        // Build a distribution lookup: (table, column) -> ColumnDistribution
        let dist_lookup: HashMap<(&str, &str), &ColumnDistribution> = distribution_profiles
            .unwrap_or(&[])
            .iter()
            .flat_map(|p| {
                p.column_distributions
                    .iter()
                    .filter(|(_, d)| !matches!(d, ColumnDistribution::Ratio { .. }))
                    .map(move |(col, dist)| ((p.table_name.as_str(), col.as_str()), dist))
            })
            .collect();

        // Build ratio lookup for adjusting row counts
        let ratio_lookup: HashMap<(&str, &str), f64> = distribution_profiles
            .unwrap_or(&[])
            .iter()
            .flat_map(|p| {
                p.column_distributions.values().filter_map(move |dist| {
                    if let ColumnDistribution::Ratio {
                        related_table,
                        ratio,
                    } = dist
                    {
                        Some(((p.table_name.as_str(), related_table.as_str()), *ratio))
                    } else {
                        None
                    }
                })
            })
            .collect();

        // Resolve configured providers consistently for version selection,
        // correlation grouping and the actual column strategy.
        let semantic_of = |table: &String, column: &String| {
            column_overrides
                .get(&format!("{table}.{column}"))
                .and_then(|cfg| cfg.semantic)
                .or_else(|| {
                    classifications
                        .get(&(table.clone(), column.clone()))
                        .copied()
                })
        };
        let generator_version = locked_version.unwrap_or_else(|| {
            if insertion_order
                .iter()
                .filter_map(|name| schema.tables.get(name))
                .any(|t| {
                    semantic_fields(t, &semantic_of).iter().any(|(name, st)| {
                        matches!(
                            st,
                            SemanticType::Gender
                                | SemanticType::Ssn
                                | SemanticType::Iban
                                | SemanticType::CreditCardNumber
                        ) || crate::classify::rules::named_range_changed(t, &t.columns[*name])
                            == Some(*st)
                            || role_exceeds_column(*st, &t.columns[*name])
                    })
                })
            {
                return GeneratorVersion::IdentifiersV9;
            }
            if insertion_order
                .iter()
                .filter_map(|name| schema.tables.get(name))
                .any(|t| {
                    let fields = semantic_fields(t, &semantic_of);
                    fields
                        .iter()
                        .any(|(_, st)| *st == SemanticType::ProductName)
                        || !lone_cities(t, &fields, column_overrides).is_empty()
                        || t.columns.values().any(|column| {
                            use crate::generate::typed::{unsupported_type, TypedFallback};
                            let database = schema.database_type;
                            !column.is_generated
                                && !column.is_auto_increment
                                && (TypedFallback::since_names_v8(column, database).is_some()
                                    || (unsupported_type(column, database, &schema.enums)
                                        .is_some()
                                        && !column_overrides
                                            .contains_key(&format!("{}.{}", t.name, column.name))))
                        })
                })
            {
                return GeneratorVersion::NamesV8;
            }
            if insertion_order
                .iter()
                .filter_map(|name| schema.tables.get(name))
                .any(|t| needs_checks_v7(t, schema.database_type))
            {
                return GeneratorVersion::ChecksV7;
            }
            if insertion_order
                .iter()
                .filter_map(|name| schema.tables.get(name))
                .any(|t| {
                    // A guarded order the engine can compare, which released
                    // generators left to the database, an order through a
                    // reordering cast, which they compared incorrectly, or a
                    // check they read with another column's name.
                    t.check_constraints.iter().any(|check| {
                        check.released.is_some()
                            || matches!(&check.parsed, Some(ParsedCheck::ColumnLessThan {
                            left,
                            right,
                            null_guard: true,
                            ..
                        }) if orderable(t, left, right))
                            || matches!(
                                check.parsed,
                                Some(ParsedCheck::ColumnLessThan {
                                    reordering_cast: true,
                                    ..
                                })
                            )
                    }) || t.columns.values().any(|c| {
                        if c.is_auto_increment
                            || c.is_generated
                            || t.local_foreign_keys()
                                .any(|fk| fk.source_columns.contains(&c.name))
                        {
                            return false;
                        }
                        let key = format!("{}.{}", t.name, c.name);
                        let configured = column_overrides.get(&key);
                        configured.is_some_and(|c| c.range.is_some())
                            || (c.data_type.is_numeric()
                                && t.check_constraints.iter().any(|check| {
                                    check.parsed.as_ref().is_some_and(|p| {
                                        check_applies_to_column(p, &c.name, schema.database_type)
                                            && super::numeric::check_bounds(std::slice::from_ref(p))
                                                .is_some()
                                    })
                                }))
                            || (single_key(t, c)
                                && (c.data_type.is_numeric()
                                    || c.enum_values.is_some()
                                    || dist_lookup
                                        .contains_key(&(t.name.as_str(), c.name.as_str()))))
                    })
                })
            {
                return GeneratorVersion::DomainsV6;
            }
            fresh_version(
                schema,
                semantic_of,
                insertion_order,
                &deferred_edges,
                !ratio_lookup.is_empty(),
            )
        });
        let mut table_plans = Vec::new();
        // Parents earlier in the insertion order may themselves have been
        // scaled by a sampled ratio. Keep those resolved counts for children.
        let mut resolved_counts = HashMap::new();

        for table_name in insertion_order {
            let table = match schema.tables.get(table_name) {
                Some(t) => t,
                None => continue,
            };

            let (row_count, sampled_ratio) = if let Some(&explicit) =
                table_row_overrides.get(table_name)
            {
                (explicit, None)
            } else {
                table
                    .local_foreign_keys()
                    .find_map(|fk| {
                        let parent = &fk.referenced_table;
                        let &ratio = ratio_lookup.get(&(table_name.as_str(), parent.as_str()))?;
                        let sampled = SampledRatio {
                            parent: parent.clone(),
                            ratio,
                        };
                        match generator_version {
                            GeneratorVersion::SequentialV1 | GeneratorVersion::FieldsV2 => {
                                // Older locks used the first matching FK and the parent's
                                // configured count, even for self or deferred references.
                                let count = table_row_overrides
                                    .get(parent)
                                    .copied()
                                    .unwrap_or(default_row_count);
                                Some((sampled.scale(count), None))
                            }
                            GeneratorVersion::RatiosV3
                            | GeneratorVersion::ConstraintsV4
                            | GeneratorVersion::SemanticsV5
                            | GeneratorVersion::DomainsV6
                            | GeneratorVersion::ChecksV7
                            | GeneratorVersion::NamesV8
                            | GeneratorVersion::IdentifiersV9 => {
                                // Self, excluded and not-yet-planned parents have no entry.
                                let &count = resolved_counts.get(parent.as_str())?;
                                Some((sampled.scale(count), Some(sampled)))
                            }
                        }
                    })
                    .unwrap_or((default_row_count, None))
            };

            resolved_counts.insert(table_name.as_str(), row_count);

            // Detect correlation groups for this table
            let mut correlation_groups = Vec::new();
            let mut correlated_columns: HashMap<String, usize> = HashMap::new();

            let writable_columns = || table.columns.iter().filter(|(_, c)| !c.is_generated);
            let fields = writable_columns()
                .filter_map(|(name, _)| semantic_of(table_name, name).map(|st| (name, st)));
            for ((group, scope), columns) in
                group_columns(fields, generator_version.uses_semantics_v5())
            {
                let group_index = correlation_groups.len();
                for (col_name, _) in &columns {
                    correlated_columns.insert(col_name.clone(), group_index);
                }
                let stream_name = match scope {
                    Some(prefix) => format!("{group}:{prefix}"),
                    None => group.to_string(),
                };
                correlation_groups.push(CorrelationGroupPlan {
                    group,
                    stream_name,
                    columns,
                });
            }
            if generator_version.uses_names_v8() {
                // A city on its own joins no group above. Give it one, so it
                // is drawn from the same address data as a city with a state.
                let fields = semantic_fields(table, &semantic_of);
                for city in lone_cities(table, &fields, column_overrides) {
                    correlated_columns.insert(city.clone(), correlation_groups.len());
                    correlation_groups.push(CorrelationGroupPlan {
                        group: CorrelationGroup::Address,
                        stream_name: format!("{}:{city}", CorrelationGroup::Address),
                        columns: vec![(city.clone(), SemanticType::City)],
                    });
                }
            }

            // Build column plans
            let mut column_plans = Vec::new();
            let pk_columns: Vec<&str> = table
                .primary_key
                .as_ref()
                .map(|pk| pk.columns.iter().map(|s| s.as_str()).collect())
                .unwrap_or_default();

            for (col_name, column) in writable_columns() {
                let semantic_type =
                    semantic_of(table_name, col_name).unwrap_or(SemanticType::Unknown);

                // Check for user-configured column overrides (seedkit.toml)
                let col_key = format!("{}.{}", table_name, col_name);
                let column_config = column_overrides.get(&col_key);
                let config_strategy = column_config.and_then(|cfg| {
                    if let Some(values) = &cfg.values {
                        return Some(GenerationStrategy::ValueList {
                            values: values.clone(),
                            weights: cfg.weights.clone(),
                        });
                    }
                    if let Some(pattern) = &cfg.pattern {
                        // Validated with the config; an invalid pattern is ignored here.
                        return crate::generate::pattern::Pattern::parse(pattern)
                            .ok()
                            .map(GenerationStrategy::Pattern);
                    }
                    cfg.range.map(|[min, max]| GenerationStrategy::Range {
                        min,
                        max,
                        decimals: (!column.data_type.is_integer())
                            .then(|| column.numeric_scale.unwrap_or(2).min(6)),
                    })
                });

                let explicit_ids =
                    matches!(config_strategy, Some(GenerationStrategy::ValueList { .. }));
                let external_key = table.foreign_keys.iter().find(|fk| {
                    fk.source_columns.contains(col_name)
                        && (fk.referenced_schema.is_some()
                            || (generator_version.uses_constraints()
                                && !explicit_ids
                                && !insertion_order.contains(&fk.referenced_table)))
                });
                let foreign_key = table.local_foreign_keys().find(|fk| {
                    fk.source_columns.len() == 1
                        && fk.referenced_columns.len() == 1
                        && fk.source_columns[0] == *col_name
                });
                // Pair even partial keys in order. The engine permits reuse after
                // the pool runs out only for predicates it can evaluate.
                let shared_key = foreign_key.filter(|fk| {
                    (pk_columns.as_slice() == [col_name.as_str()]
                        || table
                            .unique_constraints
                            .iter()
                            .any(|u| u.columns.as_slice() == [col_name.as_str()]))
                        && fk.referenced_table != *table_name
                        && insertion_order.contains(&fk.referenced_table)
                });
                // Determine generation strategy — config overrides take priority
                let strategy = if let Some(fk) = external_key {
                    GenerationStrategy::ExternalReference {
                        target: fk.target_name(),
                    }
                } else if let Some(s) = config_strategy {
                    s
                } else if deferred_columns.contains_key(&(table_name.as_str(), col_name.as_str())) {
                    GenerationStrategy::Deferred
                } else if table.local_foreign_keys().any(|fk| {
                    fk.source_columns.len() > 1
                        && fk.source_columns.contains(col_name)
                        && insertion_order.contains(&fk.referenced_table)
                }) {
                    GenerationStrategy::CompositeReference
                } else if let Some(fk) = shared_key {
                    GenerationStrategy::SharedPrimaryKey {
                        referenced_table: fk.referenced_table.clone(),
                        referenced_column: fk.referenced_columns[0].clone(),
                    }
                } else if column.is_auto_increment || column.data_type.is_serial() {
                    // PostgreSQL can enforce GENERATED ALWAYS on non-key columns too.
                    if schema.database_type == DatabaseType::PostgreSQL
                        || pk_columns.contains(&col_name.as_str())
                    {
                        GenerationStrategy::AutoIncrement
                    } else {
                        GenerationStrategy::SemanticProvider
                    }
                } else if let Some(fk) = foreign_key {
                    if insertion_order.contains(&fk.referenced_table) {
                        GenerationStrategy::ForeignKeyReference {
                            referenced_table: fk.referenced_table.clone(),
                            referenced_column: fk.referenced_columns[0].clone(),
                        }
                    } else {
                        // Legacy locks generated an ordinary value for excluded parents.
                        GenerationStrategy::SemanticProvider
                    }
                } else if let Some(id) = column
                    .client_id
                    .filter(|_| column_config.is_none_or(|c| c.semantic.is_none()))
                {
                    GenerationStrategy::ClientId(id)
                } else if let Some(dist) =
                    dist_lookup.get(&(table_name.as_str(), col_name.as_str()))
                {
                    GenerationStrategy::Distribution {
                        distribution: (*dist).clone(),
                    }
                } else if let Some(ref values) = column.enum_values {
                    GenerationStrategy::EnumValue {
                        values: values.clone(),
                    }
                } else if let Some(&group_index) = correlated_columns.get(col_name) {
                    GenerationStrategy::Correlated { group_index }
                } else if generator_version.uses_semantics_v5()
                    && semantic_type == SemanticType::BirthDate
                    && mysql_timestamp(schema.database_type, column)
                {
                    GenerationStrategy::MySqlBirthDate
                } else {
                    GenerationStrategy::SemanticProvider
                };

                let unix_seconds = generator_version.uses_semantics_v5()
                    && sqlite_unix_time(schema, column, semantic_type);
                let use_numeric_fallback = if generator_version.uses_constraints() {
                    column.data_type.is_numeric()
                        && !unix_seconds
                        && !numeric_provider(semantic_type)
                        && matches!(
                            strategy,
                            GenerationStrategy::SemanticProvider
                                | GenerationStrategy::Correlated { .. }
                        )
                } else {
                    semantic_type == SemanticType::Unknown
                        && matches!(strategy, GenerationStrategy::SemanticProvider)
                };
                let strategy = if use_numeric_fallback {
                    NumericFallback::for_column(column)
                        .map(GenerationStrategy::NumericFallback)
                        .unwrap_or(strategy)
                } else {
                    strategy
                };

                // A type without a generator would get a word the database
                // rejects. Leave the column to its default, or to NULL.
                let strategy = match strategy {
                    generated @ (GenerationStrategy::SemanticProvider
                    | GenerationStrategy::Correlated { .. }
                    | GenerationStrategy::NumericFallback(_))
                        if generator_version.uses_names_v8() =>
                    {
                        match crate::generate::typed::unsupported_type(
                            column,
                            schema.database_type,
                            &schema.enums,
                        ) {
                            Some(_) if column.has_default => GenerationStrategy::Skip,
                            Some(type_name) => GenerationStrategy::Unsupported { type_name },
                            None => generated,
                        }
                    }
                    other => other,
                };

                // Structured types need values in their own syntax, whatever the
                // column name suggests. Arrays still use the semantic type for
                // their elements.
                let strategy = match strategy {
                    generated @ (GenerationStrategy::SemanticProvider
                    | GenerationStrategy::Correlated { .. }
                    | GenerationStrategy::NumericFallback(_)) => {
                        use crate::generate::typed::TypedFallback;
                        // A declared bit length comes first: without it an
                        // array of bit strings reads as an array of booleans.
                        generator_version
                            .uses_names_v8()
                            .then(|| TypedFallback::since_names_v8(column, schema.database_type))
                            .flatten()
                            .or_else(|| TypedFallback::for_column(column, &schema.enums))
                            .or_else(|| {
                                generator_version
                                    .uses_checks_v7()
                                    .then(|| {
                                        TypedFallback::since_checks_v7(column, schema.database_type)
                                    })
                                    .flatten()
                            })
                            .map_or(generated, GenerationStrategy::Typed)
                    }
                    other => other,
                };

                // Collect applicable check constraints
                let check_constraints: Vec<ParsedCheck> = table
                    .check_constraints
                    .iter()
                    .filter_map(|cc| {
                        generator_version.rule(cc).and_then(|p| {
                            if check_applies_to_column(p, col_name, schema.database_type) {
                                Some(p.clone())
                            } else {
                                None
                            }
                        })
                    })
                    .collect();

                let allowed_values = allowed_values(column, &check_constraints);
                let strategy = if allowed_values.is_some()
                    && matches!(
                        strategy,
                        GenerationStrategy::Correlated { .. }
                            | GenerationStrategy::EnumValue { .. }
                    ) {
                    GenerationStrategy::SemanticProvider
                } else {
                    strategy
                };

                let strategy = if generator_version.uses_semantics_v5()
                    && matches!(strategy, GenerationStrategy::SemanticProvider)
                    && allowed_values.is_none()
                    && unique_text(table, column, semantic_type)
                {
                    use rand::Rng;
                    // Rotate the key space once per column. Adjacent rows stay
                    // distinct even under a case-insensitive one-character index.
                    let offset = RandomStreams::new(seed, generator_version)
                        .stream(table_name, 0, 0, "unique-text", col_name)
                        .random_range(0..36u64.pow(8));
                    let min_length = check_constraints
                        .iter()
                        .filter_map(|check| match check {
                            ParsedCheck::MinLength { min, .. } => Some(min.saturating_add(1)),
                            _ => None,
                        })
                        .max()
                        .unwrap_or(1);
                    GenerationStrategy::UniqueText {
                        offset,
                        min_length,
                        max_length: column.max_length,
                    }
                } else {
                    strategy
                };

                let strategy = if generator_version.uses_domains_v6()
                    && single_key(table, column)
                    && !table.unique_constraints.iter().any(|u| {
                        u.columns.as_slice() == [col_name.as_str()] && u.predicate.is_some()
                    })
                    && column.data_type.is_integer()
                    && allowed_values.is_none()
                    && (matches!(strategy, GenerationStrategy::NumericFallback(_))
                        || (matches!(strategy, GenerationStrategy::SemanticProvider)
                            && !unix_seconds
                            && semantic_type != SemanticType::BooleanFlag
                            && (super::numeric::check_bounds(&check_constraints).is_some()
                                || (semantic_type != SemanticType::SortOrder
                                    && column_config.is_none_or(|cfg| cfg.semantic.is_none())))))
                {
                    use rand::Rng;
                    let domain = Ticks::for_range(column, &check_constraints, None, None);
                    let offset = domain.map_or(0, |d| {
                        let mut streams = RandomStreams::new(seed, generator_version);
                        let rng = streams.stream(table_name, 0, 0, "integer-key", col_name);
                        // Prefer plausible starting values for inferred roles. A
                        // name alone cannot impose an artificial key limit.
                        let preferred = match semantic_type {
                            SemanticType::Age => Some((18, 89)),
                            SemanticType::Rating => Some((1, 5)),
                            SemanticType::Quantity => Some((1, 100)),
                            SemanticType::Score | SemanticType::Percentage => Some((0, 100)),
                            SemanticType::Price | SemanticType::Amount => Some((1, 1000)),
                            _ => None,
                        };
                        let start = preferred
                            .and_then(|(low, high)| {
                                let lower = d.low.max(low);
                                let upper = d.high.min(high).saturating_sub(
                                    i64::try_from(row_count.saturating_sub(1)).ok()?,
                                );
                                (lower <= upper).then(|| rng.random_range(lower..=upper))
                            })
                            .unwrap_or_else(|| {
                                if d.low <= 0 && d.high > 0 {
                                    rng.random_range(1..=d.high)
                                } else {
                                    rng.random_range(d.low..=d.high)
                                }
                            });
                        (i128::from(start) - i128::from(d.low)) as u64
                    });
                    GenerationStrategy::UniqueInteger { domain, offset }
                } else {
                    strategy
                };

                // Explicit NULL suppresses a database default. Preserve the old
                // draw only when replaying a pre-v5 lock.
                let omitted = matches!(
                    strategy,
                    GenerationStrategy::AutoIncrement | GenerationStrategy::Skip
                );
                let null_probability = if column.nullable
                    && !pk_columns.contains(&col_name.as_str())
                    && !(generator_version.uses_semantics_v5() && omitted)
                {
                    column_config
                        .and_then(|cfg| cfg.null_rate)
                        .unwrap_or(match semantic_type {
                            SemanticType::DeletedAt => 0.8, // Most rows aren't soft-deleted
                            _ => 0.05, // Small chance of NULL for nullable columns
                        })
                } else {
                    0.0
                };

                column_plans.push(ColumnGenerationPlan {
                    column_name: col_name.clone(),
                    semantic_type,
                    strategy,
                    nullable: column.nullable,
                    null_probability,
                    check_constraints,
                    allowed_values,
                });
            }

            table_plans.push(TableGenerationPlan {
                records: Vec::new(),
                table_name: table_name.clone(),
                row_count,
                sampled_ratio,
                column_plans,
                correlation_groups,
            });
        }

        GenerationPlan {
            scenario: BTreeMap::new(),
            table_plans,
            deferred_edges,
            seed,
            default_row_count,
            base_time: base_time.unwrap_or_else(|| chrono::Utc::now().naive_utc()),
            generator_version,
            sequence_offset: 0,
            locale: Default::default(),
        }
    }
}

/// Filter an insertion order by include/exclude lists.
///
/// When `include` is non-empty, only tables in the list (plus their FK
/// dependencies) are kept. When `exclude` is non-empty, listed tables are
/// removed. `include` takes priority: if both are set, `include` is applied
/// first and `exclude` is then applied to the result.
///
/// FK dependencies are automatically added — if you `--include orders` and
/// `orders` FK-references `users`, then `users` is included automatically so
/// FK generation doesn't break.
pub fn filter_insertion_order(
    insertion_order: &[String],
    schema: &DatabaseSchema,
    include: &[String],
    exclude: &[String],
) -> Vec<String> {
    if include.is_empty() && exclude.is_empty() {
        return insertion_order.to_vec();
    }

    let mut wanted: std::collections::HashSet<String> = if include.is_empty() {
        // Start with all tables
        insertion_order.iter().cloned().collect()
    } else {
        // Start with explicitly included tables
        let mut set: std::collections::HashSet<String> = include.iter().cloned().collect();
        // Close over FK dependencies: walk each included table's FKs
        // and add referenced tables (transitively).
        let mut queue: Vec<String> = include.to_vec();
        while let Some(table_name) = queue.pop() {
            if let Some(table) = schema.tables.get(&table_name) {
                for fk in table.local_foreign_keys() {
                    if set.insert(fk.referenced_table.clone()) {
                        queue.push(fk.referenced_table.clone());
                    }
                }
            }
        }
        set
    };

    // Apply excludes
    for table_name in exclude {
        wanted.remove(table_name);
    }

    // Preserve original insertion order (topological)
    insertion_order
        .iter()
        .filter(|t| wanted.contains(t.as_str()))
        .cloned()
        .collect()
}

fn sqlite_unix_time(schema: &DatabaseSchema, column: &Column, semantic: SemanticType) -> bool {
    schema.database_type == DatabaseType::SQLite
        && column.data_type.is_integer()
        && matches!(
            semantic,
            SemanticType::CreatedAt | SemanticType::UpdatedAt | SemanticType::DeletedAt
        )
}

fn unique_text(table: &Table, column: &Column, semantic: SemanticType) -> bool {
    (semantic == SemanticType::Unknown || semantic.is_label())
        && column.data_type.is_string()
        && single_key(table, column)
}

fn single_key(table: &Table, column: &Column) -> bool {
    table
        .primary_key
        .as_ref()
        .is_some_and(|pk| pk.columns.as_slice() == [column.name.as_str()])
        || table
            .unique_constraints
            .iter()
            .any(|u| u.columns.as_slice() == [column.name.as_str()])
}

/// Keep simple locks readable by earlier clients. Check the selected tables
/// before planning, since the version also determines column strategies.
fn fresh_version(
    schema: &DatabaseSchema,
    semantic_of: impl Fn(&String, &String) -> Option<SemanticType>,
    order: &[String],
    deferred: &[DeferredEdge],
    sampled_ratios: bool,
) -> GeneratorVersion {
    let mut constraints = !deferred.is_empty();
    for table in order.iter().filter_map(|name| schema.tables.get(name)) {
        for col in table.columns.values().filter(|col| !col.is_generated) {
            if col.is_auto_increment {
                // PostgreSQL permits nullable columns with a nextval() default.
                if schema.database_type == DatabaseType::PostgreSQL && col.nullable {
                    return GeneratorVersion::SemanticsV5;
                }
                continue;
            }
            let semantic = semantic_of(&table.name, &col.name).unwrap_or(SemanticType::Unknown);
            if unique_text(table, col, semantic)
                || sqlite_unix_time(schema, col, semantic)
                || classification_changed(table, col)
                || (semantic == SemanticType::BirthDate
                    && mysql_timestamp(schema.database_type, col))
            {
                return GeneratorVersion::SemanticsV5;
            }
        }
        if constraints {
            continue;
        }
        // Guarded orders and reordering casts select domains-v6 before
        // this point.
        let row_checks = table.check_constraints.iter().any(|check| {
            matches!(
                check.parsed,
                Some(
                    ParsedCheck::ColumnLessThan {
                        null_guard: false,
                        reordering_cast: false,
                        ..
                    } | ParsedCheck::MinLength { .. }
                )
            )
        });
        let numeric = table.columns.iter().any(|(name, column)| {
            column.data_type.is_numeric()
                && !column.is_generated
                && !column.is_auto_increment
                && !table
                    .local_foreign_keys()
                    .any(|fk| fk.source_columns.contains(name))
        });
        if row_checks
            || numeric
            || table
                .unique_constraints
                .iter()
                .any(|u| u.predicate.is_some())
            || table
                .local_foreign_keys()
                .any(|fk| !order.contains(&fk.referenced_table))
        {
            constraints = true;
        }
    }
    if constraints {
        GeneratorVersion::ConstraintsV4
    } else if sampled_ratios {
        GeneratorVersion::RatiosV3
    } else {
        GeneratorVersion::FieldsV2
    }
}

/// Semantic names are hints. A numeric storage type still needs numbers
/// when a column name or an AI classification suggests a text provider.
/// Whether a numeric role can produce a value larger than the column's type
/// holds, such as a price up to 999.99 in NUMERIC(3,1). Released generators
/// wrote it anyway and the database rejected the row. identifiers-v9 keeps
/// the value inside the type, so a plan with such a column selects it.
fn role_exceeds_column(semantic: SemanticType, column: &Column) -> bool {
    use SemanticType::*;
    let largest = match semantic {
        Price | Amount => 999.99,
        Percentage | Score | Quantity | Weight => 100.0,
        Rating => 5.0,
        Height => 250.0,
        Age => 90.0,
        Duration => 3_600.0,
        Salary => 250_000.0,
        Latitude => 90.0,
        Longitude => 180.0,
        FileSize => 10_485_760.0,
        _ => return false,
    };
    !column.is_generated
        && !column.is_auto_increment
        && NumericFallback::for_column(column)
            .and_then(|kind| kind.type_bounds())
            .is_some_and(|(_, max)| max < largest)
}

fn numeric_provider(semantic: SemanticType) -> bool {
    use SemanticType::*;
    matches!(
        semantic,
        Price
            | Amount
            | Percentage
            | Quantity
            | Rating
            | Score
            | Weight
            | Height
            | Age
            | Salary
            | Duration
            | SortOrder
            | Latitude
            | Longitude
            | FileSize
            | BooleanFlag
    )
}

fn allowed_values(column: &Column, checks: &[ParsedCheck]) -> Option<Vec<Value>> {
    fn literal(data_type: &DataType, s: &str) -> Option<Value> {
        match data_type {
            DataType::SmallInt
            | DataType::Integer
            | DataType::BigInt
            | DataType::Serial
            | DataType::BigSerial => {
                let integer = s
                    .split_once('.')
                    .filter(|(_, fraction)| fraction.bytes().all(|b| b == b'0'))
                    .map_or(s, |(whole, _)| whole);
                integer.parse().ok().map(Value::Int)
            }
            DataType::Numeric | DataType::Float | DataType::Double => {
                s.parse().ok().map(Value::Float)
            }
            DataType::Boolean => match s.to_ascii_lowercase().as_str() {
                "true" | "1" => Some(Value::Bool(true)),
                "false" | "0" => Some(Value::Bool(false)),
                _ => None,
            },
            _ => Some(Value::String(s.to_owned().into())),
        }
    }
    let mut lists = checks.iter().filter_map(|check| match check {
        ParsedCheck::InValues { values, .. } => Some(
            values
                .iter()
                .filter(|v| {
                    column
                        .enum_values
                        .as_ref()
                        .is_none_or(|labels| labels.contains(v))
                })
                .filter_map(|s| literal(&column.data_type, s))
                .collect::<Vec<_>>(),
        ),
        _ => None,
    });
    let mut allowed = lists.next()?;
    for list in lists {
        allowed.retain(|v| list.contains(v));
    }
    Some(allowed)
}

fn check_applies_to_column(check: &ParsedCheck, column_name: &str, db: DatabaseType) -> bool {
    match check {
        ParsedCheck::GreaterThanOrEqual { column, .. }
        | ParsedCheck::GreaterThan { column, .. }
        | ParsedCheck::LessThanOrEqual { column, .. }
        | ParsedCheck::LessThan { column, .. }
        | ParsedCheck::MinLength { column, .. } => column == column_name,
        ParsedCheck::InValues { column, .. } if db != DatabaseType::PostgreSQL => {
            column.eq_ignore_ascii_case(column_name)
        }
        ParsedCheck::InValues { column, .. } => column == column_name,
        ParsedCheck::Between { column, .. } => column == column_name,
        ParsedCheck::ColumnLessThan { left, right, .. } => {
            left == column_name || right == column_name
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::types::*;

    /// Helper: build a schema with users → orders → order_items FK chain.
    fn build_chain_schema() -> DatabaseSchema {
        let mut schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "test".to_string());

        let users = Table::new("users".to_string());
        schema.tables.insert("users".to_string(), users);

        let mut orders = Table::new("orders".to_string());
        orders.foreign_keys.push(ForeignKey {
            name: None,
            source_columns: vec!["user_id".to_string()],
            referenced_schema: None,
            referenced_table: "users".to_string(),
            referenced_columns: vec!["id".to_string()],
            on_delete: ForeignKeyAction::NoAction,
            on_update: ForeignKeyAction::NoAction,
            is_deferrable: false,
        });
        schema.tables.insert("orders".to_string(), orders);

        let mut order_items = Table::new("order_items".to_string());
        order_items.foreign_keys.push(ForeignKey {
            name: None,
            source_columns: vec!["order_id".to_string()],
            referenced_schema: None,
            referenced_table: "orders".to_string(),
            referenced_columns: vec!["id".to_string()],
            on_delete: ForeignKeyAction::NoAction,
            on_update: ForeignKeyAction::NoAction,
            is_deferrable: false,
        });
        schema.tables.insert("order_items".to_string(), order_items);

        let products = Table::new("products".to_string());
        schema.tables.insert("products".to_string(), products);

        schema
    }

    #[test]
    fn test_filter_no_include_no_exclude_returns_all() {
        let schema = build_chain_schema();
        let order = vec![
            "users".into(),
            "products".into(),
            "orders".into(),
            "order_items".into(),
        ];
        let result = filter_insertion_order(&order, &schema, &[], &[]);
        assert_eq!(result, order);
    }

    #[test]
    fn test_filter_include_single_table_no_fk_deps() {
        let schema = build_chain_schema();
        let order = vec![
            "users".into(),
            "products".into(),
            "orders".into(),
            "order_items".into(),
        ];
        let result = filter_insertion_order(&order, &schema, &["products".into()], &[]);
        assert_eq!(result, vec!["products"]);
    }

    #[test]
    fn test_filter_include_auto_adds_fk_dependencies() {
        let schema = build_chain_schema();
        let order = vec![
            "users".into(),
            "products".into(),
            "orders".into(),
            "order_items".into(),
        ];
        // Including "orders" should auto-include "users" (FK dependency)
        let result = filter_insertion_order(&order, &schema, &["orders".into()], &[]);
        assert_eq!(result, vec!["users", "orders"]);
    }

    #[test]
    fn test_filter_include_transitive_fk_dependencies() {
        let schema = build_chain_schema();
        let order = vec![
            "users".into(),
            "products".into(),
            "orders".into(),
            "order_items".into(),
        ];
        // Including "order_items" should auto-include "orders" AND "users" transitively
        let result = filter_insertion_order(&order, &schema, &["order_items".into()], &[]);
        assert_eq!(result, vec!["users", "orders", "order_items"]);
    }

    #[test]
    fn test_filter_exclude_removes_table() {
        let schema = build_chain_schema();
        let order = vec![
            "users".into(),
            "products".into(),
            "orders".into(),
            "order_items".into(),
        ];
        let result = filter_insertion_order(&order, &schema, &[], &["products".into()]);
        assert_eq!(result, vec!["users", "orders", "order_items"]);
    }

    #[test]
    fn test_filter_include_and_exclude_combined() {
        let schema = build_chain_schema();
        let order = vec![
            "users".into(),
            "products".into(),
            "orders".into(),
            "order_items".into(),
        ];
        // Include orders (auto-includes users), then exclude users
        let result = filter_insertion_order(&order, &schema, &["orders".into()], &["users".into()]);
        // users excluded even though it was a dependency — user's explicit choice
        assert_eq!(result, vec!["orders"]);
    }

    #[test]
    fn test_filter_preserves_topological_order() {
        let schema = build_chain_schema();
        let order = vec![
            "users".into(),
            "products".into(),
            "orders".into(),
            "order_items".into(),
        ];
        let result = filter_insertion_order(
            &order,
            &schema,
            &["order_items".into(), "products".into()],
            &[],
        );
        // Should preserve: users, products, orders, order_items
        // (users and orders are auto-included as deps of order_items)
        assert_eq!(result, vec!["users", "products", "orders", "order_items"]);
    }

    #[test]
    fn test_filter_include_nonexistent_table_ignored() {
        let schema = build_chain_schema();
        let order = vec!["users".into(), "products".into()];
        let result = filter_insertion_order(
            &order,
            &schema,
            &["users".into(), "nonexistent".into()],
            &[],
        );
        assert_eq!(result, vec!["users"]);
    }

    #[test]
    fn excluded_foreign_keys_never_fabricate_parent_values() {
        let mut schema = build_chain_schema();

        // Give orders a user_id column so it can be classified
        let user_id_col = Column::new(
            "user_id".to_string(),
            DataType::Integer,
            "integer".to_string(),
        );
        schema
            .tables
            .get_mut("orders")
            .unwrap()
            .columns
            .insert("user_id".to_string(), user_id_col);

        let classifications = BTreeMap::new();
        // Only "orders" in the insertion order — "users" excluded
        let insertion_order = vec!["orders".to_string()];

        let plan = GenerationPlan::build(
            &schema,
            &classifications,
            &insertion_order,
            Vec::new(),
            10,
            &BTreeMap::new(),
            42,
            None,
            &BTreeMap::new(),
            None,
        );

        // Find the user_id column plan in orders
        let orders_plan = plan
            .table_plans
            .iter()
            .find(|t| t.table_name == "orders")
            .unwrap();
        let user_id_plan = orders_plan
            .column_plans
            .iter()
            .find(|c| c.column_name == "user_id")
            .unwrap();

        assert!(matches!(
            user_id_plan.strategy,
            GenerationStrategy::ExternalReference { .. }
        ));
    }

    #[test]
    fn test_fk_to_included_parent_uses_fk_reference() {
        let mut schema = build_chain_schema();

        let user_id_col = Column::new(
            "user_id".to_string(),
            DataType::Integer,
            "integer".to_string(),
        );
        schema
            .tables
            .get_mut("orders")
            .unwrap()
            .columns
            .insert("user_id".to_string(), user_id_col);

        let classifications = BTreeMap::new();
        // Both "users" and "orders" in the insertion order
        let insertion_order = vec!["users".to_string(), "orders".to_string()];

        let plan = GenerationPlan::build(
            &schema,
            &classifications,
            &insertion_order,
            Vec::new(),
            10,
            &BTreeMap::new(),
            42,
            None,
            &BTreeMap::new(),
            None,
        );

        let orders_plan = plan
            .table_plans
            .iter()
            .find(|t| t.table_name == "orders")
            .unwrap();
        let user_id_plan = orders_plan
            .column_plans
            .iter()
            .find(|c| c.column_name == "user_id")
            .unwrap();

        // Should be ForeignKeyReference since "users" is in the plan
        assert!(
            matches!(
                user_id_plan.strategy,
                GenerationStrategy::ForeignKeyReference { .. }
            ),
            "Expected ForeignKeyReference for FK to included parent, got {:?}",
            user_id_plan.strategy
        );
    }

    // --- Config column override tests ---

    #[test]
    fn test_value_list_override_takes_priority_over_semantic() {
        let mut schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "test".to_string());
        let mut table = Table::new("products".to_string());
        let col = Column::new(
            "color".to_string(),
            DataType::VarChar,
            "varchar".to_string(),
        );
        table.columns.insert("color".to_string(), col);
        schema.tables.insert("products".to_string(), table);

        let classifications = BTreeMap::new();
        let insertion_order = vec!["products".to_string()];

        let mut overrides = BTreeMap::new();
        overrides.insert(
            "products.color".to_string(),
            crate::config::ColumnConfig {
                values: Some(vec!["red".into(), "blue".into()]),
                weights: Some(vec![0.7, 0.3]),
                ..Default::default()
            },
        );

        let plan = GenerationPlan::build(
            &schema,
            &classifications,
            &insertion_order,
            Vec::new(),
            10,
            &BTreeMap::new(),
            42,
            None,
            &overrides,
            None,
        );

        let col_plan = plan.table_plans[0]
            .column_plans
            .iter()
            .find(|c| c.column_name == "color")
            .unwrap();
        assert!(
            matches!(col_plan.strategy, GenerationStrategy::ValueList { .. }),
            "Expected ValueList from config override, got {:?}",
            col_plan.strategy
        );
    }

    #[test]
    fn pattern_and_range_overrides_choose_their_strategies() {
        let mut schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "test".to_string());
        let mut table = Table::new("orders".to_string());
        for (name, data_type) in [("tax_code", DataType::VarChar), ("qty", DataType::Integer)] {
            let col = Column::new(name.to_string(), data_type.clone(), data_type.to_string());
            table.columns.insert(name.to_string(), col);
        }
        schema.tables.insert("orders".to_string(), table);

        let overrides = BTreeMap::from([
            (
                "orders.tax_code".to_string(),
                crate::config::ColumnConfig {
                    pattern: Some("TX-####".into()),
                    ..Default::default()
                },
            ),
            (
                "orders.qty".to_string(),
                crate::config::ColumnConfig {
                    range: Some([1.0, 9.0]),
                    ..Default::default()
                },
            ),
        ]);

        let plan = GenerationPlan::build(
            &schema,
            &BTreeMap::new(),
            &["orders".to_string()],
            Vec::new(),
            10,
            &BTreeMap::new(),
            42,
            None,
            &overrides,
            None,
        );

        let strategy = |name: &str| {
            &plan.table_plans[0]
                .column_plans
                .iter()
                .find(|c| c.column_name == name)
                .unwrap()
                .strategy
        };
        assert!(matches!(
            strategy("tax_code"),
            GenerationStrategy::Pattern(_)
        ));
        assert!(matches!(
            strategy("qty"),
            GenerationStrategy::Range { decimals: None, .. }
        ));
    }

    #[test]
    fn test_override_for_nonexistent_column_is_harmless() {
        let mut schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "test".to_string());
        let mut table = Table::new("users".to_string());
        let col = Column::new("name".to_string(), DataType::VarChar, "varchar".to_string());
        table.columns.insert("name".to_string(), col);
        schema.tables.insert("users".to_string(), table);

        let mut overrides = BTreeMap::new();
        overrides.insert(
            "users.nonexistent".to_string(),
            crate::config::ColumnConfig {
                values: Some(vec!["x".into()]),
                weights: None,
                ..Default::default()
            },
        );

        // Should not panic — the override simply has no matching column
        let plan = GenerationPlan::build(
            &schema,
            &BTreeMap::new(),
            &["users".to_string()],
            Vec::new(),
            10,
            &BTreeMap::new(),
            42,
            None,
            &overrides,
            None,
        );

        // "name" column should use SemanticProvider (no override for it)
        let col_plan = plan.table_plans[0]
            .column_plans
            .iter()
            .find(|c| c.column_name == "name")
            .unwrap();
        assert!(
            matches!(col_plan.strategy, GenerationStrategy::SemanticProvider),
            "Nonexistent override should not affect other columns, got {:?}",
            col_plan.strategy
        );
    }

    // --- Distribution profile tests ---

    #[test]
    fn ratios_skip_self_and_unplanned_parents_even_if_configured() {
        let mut schema = build_chain_schema();
        let fks = &mut schema.tables.get_mut("orders").unwrap().foreign_keys;
        for parent in ["products", "orders"] {
            let mut fk = fks[0].clone();
            fk.referenced_table = parent.into();
            fks.insert(0, fk);
        }
        let profile = DistributionProfile {
            table_name: "orders".into(),
            row_count: 300,
            column_distributions: [("orders", 1.0), ("products", 2.0), ("users", 3.0)]
                .into_iter()
                .map(|(name, ratio)| {
                    (
                        name.into(),
                        ColumnDistribution::Ratio {
                            related_table: name.into(),
                            ratio,
                        },
                    )
                })
                .collect(),
        };
        let plan = GenerationPlan::build(
            &schema,
            &BTreeMap::new(),
            &["users".into(), "orders".into(), "products".into()],
            vec![],
            100,
            &BTreeMap::from([("products".into(), 7)]),
            42,
            None,
            &BTreeMap::new(),
            Some(&[profile]),
        );
        assert_eq!(plan.table_plans[1].row_count, 300);
    }

    #[test]
    fn oversized_ratios_saturate_progress_and_fail_before_allocation() {
        let schema = build_chain_schema();
        let profile = DistributionProfile {
            table_name: "orders".into(),
            row_count: 1,
            column_distributions: HashMap::from([(
                "user_id".into(),
                ColumnDistribution::Ratio {
                    related_table: "users".into(),
                    ratio: f64::MAX,
                },
            )]),
        };
        let plan = GenerationPlan::build(
            &schema,
            &BTreeMap::new(),
            &["users".into(), "orders".into()],
            vec![],
            100,
            &BTreeMap::new(),
            42,
            None,
            &BTreeMap::new(),
            Some(&[profile]),
        );
        assert_eq!(plan.total_rows(), usize::MAX);
        let err = crate::generate::engine::execute_plan(&plan, &schema, None).unwrap_err();
        assert!(err.to_string().contains("--table-rows orders="));
    }

    #[test]
    fn test_ratio_adjusts_row_counts() {
        use crate::sample::stats::{ColumnDistribution, DistributionProfile};

        let schema = build_chain_schema();
        let classifications = BTreeMap::new();
        let insertion_order = vec![
            "users".to_string(),
            "products".to_string(),
            "orders".to_string(),
            "order_items".to_string(),
        ];

        // Profiles say: orders has 3.2x the rows of users
        let profiles = vec![
            DistributionProfile {
                table_name: "users".to_string(),
                row_count: 1000,
                column_distributions: std::collections::HashMap::new(),
            },
            DistributionProfile {
                table_name: "orders".to_string(),
                row_count: 3200,
                column_distributions: {
                    let mut m = std::collections::HashMap::new();
                    m.insert(
                        "__ratio_user_id".to_string(),
                        ColumnDistribution::Ratio {
                            related_table: "users".to_string(),
                            ratio: 3.2,
                        },
                    );
                    m
                },
            },
        ];

        let plan = GenerationPlan::build(
            &schema,
            &classifications,
            &insertion_order,
            Vec::new(),
            100, // default row count
            &BTreeMap::new(),
            42,
            None,
            &BTreeMap::new(),
            Some(&profiles),
        );

        // users should be 100 (default)
        let users_plan = plan
            .table_plans
            .iter()
            .find(|t| t.table_name == "users")
            .unwrap();
        assert_eq!(users_plan.row_count, 100);

        // orders should be adjusted: 100 * 3.2 = 320
        let orders_plan = plan
            .table_plans
            .iter()
            .find(|t| t.table_name == "orders")
            .unwrap();
        assert_eq!(
            orders_plan.row_count, 320,
            "orders should be ratio-adjusted to 320 (100 * 3.2)"
        );
    }

    #[test]
    fn test_distribution_profile_overrides_semantic_provider() {
        use crate::sample::stats::{ColumnDistribution, DistributionProfile};

        let mut schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "test".to_string());
        let mut table = Table::new("products".to_string());
        let col = Column::new(
            "status".to_string(),
            DataType::VarChar,
            "varchar".to_string(),
        );
        table.columns.insert("status".to_string(), col);
        schema.tables.insert("products".to_string(), table);

        let profiles = vec![DistributionProfile {
            table_name: "products".to_string(),
            row_count: 500,
            column_distributions: {
                let mut m = std::collections::HashMap::new();
                m.insert(
                    "status".to_string(),
                    ColumnDistribution::Categorical {
                        values: vec![("active".to_string(), 0.9), ("draft".to_string(), 0.1)],
                    },
                );
                m
            },
        }];

        let plan = GenerationPlan::build(
            &schema,
            &BTreeMap::new(),
            &["products".to_string()],
            Vec::new(),
            10,
            &BTreeMap::new(),
            42,
            None,
            &BTreeMap::new(),
            Some(&profiles),
        );

        let col_plan = plan.table_plans[0]
            .column_plans
            .iter()
            .find(|c| c.column_name == "status")
            .unwrap();
        assert!(
            matches!(col_plan.strategy, GenerationStrategy::Distribution { .. }),
            "Expected Distribution strategy from profile, got {:?}",
            col_plan.strategy
        );
    }
}
