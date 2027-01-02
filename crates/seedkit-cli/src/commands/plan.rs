//! Read-only summaries of the resolved generation plan. Never run the row engine.
use std::collections::HashMap;
use std::io::{self, Write};

use anyhow::{bail, Result};
use seedkit_core::generate::plan::{GenerationPlan, GenerationStrategy, TableGenerationPlan};
use seedkit_core::generate::predicate::RowFilter;
use seedkit_core::output::direct::ResetInspection;
use seedkit_core::schema::types::{DatabaseType, ForeignKey, Table};
use serde::Serialize;

use super::generate::{prepare_report, Prepared};
use crate::args::{PlanArgs, ReportFormat};

pub async fn run(args: &PlanArgs) -> Result<()> {
    let result = prepare_report(&args.options)
        .await
        .map(|p| Report::new(&p, None));
    Report::write(result, args.format)
}

#[derive(Serialize)]
pub(super) struct Report {
    seed: u64,
    as_of: String,
    total_rows: usize,
    #[serde(skip_serializing_if = "Option::is_none")]
    total_delete_rows: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    reset_method: Option<&'static str>,
    tables: Vec<PlannedTable>,
    preserved_tables: Vec<String>,
    warnings: Vec<String>,
    pub errors: Vec<String>,
}

#[derive(Serialize)]
struct PlannedTable {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    delete_rows: Option<i64>,
    rows: usize,
    dependencies: Vec<Dependency>,
}

#[derive(Serialize)]
struct Dependency {
    columns: Vec<String>,
    parent: String,
    parent_columns: Vec<String>,
    source: &'static str,
}

impl Report {
    pub fn new(prepared: &Prepared, reset: Option<ResetInspection>) -> Self {
        let plan = &prepared.plan;
        let schema = prepared.introspected();
        let counts: HashMap<_, _> = plan
            .table_plans
            .iter()
            .map(|t| (t.table_name.as_str(), t.row_count))
            .collect();
        let mut report = Self {
            seed: plan.seed,
            as_of: plan
                .base_time
                .and_utc()
                .to_rfc3339_opts(chrono::SecondsFormat::AutoSi, true),
            total_rows: plan.total_rows(),
            total_delete_rows: None,
            reset_method: reset.as_ref().map(|_| match schema.database_type {
                DatabaseType::PostgreSQL => "TRUNCATE selected tables and restart identities",
                DatabaseType::SQLite => "DELETE children first and restart AUTOINCREMENT counters",
                DatabaseType::MySQL => "DELETE children first and keep AUTO_INCREMENT counters",
            }),
            tables: Vec::new(),
            preserved_tables: prepared
                .introspected()
                .tables
                .keys()
                .filter(|name| !counts.contains_key(name.as_str()))
                .cloned()
                .collect(),
            warnings: Vec::new(),
            errors: Vec::new(),
        };
        if prepared.skipped_ai {
            report.warnings.push(
                "AI classification skipped during planning. No model requests were made.".into(),
            );
        }
        if counts.is_empty() {
            report.errors.push("No tables selected.".into());
        }
        for selected in &plan.table_plans {
            let name = &selected.table_name;
            let table = &schema.tables[name];
            if let Some(message) = selected.sampled_count_warning() {
                report.errors.push(message);
            }
            if selected.row_count > 0 {
                report.check_columns(plan, schema, table, selected);
                let generated_parents = |fk: &ForeignKey| {
                    // Existing parents add keys the plan does not count.
                    let planned = prepared.schema.tables[name]
                        .foreign_keys
                        .iter()
                        .any(|kept| kept.source_columns == fk.source_columns);
                    (planned && fk.referenced_schema.is_none() && fk.referenced_table != *name)
                        .then(|| counts.get(fk.referenced_table.as_str()).copied())
                        .flatten()
                };
                report.check_composite_keys(table, selected, generated_parents);
                if table.primary_key.is_none()
                    && plan.deferred_edges.iter().any(|e| e.source_table == *name)
                {
                    report.warnings.push(format!("{name} needs a primary key for deferred updates in SQL or direct loads. Use JSON or single-file CSV to preserve the relationships."));
                }
            }
            let mut dependencies = Vec::new();
            for fk in &table.foreign_keys {
                let existing = !prepared.schema.tables[name]
                    .foreign_keys
                    .iter()
                    .any(|kept| kept.source_columns == fk.source_columns);
                let parent_count = fk
                    .referenced_schema
                    .is_none()
                    .then(|| counts.get(fk.referenced_table.as_str()).copied())
                    .flatten();
                let source = if existing {
                    "existing"
                } else {
                    report.check_reference(plan, table, selected, fk, parent_count)
                };
                dependencies.push(Dependency {
                    columns: fk.source_columns.clone(),
                    parent: fk.target_name(),
                    parent_columns: fk.referenced_columns.clone(),
                    source,
                });
            }
            report.tables.push(PlannedTable {
                name: name.clone(),
                delete_rows: reset.as_ref().and_then(|r| r.row_counts.get(name).copied()),
                rows: selected.row_count,
                dependencies,
            });
        }
        if let Some(reset) = reset {
            report
                .errors
                .extend(reset.blockers.iter().map(ToString::to_string));
            // A partial sum would understate the number of rows to be removed.
            report.total_delete_rows = report
                .tables
                .iter()
                .try_fold(0_i64, |sum, t| sum.checked_add(t.delete_rows?));
        }
        report
    }

    fn check_reference(
        &mut self,
        plan: &GenerationPlan,
        table: &Table,
        selected: &TableGenerationPlan,
        fk: &ForeignKey,
        parent_count: Option<usize>,
    ) -> &'static str {
        let columns = &fk.source_columns;
        let deferred = plan
            .deferred_edges
            .iter()
            .any(|edge| edge.source_table == table.name && edge.source_columns == *columns);
        let required = columns.iter().any(|c| !table.columns[c].nullable);
        let field = |name: &String| {
            selected
                .column_plans
                .iter()
                .find(|c| c.column_name == *name)
        };
        let single = match columns.as_slice() {
            [name] => field(name),
            _ => None,
        };
        let paired =
            single.filter(|c| matches!(c.strategy, GenerationStrategy::SharedPrimaryKey { .. }));
        let configured = |name: &String| {
            field(name).is_some_and(|c| {
                matches!(
                    c.strategy,
                    GenerationStrategy::ValueList { .. }
                        | GenerationStrategy::Pattern(_)
                        | GenerationStrategy::Range { .. }
                )
            })
        };
        let source = if deferred {
            "deferred"
        } else if columns.iter().all(configured) {
            "configured"
        } else if parent_count.is_some() {
            "generated"
        } else {
            "outside"
        };
        let rows = selected.row_count;
        if rows == 0 {
            return source;
        }
        let key = format!("{}.{}", table.name, columns.join(", "));
        let parent = fk.target_name();
        if deferred && required {
            self.errors.push(format!(
                "{key} is NOT NULL and cannot be deferred. Choose a nullable cycle break point."
            ));
        } else if deferred && columns.iter().any(configured) {
            self.errors.push(format!(
                "{key} must start as NULL. Remove its values, pattern or range override."
            ));
        } else if source == "configured" && self.reset_method.is_some() && parent_count == Some(0) {
            if columns
                .iter()
                .filter_map(field)
                .all(|c| plan.non_null_demand(selected, c, 0) > 0)
            {
                self.errors.push(format!("{key} uses configured keys but reset leaves {parent} with 0 rows. Exclude {parent} or generate parent rows."));
            }
        } else if source == "configured" {
            self.warnings.push(format!(
                "Verify that configured keys for {key} exist in {parent}."
            ));
        } else if parent_count.is_none()
            || (parent_count == Some(0) && (required || paired.is_none()))
        {
            let reason = if parent_count.is_some() {
                "has 0 rows"
            } else {
                "is outside the plan"
            };
            let message = format!("{key} references {parent}, which {reason}.");
            if parent_count.is_none()
                && fk.referenced_schema.is_none()
                && !plan.generator_version.uses_constraints()
            {
                self.warnings.push(format!(
                    "{message} This legacy lock generates values without checking parent keys."
                ));
            } else if required {
                self.errors.push(format!(
                    "{message} Include parent rows or configure existing_parents."
                ));
            } else {
                self.warnings
                    .push(format!("{message} A NULL reference may be needed."));
            }
        } else if let Some(count) = parent_count.filter(|&n| n < rows) {
            let nullable = single.is_some_and(|c| c.null_probability > 0.0);
            match uniqueness(table, columns, nullable) {
                Uniqueness::None => {}
                Uniqueness::Partial if plan.generator_version.uses_constraints() => self.warnings.push(format!(
                    "Only {count} distinct parent keys are available for rows matching the partial unique index on {key}."
                )),
                // Legacy generators pair partial unique keys by row index too.
                _ => {
                    if paired.is_some_and(|c| plan.non_null_demand(selected, c, count) == 0) {
                        return source;
                    }
                    let message = format!("{key} needs distinct parent keys, but {parent} has only {count} planned rows for {rows} children.");
                    if required || paired.is_some() {
                        self.errors.push(message);
                    } else {
                        self.warnings.push(message);
                    }
                }
            }
        }
        source
    }

    /// A key over several columns holds at most one row per combination of
    /// their values: for a junction table, parent rows times parent rows.
    /// A column without a known limit leaves the key open.
    fn check_composite_keys(
        &mut self,
        table: &Table,
        selected: &TableGenerationPlan,
        generated_parents: impl Fn(&ForeignKey) -> Option<usize>,
    ) {
        let keys = table
            .primary_key
            .iter()
            .map(|pk| &pk.columns)
            .chain(
                table
                    .unique_constraints
                    .iter()
                    .filter(|u| u.predicate.is_none())
                    .map(|u| &u.columns),
            )
            .filter(|columns| columns.len() > 1);
        for columns in keys {
            let mut covered: Vec<&String> = Vec::new();
            let mut capacity = Some(1_usize);
            for fk in &table.foreign_keys {
                let inside = fk.source_columns.iter().all(|c| columns.contains(c));
                if !inside || fk.source_columns.iter().any(|c| covered.contains(&c)) {
                    continue;
                }
                covered.extend(&fk.source_columns);
                capacity = capacity
                    .zip(generated_parents(fk))
                    .and_then(|(a, b)| a.checked_mul(b));
            }
            for column in columns.iter().filter(|c| !covered.contains(c)) {
                let limit = selected
                    .column_plans
                    .iter()
                    .find(|c| c.column_name == *column)
                    // Rows with a NULL never collide.
                    .filter(|c| c.null_probability == 0.0)
                    .and_then(|c| c.distinct_capacity());
                capacity = capacity.zip(limit).and_then(|(a, b)| a.checked_mul(b));
            }
            if let Some(n) = capacity.filter(|&n| n < selected.row_count) {
                self.errors.push(format!(
                    "{}.({}) expects {} distinct combinations but its columns allow at most {n}. Lower its row count or add parent rows.",
                    table.name,
                    columns.join(", "),
                    selected.row_count
                ));
            }
        }
    }

    fn check_columns(
        &mut self,
        plan: &GenerationPlan,
        schema: &seedkit_core::DatabaseSchema,
        table: &Table,
        selected: &TableGenerationPlan,
    ) {
        let name = &table.name;
        for c in &selected.column_plans {
            use seedkit_core::generate::typed::{unsupported_message, unsupported_type};
            let database = schema.database_type;
            match &c.strategy {
                GenerationStrategy::Unsupported { type_name } => {
                    let required = !c.nullable;
                    let message =
                        unsupported_message(name, &c.column_name, type_name, database, required);
                    if required {
                        self.errors.push(message);
                    } else {
                        self.warnings.push(message);
                    }
                    continue;
                }
                GenerationStrategy::Skip => {
                    let column = &table.columns[&c.column_name];
                    if let Some(kind) = unsupported_type(column, database, &schema.enums) {
                        self.warnings.push(unsupported_message(
                            name,
                            &c.column_name,
                            &kind,
                            database,
                            false,
                        ));
                    }
                    continue;
                }
                _ => {}
            }
            let range = matches!(c.strategy, GenerationStrategy::Range { .. })
                && plan.generator_version.uses_domains_v6();
            let ticks = c.range_ticks(&table.columns[&c.column_name]);
            if range && ticks.is_none() {
                self.errors.push(format!(
                    "No representable numeric value for {name}.{} within its range and checks",
                    c.column_name
                ));
                continue;
            }
            if uniqueness(
                table,
                std::slice::from_ref(&c.column_name),
                c.null_probability > 0.0,
            ) != Uniqueness::Full
            {
                continue;
            }
            let capacity = if range {
                ticks.and_then(|d| usize::try_from(d.count()).ok())
            } else {
                c.distinct_capacity()
            };
            if let Some(n) = capacity.filter(|&n| n < selected.row_count) {
                let mut needed = plan.non_null_demand(selected, c, 0);
                if let GenerationStrategy::UniqueInteger {
                    domain: Some(domain),
                    ..
                } = c.strategy
                {
                    needed += selected
                        .records
                        .iter()
                        .filter_map(|r| r.get(&c.column_name)?.as_int())
                        .filter(|n| (domain.low..=domain.high).contains(n))
                        .count();
                }
                if needed > n {
                    self.errors.push(format!(
                        "{name}.{} expects {needed} distinct non-NULL values but has at most {n}.",
                        c.column_name
                    ));
                }
            }
        }
        for index in &table.unique_constraints {
            if index
                .predicate
                .as_deref()
                .is_some_and(|sql| RowFilter::parse(sql).is_none())
            {
                self.warnings.push(format!("{name}.{} has an unsupported index predicate. SeedKit enforces uniqueness on every row.", index.columns.join(", ")));
            }
        }
        if table.check_constraints.iter().any(|c| {
            plan.generator_version
                .rule(c)
                .is_none_or(|p| !selected.honors(table, p, plan.generator_version))
        }) {
            self.warnings.push(format!(
                "{name} has CHECK expressions that only the database can validate."
            ));
        }
    }

    pub fn write(result: Result<Self>, format: ReportFormat) -> Result<()> {
        let mut out = io::stdout().lock();
        let report = match result {
            Ok(report) => report,
            Err(error) => {
                if matches!(format, ReportFormat::Json) {
                    let failure = serde_json::json!({
                        "tables": [], "preserved_tables": [], "warnings": [],
                        "errors": [format!("{error:#}")]
                    });
                    writeln!(out, "{failure}")?;
                }
                return Err(error);
            }
        };
        match format {
            ReportFormat::Json => {
                serde_json::to_writer_pretty(&mut out, &report)?;
                writeln!(out)?;
            }
            ReportFormat::Text => report.write_text(&mut out)?,
        }
        out.flush()?;
        if !report.errors.is_empty() {
            bail!(
                "Plan has {} blocking issue(s). No changes made.",
                report.errors.len()
            );
        }
        Ok(())
    }

    fn write_text(&self, out: &mut impl Write) -> Result<()> {
        let display_count = |n: Option<i64>| n.map_or_else(|| "unknown".into(), |n| n.to_string());
        if let Some(method) = self.reset_method {
            let count = display_count(self.total_delete_rows);
            writeln!(
                out,
                "Reset dry run · {} tables · delete {count} rows · insert {} rows",
                self.tables.len(),
                self.total_rows
            )?;
            writeln!(out, "{method}. No changes made.")?;
        } else {
            writeln!(
                out,
                "Generation plan · {} tables · {} rows",
                self.tables.len(),
                self.total_rows
            )?;
        }
        writeln!(out, "Seed {} · as of {}", self.seed, self.as_of)?;
        for (i, table) in self.tables.iter().enumerate() {
            if self.reset_method.is_some() {
                let count = display_count(table.delete_rows);
                writeln!(
                    out,
                    "{}. {} — delete {count}, insert {}",
                    i + 1,
                    table.name,
                    table.rows
                )?;
            } else {
                writeln!(out, "{}. {} — {} rows", i + 1, table.name, table.rows)?;
            }
            for dep in &table.dependencies {
                writeln!(
                    out,
                    "   {} -> {}.{} ({})",
                    dep.columns.join(", "),
                    dep.parent,
                    dep.parent_columns.join(", "),
                    dep.source
                )?;
            }
        }
        if !self.preserved_tables.is_empty() {
            writeln!(
                out,
                "Preserved tables — {}",
                self.preserved_tables.join(", ")
            )?;
        }
        for warning in &self.warnings {
            writeln!(out, "Warning — {warning}")?;
        }
        for error in &self.errors {
            writeln!(out, "Blocked — {error}")?;
        }
        Ok(())
    }
}

#[derive(PartialEq)]
enum Uniqueness {
    None,
    Partial,
    Full,
}

/// Determine whether all non-null key tuples need to be distinct. A full
/// constraint wins over a partial index on the same columns in either order.
fn uniqueness(table: &Table, columns: &[String], can_retry_null: bool) -> Uniqueness {
    let same =
        |key: &[String]| key.len() == columns.len() && key.iter().all(|c| columns.contains(c));
    if table
        .primary_key
        .as_ref()
        .is_some_and(|pk| same(&pk.columns))
    {
        return Uniqueness::Full;
    }
    let mut result = Uniqueness::None;
    for index in table.unique_constraints.iter().filter(|u| same(&u.columns)) {
        match index.predicate.as_deref().and_then(RowFilter::parse) {
            // The engine enforces unreadable predicates on every row.
            None => return Uniqueness::Full,
            Some(RowFilter::IsNull {
                column,
                negated: true,
            }) if !can_retry_null
                && (columns.contains(&column)
                    || (!table.columns.contains_key(&column)
                        && columns.iter().any(|c| c.eq_ignore_ascii_case(&column)))) =>
            {
                return Uniqueness::Full
            }
            Some(_) => result = Uniqueness::Partial,
        }
    }
    result
}
