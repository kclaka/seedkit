//! Read-only summaries of the resolved generation plan. Never run the row engine.
use std::collections::{HashMap, HashSet};
use std::io::{self, Write};

use anyhow::{bail, Result};
use seedkit_core::generate::plan::{GenerationStrategy, TableGenerationPlan};
use seedkit_core::generate::predicate::RowFilter;
use seedkit_core::output::direct::ResetInspection;
use seedkit_core::schema::types::{DatabaseType, ForeignKey, Table};
use serde::Serialize;

use super::generate::{prepare_report, Prepared};
use crate::args::{PlanArgs, ReportFormat};

pub async fn run(args: &PlanArgs) -> Result<()> {
    let prepared = prepare_report(&args.options).await?;
    Report::new(&prepared).write(args.format)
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
    pub fn new(prepared: &Prepared) -> Self {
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
            reset_method: None,
            tables: Vec::new(),
            preserved_tables: schema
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
                report.check_columns(table, selected);
            }
            let mut dependencies = Vec::new();
            for fk in &table.foreign_keys {
                let existing = !prepared.schema.tables[name]
                    .foreign_keys
                    .iter()
                    .any(|kept| kept.source_columns == fk.source_columns);
                let deferred = plan.deferred_edges.iter().any(|edge| {
                    edge.source_table == *name && edge.source_columns == fk.source_columns
                });
                let parent_count = fk
                    .referenced_schema
                    .is_none()
                    .then(|| counts.get(fk.referenced_table.as_str()).copied())
                    .flatten();
                let source = if existing {
                    "existing"
                } else {
                    report.check_reference(table, selected, fk, deferred, parent_count)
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
                delete_rows: None,
                rows: selected.row_count,
                dependencies,
            });
        }
        report
    }

    fn check_reference(
        &mut self,
        table: &Table,
        selected: &TableGenerationPlan,
        fk: &ForeignKey,
        deferred: bool,
        parent_count: Option<usize>,
    ) -> &'static str {
        let columns = &fk.source_columns;
        let required = columns.iter().any(|c| !table.columns[c].nullable);
        let configured = |name: &String| {
            selected.column_plans.iter().any(|c| {
                c.column_name == *name
                    && matches!(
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
        } else if source == "configured" {
            self.warnings.push(format!(
                "Verify that configured keys for {key} exist in {parent}."
            ));
        } else if parent_count.is_none_or(|n| n == 0) {
            let reason = if parent_count.is_some() {
                "has 0 rows"
            } else {
                "is outside the plan"
            };
            let message = format!("{key} references {parent}, which {reason}.");
            if required {
                self.errors.push(format!(
                    "{message} Include parent rows or configure existing_parents."
                ));
            } else {
                self.warnings
                    .push(format!("{message} A NULL reference may be needed."));
            }
        } else if let Some(count) = parent_count {
            if rows > count {
                match uniqueness(table, columns) {
                    Uniqueness::Full => {
                        let message = format!("{key} needs distinct keys for {rows} rows, but {parent} has only {count} planned rows.");
                        if columns.iter().all(|c| !table.columns[c].nullable) {
                            self.errors.push(message);
                        } else {
                            self.warnings.push(message);
                        }
                    }
                    Uniqueness::Partial => self.warnings.push(format!(
                        "Only {count} distinct parent keys are available for rows matching the partial unique index on {key}."
                    )),
                    Uniqueness::None => {}
                }
            }
        }
        source
    }

    fn check_columns(&mut self, table: &Table, selected: &TableGenerationPlan) {
        let name = &table.name;
        for c in &selected.column_plans {
            if c.null_probability > 0.0
                || uniqueness(table, std::slice::from_ref(&c.column_name)) != Uniqueness::Full
            {
                continue;
            }
            let capacity = match &c.strategy {
                GenerationStrategy::ValueList { values, .. } => Some(
                    values
                        .iter()
                        .map(|v| v.to_value().to_unique_key())
                        .collect::<HashSet<_>>()
                        .len(),
                ),
                GenerationStrategy::EnumValue { values } => Some(values.len()),
                _ => c.allowed_values.as_ref().map(Vec::len),
            };
            if let Some(n) = capacity {
                let needed = selected.row_count
                    - selected
                        .records
                        .iter()
                        .filter(|record| record.contains_key(&c.column_name))
                        .count();
                if needed > n {
                    self.errors.push(format!(
                        "{name}.{} needs {needed} distinct values but has at most {n}.",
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
        if table.check_constraints.iter().any(|c| c.parsed.is_none()) {
            self.warnings.push(format!(
                "{name} has CHECK expressions that only the database can validate."
            ));
        }
    }

    pub fn add_reset(&mut self, inspection: ResetInspection, db: DatabaseType) {
        if let Some(error) = inspection.blocker {
            self.errors.push(error.to_string());
        }
        let mut total = 0_i64;
        for table in &mut self.tables {
            let count = inspection.row_counts[&table.name];
            total = total.saturating_add(count);
            table.delete_rows = Some(count);
        }
        self.total_delete_rows = Some(total);
        self.reset_method = Some(match db {
            DatabaseType::PostgreSQL => "TRUNCATE selected tables and restart identities",
            DatabaseType::SQLite => "DELETE children first and restart AUTOINCREMENT counters",
            DatabaseType::MySQL => "DELETE children first and keep AUTO_INCREMENT counters",
        });
    }

    pub fn write(&self, format: ReportFormat) -> Result<()> {
        let mut out = io::stdout().lock();
        match format {
            ReportFormat::Json => {
                serde_json::to_writer_pretty(&mut out, self)?;
                writeln!(out)?;
            }
            ReportFormat::Text => self.write_text(&mut out)?,
        }
        out.flush()?;
        if !self.errors.is_empty() {
            bail!(
                "Plan has {} blocking issue(s). No changes made.",
                self.errors.len()
            );
        }
        Ok(())
    }

    fn write_text(&self, out: &mut impl Write) -> Result<()> {
        if let (Some(count), Some(method)) = (self.total_delete_rows, self.reset_method) {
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
            if let Some(count) = table.delete_rows {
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
fn uniqueness(table: &Table, columns: &[String]) -> Uniqueness {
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
            }) if columns.contains(&column) => return Uniqueness::Full,
            Some(_) => result = Uniqueness::Partial,
        }
    }
    result
}
