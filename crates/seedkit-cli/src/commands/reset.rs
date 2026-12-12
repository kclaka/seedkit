//! `seedkit reset`: empty the generated tables and reseed them.

use std::io::{IsTerminal, Write};

use anyhow::{bail, Result};

use seedkit_core::generate::engine;
use seedkit_core::output;
use seedkit_core::schema::types::DatabaseSchema;

use super::generate::{self, Prepared};
use super::plan::Report;
use crate::args::{ReportFormat, ResetArgs};

pub async fn run(args: &ResetArgs) -> Result<()> {
    if args.options.schema_file.schema_file.is_some() {
        return Err(super::database::needs_database("seedkit reset"));
    }
    let prepared = if args.dry_run {
        generate::prepare_report(&args.options).await?
    } else {
        generate::prepare(&args.options).await?
    };
    let tables: Vec<String> = prepared
        .plan
        .table_plans
        .iter()
        .map(|t| t.table_name.clone())
        .collect();
    if tables.is_empty() {
        bail!("No tables to reset.");
    }
    let scope = validate_selection(&prepared, &tables);
    if args.dry_run {
        let mut report = Report::new(&prepared);
        if let Err(error) = scope {
            report.errors.push(error.to_string());
        }
        let inspection =
            output::direct::inspect_reset(prepared.introspected(), prepared.db_url(), &tables)
                .await?;
        report.add_reset(inspection, prepared.schema.database_type);
        return report.write(args.format.unwrap_or(ReportFormat::Text));
    }
    scope?;
    confirm(&tables, args.yes)?;

    let data = engine::execute_plan(&prepared.plan, &prepared.schema, None)?;
    let rows: usize = data.tables.values().map(Vec::len).sum();
    output::direct::replace_direct(
        &data,
        &prepared.schema,
        prepared.db_url(),
        &tables,
        prepared.plan.sequence_offset,
        None,
    )
    .await?;
    eprintln!("✓ Reset {} tables with {rows} rows", tables.len());
    prepared.write_lock()
}

fn validate_selection(prepared: &Prepared, tables: &[String]) -> Result<()> {
    refuse_outside_references(prepared.introspected(), tables)?;
    // Existing parent keys were read before the reset. Reusing their numeric
    // IDs after deletion could link children to unrelated replacement rows.
    for name in tables {
        for fk in prepared.introspected().tables[name].local_foreign_keys() {
            if tables.contains(&fk.referenced_table)
                && !prepared.schema.tables[name]
                    .local_foreign_keys()
                    .any(|kept| kept.source_columns == fk.source_columns)
            {
                bail!("Cannot reset {} because {name}.{} uses its existing rows. Exclude {} from the reset or remove the existing_parents entry.",
                    fk.referenced_table, fk.source_columns.join(", "), fk.referenced_table);
            }
        }
    }
    Ok(())
}

/// Deleting rows that a table outside the reset references would fail, or
/// worse, cascade into that table. Stop before touching anything.
fn refuse_outside_references(schema: &DatabaseSchema, tables: &[String]) -> Result<()> {
    let mut references = Vec::new();
    for (name, table) in &schema.tables {
        if tables.contains(name) {
            continue;
        }
        for fk in table.local_foreign_keys() {
            if tables.contains(&fk.referenced_table) {
                references.push(format!(
                    "{name}.{} references {}",
                    fk.source_columns.join(", "),
                    fk.referenced_table
                ));
            }
        }
    }
    if !references.is_empty() {
        bail!(
            "seedkit reset would delete rows that tables outside the reset reference:\n  {}\n\
             Include those tables in the reset, or exclude the tables they reference.",
            references.join("\n  ")
        );
    }
    Ok(())
}

fn confirm(tables: &[String], yes: bool) -> Result<()> {
    if yes {
        return Ok(());
    }
    let list = tables.join(", ");
    if !std::io::stdin().is_terminal() {
        bail!(
            "seedkit reset deletes every row in {} tables ({list}) before reseeding them. \
             Pass --yes to confirm.",
            tables.len()
        );
    }
    eprint!(
        "This deletes every row in {} tables and reseeds them:\n  {list}\nContinue? [y/N] ",
        tables.len()
    );
    std::io::stderr().flush()?;
    let mut answer = String::new();
    std::io::stdin().read_line(&mut answer)?;
    if matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
        Ok(())
    } else {
        bail!("Reset cancelled.")
    }
}
