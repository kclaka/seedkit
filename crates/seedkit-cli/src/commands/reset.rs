//! `seedkit reset`: empty the generated tables and reseed them.

use std::io::{IsTerminal, Write};

use anyhow::{bail, Result};

use seedkit_core::generate::engine;
use seedkit_core::output;

use super::generate::{self, Prepared};
use super::plan::Report;
use crate::args::{ReportFormat, ResetArgs};

pub async fn run(args: &ResetArgs) -> Result<()> {
    if args.dry_run {
        return Report::write(
            dry_run(args).await,
            args.format.unwrap_or(ReportFormat::Text),
        );
    }
    let (prepared, tables) = prepare(args).await?;
    output::direct::refuse_outside_references(prepared.introspected(), &tables)?;
    validate_existing_parents(&prepared, &tables)?;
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

async fn prepare(args: &ResetArgs) -> Result<(Prepared, Vec<String>)> {
    if args.options.source.schema_file.is_some() || args.options.source.from.is_some() {
        return Err(super::database::needs_database("seedkit reset"));
    }
    let prepared = if args.dry_run {
        generate::prepare_report(&args.options).await?
    } else {
        generate::prepare(&args.options).await?
    };
    if prepared.db_url().is_empty() {
        return Err(super::database::needs_database("seedkit reset"));
    }
    let tables: Vec<String> = prepared
        .plan
        .table_plans
        .iter()
        .map(|t| t.table_name.clone())
        .collect();
    if tables.is_empty() {
        bail!("No tables to reset.");
    }
    Ok((prepared, tables))
}

async fn dry_run(args: &ResetArgs) -> Result<Report> {
    let (prepared, tables) = prepare(args).await?;
    let inspection =
        output::direct::inspect_reset(prepared.introspected(), prepared.db_url(), &tables).await?;
    let mut report = Report::new(&prepared, Some(inspection));
    if let Err(error) = validate_existing_parents(&prepared, &tables) {
        report.errors.push(error.to_string());
    }
    Ok(report)
}

fn validate_existing_parents(prepared: &Prepared, tables: &[String]) -> Result<()> {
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
