use anyhow::Result;
use comfy_table::Table as ComfyTable;

use crate::args::PreviewArgs;
use seedkit_core::generate::engine;

// Keep ordinary previews identical to generation, including their parent key
// pools. Larger plans only materialize a bounded sample of each table.
const MAX_PREVIEW_ROWS: usize = 1_000;

pub async fn run(args: &PreviewArgs) -> Result<()> {
    let mut prepared = super::generate::prepare(&args.options).await?;
    let mut counts = std::collections::HashMap::new();
    for table in &mut prepared.plan.table_plans {
        if let Some(message) = table.sampled_count_warning() {
            eprintln!("Warning: {message}");
        }
        counts.insert(table.table_name.clone(), table.row_count);
        table.row_count = table.row_count.min(MAX_PREVIEW_ROWS);
    }
    if counts.values().any(|&count| count > MAX_PREVIEW_ROWS) {
        eprintln!("Preview samples at most {MAX_PREVIEW_ROWS} rows per table. Headings show the full planned counts.");
    }
    let data = engine::execute_plan(&prepared.plan, &prepared.schema, None)?;
    let limit = args.limit.or(args.options.rows).unwrap_or(5);

    for (table_name, rows) in &data.tables {
        if rows.is_empty() {
            continue;
        }

        println!("━━━ {} ({} rows) ━━━", table_name, counts[table_name]);

        let columns: Vec<&String> = rows[0].keys().collect();

        let mut t = ComfyTable::new();
        t.set_header(columns.iter().map(|c| c.as_str()).collect::<Vec<_>>());

        for row in rows.iter().take(limit) {
            let values: Vec<String> = columns
                .iter()
                .map(|col| {
                    row.get(*col)
                        .map(|v| {
                            let s = format!("{}", v);
                            if s.chars().count() > 40 {
                                format!("{}...", s.chars().take(37).collect::<String>())
                            } else {
                                s
                            }
                        })
                        .unwrap_or_else(|| "NULL".to_string())
                })
                .collect();
            t.add_row(values);
        }

        println!("{}\n", t);
    }

    Ok(())
}
