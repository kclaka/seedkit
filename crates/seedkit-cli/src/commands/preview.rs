use anyhow::Result;
use comfy_table::Table as ComfyTable;

use crate::args::PreviewArgs;
use seedkit_core::generate::engine;

pub async fn run(args: &PreviewArgs) -> Result<()> {
    let prepared = super::generate::prepare(&args.options).await?;
    let data = engine::execute_plan(&prepared.plan, &prepared.schema, None)?;
    let limit = args.limit.or(args.options.rows).unwrap_or(5);

    for (table_name, rows) in &data.tables {
        if rows.is_empty() {
            continue;
        }

        println!("━━━ {} ({} rows) ━━━", table_name, rows.len());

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
