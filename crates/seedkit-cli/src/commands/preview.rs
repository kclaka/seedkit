use anyhow::Result;
use comfy_table::Table as ComfyTable;

use seedkit_core::classify::rules::classify_schema;
use seedkit_core::generate::engine;
use seedkit_core::generate::plan::GenerationPlan;
use seedkit_core::graph::cycle::break_cycles;
use seedkit_core::graph::dag::DependencyGraph;
use seedkit_core::graph::topo::topological_sort;

use crate::args::PreviewArgs;

pub async fn run(args: &PreviewArgs) -> Result<()> {
    let schema =
        super::database::introspect_configured(args.db.as_deref(), args.schema.as_deref()).await?;

    let classifications = classify_schema(&schema);

    let mut dep_graph = DependencyGraph::from_schema(&schema);
    let deferred = break_cycles(&mut dep_graph, &[])?;
    let insertion_order = topological_sort(&dep_graph)?;

    let seed = 42u64; // Fixed seed for preview
    let plan = GenerationPlan::build(
        &schema,
        &classifications,
        &insertion_order.tables,
        deferred,
        args.rows,
        &std::collections::BTreeMap::new(),
        seed,
        None,
        &std::collections::BTreeMap::new(),
        None,
    );

    let data = engine::execute_plan(&plan, &schema, None)?;

    for (table_name, rows) in &data.tables {
        if rows.is_empty() {
            continue;
        }

        println!("━━━ {} ({} rows) ━━━", table_name, rows.len());

        let columns: Vec<&String> = rows[0].keys().collect();

        let mut t = ComfyTable::new();
        t.set_header(columns.iter().map(|c| c.as_str()).collect::<Vec<_>>());

        for row in rows {
            let values: Vec<String> = columns
                .iter()
                .map(|col| {
                    row.get(*col)
                        .map(|v| {
                            let s = format!("{}", v);
                            if s.len() > 40 {
                                format!("{}...", &s[..37])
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
