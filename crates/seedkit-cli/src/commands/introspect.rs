use anyhow::Result;
use comfy_table::{Cell, Table as ComfyTable};

use seedkit_core::classify::rules::classify_schema;

use crate::args::IntrospectArgs;

pub async fn run(args: &IntrospectArgs) -> Result<()> {
    let schema = super::database::introspect_configured(
        args.db.as_deref(),
        args.schema.as_deref(),
        &args.schema_file,
    )
    .await?;

    let classifications = classify_schema(&schema);

    match args.format {
        crate::args::IntrospectFormat::Json => {
            let json = serde_json::to_string_pretty(&schema)?;
            println!("{}", json);
        }
        crate::args::IntrospectFormat::Table => {
            println!(
                "Database: {} ({})",
                schema.database_name, schema.database_type
            );
            println!(
                "Tables: {}  Columns: {}  Foreign Keys: {}",
                schema.table_count(),
                schema.column_count(),
                schema.foreign_key_count()
            );

            if !schema.enums.is_empty() {
                println!("Enums: {}", schema.enums.len());
            }
            println!();

            for (table_name, table) in &schema.tables {
                println!("━━━ {} ━━━", table_name);

                let mut t = ComfyTable::new();
                t.set_header(vec!["Column", "Type", "Nullable", "PK", "FK", "Semantic"]);

                let pk_columns: Vec<&str> = table
                    .primary_key
                    .as_ref()
                    .map(|pk| pk.columns.iter().map(|s| s.as_str()).collect())
                    .unwrap_or_default();

                for (col_name, column) in &table.columns {
                    let is_pk = pk_columns.contains(&col_name.as_str());
                    let fk_target = table.foreign_keys.iter().find_map(|fk| {
                        if fk.source_columns.contains(col_name) {
                            Some(format!("→ {}", fk.target_name()))
                        } else {
                            None
                        }
                    });

                    let semantic = classifications
                        .get(&(table_name.clone(), col_name.clone()))
                        .map(|st| format!("{}", st))
                        .unwrap_or_default();

                    t.add_row(vec![
                        Cell::new(col_name),
                        Cell::new(column.data_type.to_string()),
                        Cell::new(if column.nullable { "YES" } else { "NO" }),
                        Cell::new(if is_pk { "PK" } else { "" }),
                        Cell::new(fk_target.as_deref().unwrap_or("")),
                        Cell::new(&semantic),
                    ]);
                }

                println!("{}", t);
                println!();
            }
        }
    }

    Ok(())
}
