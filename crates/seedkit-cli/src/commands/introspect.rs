use anyhow::Result;
use comfy_table::{Cell, Table as ComfyTable};

use seedkit_core::classify::rules::{classify_schema, classify_schema_for_version};

use crate::args::IntrospectArgs;

pub async fn run(args: &IntrospectArgs) -> Result<()> {
    let super::database::Resolved { schema, prisma, .. } = super::database::introspect_configured(
        args.db.as_deref(),
        args.schema.as_deref(),
        &args.source,
    )
    .await?;

    let lock = args
        .from_lock
        .then(|| super::generate::read_verified_lock(&schema, false))
        .transpose()?;

    match args.format {
        crate::args::IntrospectFormat::Json => {
            let json = serde_json::to_string_pretty(&schema)?;
            println!("{}", json);
        }
        crate::args::IntrospectFormat::Table => {
            let mut hints = std::collections::BTreeMap::new();
            if let Some(models) = &prisma {
                models.apply_defaults(&schema, &mut hints);
                models.print_recipes();
            }
            let classifications = if let Some(lock) = &lock {
                let rules = classify_schema_for_version(&schema, lock.generator_version);
                super::generate::restore_ai_from_lock(&rules, lock).0
            } else {
                classify_schema(&schema)
            };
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

                    let key = format!("{table_name}.{col_name}");
                    let semantic = lock
                        .as_ref()
                        .and_then(|lock| lock.config.column_overrides.as_ref())
                        .and_then(|overrides| overrides.get(&key))
                        .and_then(|saved| saved.semantic)
                        .or_else(|| hints.get(&key).and_then(|hint| hint.semantic))
                        .or_else(|| {
                            classifications
                                .get(&(table_name.clone(), col_name.clone()))
                                .copied()
                        })
                        .map(|st| st.to_string())
                        .unwrap_or_default();

                    t.add_row(vec![
                        Cell::new(col_name),
                        Cell::new(column.data_type.to_string()),
                        Cell::new(if column.nullable { "YES" } else { "NO" }),
                        Cell::new(if is_pk { "PK" } else { "" }),
                        Cell::new(fk_target.as_deref().unwrap_or("")),
                        Cell::new(column.client_id.map_or(semantic, |id| format!("{id:?}"))),
                    ]);
                }

                println!("{}", t);
                println!();
            }
        }
    }

    Ok(())
}
