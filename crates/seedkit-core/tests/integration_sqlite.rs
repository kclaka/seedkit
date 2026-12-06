use seedkit_core::graph::{cycle::break_cycles, dag::DependencyGraph, topo::topological_sort};
use seedkit_core::schema::{introspect::SchemaIntrospector, sqlite::SqliteIntrospector};
use sqlx::sqlite::SqlitePoolOptions;

#[tokio::test]
async fn multiple_self_references_leave_other_dependencies_intact() {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE entity (id INTEGER PRIMARY KEY);
         CREATE TABLE location (
             id INTEGER PRIMARY KEY,
             parent INTEGER REFERENCES location(id),
             entity_id INTEGER REFERENCES entity(id)
         );
         CREATE TABLE unit (
             id INTEGER PRIMARY KEY,
             unit INTEGER REFERENCES unit(id),
             alternate INTEGER REFERENCES unit(id)
         );",
    )
    .execute(&pool)
    .await
    .unwrap();
    let schema = SqliteIntrospector::new(pool).introspect().await.unwrap();

    for hints in [vec![], vec!["unit.unit".to_string()]] {
        let mut graph = DependencyGraph::from_schema(&schema);
        let deferred = break_cycles(&mut graph, &hints).unwrap();
        let order = topological_sort(&graph).unwrap().tables;
        let mut columns: Vec<_> = deferred
            .iter()
            .map(|edge| {
                assert_eq!(edge.source_table, edge.target_table);
                assert_eq!(edge.target_columns, ["id"]);
                (edge.source_table.as_str(), edge.source_columns[0].as_str())
            })
            .collect();
        columns.sort_unstable();
        assert_eq!(
            columns,
            [
                ("location", "parent"),
                ("unit", "alternate"),
                ("unit", "unit")
            ]
        );
        assert_eq!(graph.edge_count(), 1);
        let entity = order.iter().position(|table| table == "entity").unwrap();
        let location = order.iter().position(|table| table == "location").unwrap();
        assert!(entity < location);
    }
}

#[tokio::test]
async fn quoted_names_and_expression_indexes_introspect() {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::raw_sql(
        r#"CREATE TABLE "odd""name" (
             id INTEGER PRIMARY KEY,
             email TEXT NOT NULL,
             code TEXT UNIQUE,
             parent_id INTEGER REFERENCES "odd""name"(id)
         );
         CREATE UNIQUE INDEX "lower""email" ON "odd""name" (lower(email));"#,
    )
    .execute(&pool)
    .await
    .unwrap();
    let schema = SqliteIntrospector::new(pool).introspect().await.unwrap();
    let table = &schema.tables["odd\"name"];
    assert_eq!(table.foreign_keys.len(), 1);
    assert_eq!(table.foreign_keys[0].source_columns, ["parent_id"]);
    // The expression index has no column to keep distinct.
    let unique: Vec<_> = table
        .unique_constraints
        .iter()
        .map(|u| u.columns.clone())
        .collect();
    assert_eq!(unique, [vec!["code".to_string()]]);
}

#[tokio::test]
async fn schema_files_match_live_sqlite_introspection() {
    let ddl =
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE, name VARCHAR(40));
        CREATE TABLE posts (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            author_id INTEGER NOT NULL REFERENCES users(id),
            editor INTEGER REFERENCES users,
            status TEXT NOT NULL CHECK (status IN ('draft', 'live')),
            UNIQUE (author_id, status)
        );
        CREATE TABLE tags (post_id INTEGER, label TEXT, PRIMARY KEY (post_id, label));";
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::raw_sql(ddl).execute(&pool).await.unwrap();
    let live = SqliteIntrospector::new(pool).introspect().await.unwrap();
    let parsed = seedkit_core::schema::ddl::parse_schema(
        ddl,
        seedkit_core::schema::types::DatabaseType::SQLite,
        "sqlite",
        "public",
    )
    .unwrap();
    let shape = |schema: &seedkit_core::schema::types::DatabaseSchema| {
        let mut lines = Vec::new();
        for (table_name, table) in &schema.tables {
            for (column_name, c) in &table.columns {
                lines.push(format!(
                    "{table_name}.{column_name}: {:?} {} nullable={} auto={} pos={}",
                    c.data_type, c.raw_type, c.nullable, c.is_auto_increment, c.ordinal_position
                ));
            }
            lines.push(format!(
                "{table_name} pk {:?}",
                table.primary_key.as_ref().map(|p| &p.columns)
            ));
            let mut keys: Vec<String> = table
                .foreign_keys
                .iter()
                .map(|fk| {
                    format!(
                        "fk {:?}->{}{:?}",
                        fk.source_columns, fk.referenced_table, fk.referenced_columns
                    )
                })
                .chain(
                    table
                        .unique_constraints
                        .iter()
                        .map(|u| format!("unique {:?}", u.columns)),
                )
                .collect();
            keys.sort();
            lines.extend(keys.into_iter().map(|k| format!("{table_name} {k}")));
            let lists = table
                .check_constraints
                .iter()
                .filter(|c| {
                    matches!(
                        c.parsed,
                        Some(seedkit_core::schema::types::ParsedCheck::InValues { .. })
                    )
                })
                .count();
            lines.push(format!("{table_name} in-lists {lists}"));
        }
        lines
    };
    assert_eq!(shape(&parsed), shape(&live));
}
