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
