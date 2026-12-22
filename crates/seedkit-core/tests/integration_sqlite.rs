use seedkit_core::graph::{cycle::break_cycles, dag::DependencyGraph, topo::topological_sort};
use seedkit_core::schema::{introspect::SchemaIntrospector, sqlite::SqliteIntrospector};
use sqlx::sqlite::SqlitePoolOptions;

#[tokio::test]
async fn null_guarded_date_order_reaches_sqlite() {
    use seedkit_core::generate::{engine, plan::GenerationPlan};
    use seedkit_core::schema::types::ParsedCheck;
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("staff.db").display()
    );
    let pool = SqlitePoolOptions::new().connect(&url).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE staff (
            hired_on DATE NOT NULL,
            left_on DATE,
            CHECK (left_on IS NULL OR hired_on < left_on)
        );",
    )
    .execute(&pool)
    .await
    .unwrap();
    let schema = SqliteIntrospector::new(pool.clone())
        .introspect()
        .await
        .unwrap();
    assert!(matches!(
        schema.tables["staff"].check_constraints[0].parsed,
        Some(ParsedCheck::ColumnLessThan { ref left, ref right, .. })
            if left == "hired_on" && right == "left_on"
    ));
    let plan = GenerationPlan::build(
        &schema,
        &seedkit_core::classify::rules::classify_schema(&schema),
        &["staff".to_string()],
        Vec::new(),
        200,
        &Default::default(),
        42,
        chrono::NaiveDate::from_ymd_opt(2026, 1, 1)
            .unwrap()
            .and_hms_opt(0, 0, 0),
        &Default::default(),
        None,
    );
    let data = engine::execute_plan(&plan, &schema, None).unwrap();
    // SQLite enforces the CHECK on every inserted row.
    seedkit_core::output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let ended: i64 = sqlx::query_scalar("SELECT COUNT(left_on) FROM staff")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(ended > 100, "{ended} end dates");
}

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

#[tokio::test]
async fn schema_files_and_live_databases_skip_the_same_internal_tables() {
    let pool = SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    // AUTOINCREMENT creates sqlite_sequence and ANALYZE creates sqlite_stat1.
    // `sqlitebackups` is an ordinary table whose name merely starts with
    // "sqlite", which SQLite allows.
    sqlx::raw_sql(
        "CREATE TABLE users (id INTEGER PRIMARY KEY AUTOINCREMENT, email TEXT);
         CREATE INDEX users_email ON users(email);
         CREATE TABLE sqlitebackups (id INTEGER PRIMARY KEY, taken_at TEXT);
         INSERT INTO users (email) VALUES ('a@example.com');
         ANALYZE;",
    )
    .execute(&pool)
    .await
    .unwrap();

    // What `sqlite3 app.db .schema` prints for these tables.
    let dump: Vec<(String,)> =
        sqlx::query_as("SELECT sql FROM sqlite_master WHERE type = 'table' ORDER BY name")
            .fetch_all(&pool)
            .await
            .unwrap();
    let dump = dump
        .into_iter()
        .map(|(sql,)| format!("{sql};\n"))
        .collect::<String>();
    assert!(dump.contains("sqlite_sequence") && dump.contains("sqlite_stat1"));

    let live = SqliteIntrospector::new(pool).introspect().await.unwrap();
    let file = seedkit_core::schema::ddl::parse_schema(
        &dump,
        seedkit_core::schema::types::DatabaseType::SQLite,
        "app",
        "main",
    )
    .unwrap();

    let mut live_tables: Vec<&str> = live.tables.keys().map(String::as_str).collect();
    let mut file_tables: Vec<&str> = file.tables.keys().map(String::as_str).collect();
    live_tables.sort_unstable();
    file_tables.sort_unstable();
    assert_eq!(live_tables, ["sqlitebackups", "users"]);
    assert_eq!(file_tables, live_tables);
}

#[tokio::test]
async fn virtual_tables_and_their_shadow_tables_are_not_seeded() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("fts.db").display());
    let pool = SqlitePoolOptions::new().connect(&url).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
         CREATE VIRTUAL TABLE notes_search USING fts5(body);
         CREATE VIRTUAL TABLE places USING rtree(id, min_x, max_x);",
    )
    .execute(&pool)
    .await
    .unwrap();
    let schema = SqliteIntrospector::new(pool).introspect().await.unwrap();
    // FTS5 and R-Tree keep their index in ordinary-looking tables such as
    // notes_search_data. Rows written there corrupt the index.
    assert_eq!(schema.tables.keys().collect::<Vec<_>>(), ["notes"]);
}
