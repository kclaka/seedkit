use indexmap::IndexMap;
use seedkit_core::generate::{engine::GeneratedData, value::Value};
use seedkit_core::output::sql::{write_postgres_copy, write_sql};
use seedkit_core::schema::types::{DatabaseSchema, DatabaseType};

fn data(parent: &str, child: &str) -> GeneratedData {
    GeneratedData {
        tables: IndexMap::from([
            ("empty_batch".into(), vec![]),
            (parent.into(), vec![IndexMap::new(); 103]),
            (
                child.into(),
                vec![IndexMap::from([("parent_id".into(), Value::Int(103))])],
            ),
        ]),
        deferred_updates: vec![],
    }
}

async fn import_sql(url: &str, db_type: DatabaseType, pk: &str) {
    use sqlx::Connection;
    sqlx::any::install_default_drivers();
    let mut conn = sqlx::AnyConnection::connect(url).await.unwrap();
    let suffix = uuid::Uuid::new_v4().simple();
    let parent = format!("sk_defaults_{suffix}");
    let child = format!("sk_children_{suffix}");
    sqlx::query(&format!("CREATE TABLE {parent} (id {pk})"))
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(&format!(
        "CREATE TABLE {child} (parent_id INTEGER NOT NULL REFERENCES {parent}(id))"
    ))
    .execute(&mut conn)
    .await
    .unwrap();
    let mut sql = Vec::new();
    write_sql(
        &mut sql,
        &data(&parent, &child),
        &DatabaseSchema::new(db_type, "test".into()),
    )
    .unwrap();
    let sql = String::from_utf8(sql).unwrap();
    assert!(!sql.contains("empty_batch"));
    // Each driver executes the same exported statements on one connection,
    // over the text protocol a SQL client uses. MySQL cannot prepare
    // transaction statements such as START TRANSACTION.
    let script = sql
        .lines()
        .filter(|line| !line.starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    for stmt in script.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        sqlx::raw_sql(stmt).execute(&mut conn).await.unwrap();
    }
    let parents = sqlx::query(&format!("SELECT id FROM {parent}"))
        .fetch_all(&mut conn)
        .await
        .unwrap();
    let linked = sqlx::query(&format!(
        "SELECT id FROM {parent} JOIN {child} ON id = parent_id"
    ))
    .fetch_all(&mut conn)
    .await
    .unwrap();
    sqlx::query(&format!("DROP TABLE {child}"))
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query(&format!("DROP TABLE {parent}"))
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(parents.len(), 103);
    assert_eq!(linked.len(), 1);
}

#[tokio::test]
async fn sqlite_imports_default_rows_and_references() {
    import_sql(
        "sqlite::memory:",
        DatabaseType::SQLite,
        "INTEGER PRIMARY KEY",
    )
    .await;
}

#[tokio::test]
async fn postgres_imports_default_rows_and_references() {
    if let Ok(url) = std::env::var("TEST_POSTGRES_URL") {
        import_sql(&url, DatabaseType::PostgreSQL, "SERIAL PRIMARY KEY").await;
    }
}

#[tokio::test]
async fn mysql_imports_default_rows_and_references() {
    if let Ok(url) = std::env::var("TEST_MYSQL_URL") {
        import_sql(
            &url,
            DatabaseType::MySQL,
            "INTEGER AUTO_INCREMENT PRIMARY KEY",
        )
        .await;
    }
}

#[test]
fn copy_preserves_default_rows_before_bulk_child_data() {
    let schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "test".into());
    let mut output = Vec::new();
    write_postgres_copy(&mut output, &data("roles", "members"), &schema).unwrap();
    let sql = String::from_utf8(output).unwrap();
    let (parents, children) = sql.split_once("COPY \"members\"").unwrap();
    assert_eq!(
        parents
            .matches("INSERT INTO \"roles\" DEFAULT VALUES;")
            .count(),
        103
    );
    assert!(!parents.contains("COPY \"roles\""));
    assert!(children.contains("FROM stdin;\n103\n\\."));
}

#[test]
fn mixed_default_and_explicit_rows_keep_their_order() {
    let tables = IndexMap::from([(
        "roles".into(),
        vec![
            IndexMap::new(),
            IndexMap::from([("id".into(), Value::Int(8))]),
            IndexMap::new(),
        ],
    )]);
    let data = GeneratedData {
        tables,
        deferred_updates: vec![],
    };
    let mut out = Vec::new();
    write_sql(
        &mut out,
        &data,
        &DatabaseSchema::new(DatabaseType::MySQL, "test".into()),
    )
    .unwrap();
    let sql = String::from_utf8(out).unwrap();
    let (before, after) = sql.split_once("(8);").unwrap();
    let default = "INSERT INTO `roles` () VALUES ();";
    assert_eq!(before.matches(default).count(), 1);
    assert_eq!(after.matches(default).count(), 1);
}
