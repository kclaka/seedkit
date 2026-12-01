use indexmap::IndexMap;
use seedkit_core::generate::engine::{DeferredUpdate, GeneratedData};
use seedkit_core::generate::value::Value;
use seedkit_core::output::direct::insert_direct;
use seedkit_core::schema::types::{
    Column, DataType, DatabaseSchema, DatabaseType, ForeignKey, ForeignKeyAction, PrimaryKey, Table,
};

fn reference(column: &str, target: &str) -> ForeignKey {
    ForeignKey {
        name: None,
        source_columns: vec![column.into()],
        referenced_schema: None,
        referenced_table: target.into(),
        referenced_columns: vec!["id".into()],
        on_delete: ForeignKeyAction::NoAction,
        on_update: ForeignKeyAction::NoAction,
        is_deferrable: false,
    }
}

async fn check_direct_updates(url: &str, db_type: DatabaseType, id_definition: &str) {
    sqlx::any::install_default_drivers();
    let pool = sqlx::AnyPool::connect(url).await.unwrap();
    let name = format!("seedkit_deferred_{}", uuid::Uuid::new_v4().simple());
    let ddl = format!(
        "CREATE TABLE {name} (
            id {id_definition},
            parent_id INTEGER,
            FOREIGN KEY (parent_id) REFERENCES {name}(id)
        )"
    );
    sqlx::query(&ddl).execute(&pool).await.unwrap();

    let child = format!("{name}_child");
    sqlx::query(&format!("CREATE TABLE {child} (parent_id INTEGER NOT NULL, FOREIGN KEY (parent_id) REFERENCES {name}(id))"))
        .execute(&pool).await.unwrap();

    let mut schema = DatabaseSchema::new(db_type, "test".to_owned());
    let mut table = Table::new(name.clone());
    let mut id = Column::new("id".into(), DataType::Integer, "integer".into());
    id.is_auto_increment = true;
    table.columns.insert("id".into(), id);
    table.primary_key = Some(PrimaryKey {
        name: None,
        columns: vec!["id".into()],
    });
    table.foreign_keys.push(reference("parent_id", &name));
    schema.tables.insert(name.clone(), table);
    let mut child_table = Table::new(child.clone());
    child_table.foreign_keys.push(reference("parent_id", &name));
    schema.tables.insert(child.clone(), child_table);
    let row = IndexMap::from([("parent_id".into(), Value::Null)]);
    let data = GeneratedData {
        tables: IndexMap::from([
            (name.clone(), vec![row; 2]),
            (
                child.clone(),
                vec![IndexMap::from([("parent_id".into(), Value::Int(2))])],
            ),
        ]),
        deferred_updates: (0..2)
            .map(|row_index| DeferredUpdate {
                table_name: name.clone(),
                row_index,
                column_name: "parent_id".into(),
                value: Value::Int(row_index as i64 + 1),
            })
            .collect(),
    };
    insert_direct(&data, &schema, url, None).await.unwrap();
    let linked = sqlx::query(&format!("SELECT id FROM {name} WHERE id = parent_id"))
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(linked.len(), 2);
    sqlx::query(&format!("UPDATE {name} SET parent_id = NULL"))
        .execute(&pool)
        .await
        .unwrap();

    insert_direct(&data, &schema, url, None).await.unwrap();
    let second_child = sqlx::query(&format!(
        "SELECT parent_id FROM {child} WHERE parent_id = 4"
    ))
    .fetch_all(&pool)
    .await
    .unwrap();
    let new_links = sqlx::query(&format!(
        "SELECT id FROM {name} WHERE id > 2 AND id = parent_id"
    ))
    .fetch_all(&pool)
    .await
    .unwrap();
    let rows = sqlx::query(&format!("SELECT id FROM {name}"))
        .fetch_all(&pool)
        .await
        .unwrap();
    let original = sqlx::query(&format!(
        "SELECT id FROM {name} WHERE id IN (1, 2) AND parent_id IS NULL"
    ))
    .fetch_all(&pool)
    .await
    .unwrap();
    sqlx::query(&format!("DROP TABLE {child}"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(&format!("DROP TABLE {name}"))
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(second_child.len(), 1);
    assert_eq!(new_links.len(), 2);
    assert_eq!(rows.len(), 4);
    assert_eq!(original.len(), 2);
}

#[tokio::test]
async fn sqlite_preserves_existing_rows() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let url = format!("sqlite://{}", file.path().display());
    check_direct_updates(
        &url,
        DatabaseType::SQLite,
        "INTEGER PRIMARY KEY AUTOINCREMENT",
    )
    .await;
}

#[tokio::test]
async fn postgres_preserves_existing_rows() {
    if let Ok(url) = std::env::var("TEST_POSTGRES_URL") {
        check_direct_updates(&url, DatabaseType::PostgreSQL, "SERIAL PRIMARY KEY").await;
    }
}

#[tokio::test]
async fn mysql_preserves_existing_rows() {
    if let Ok(url) = std::env::var("TEST_MYSQL_URL") {
        check_direct_updates(
            &url,
            DatabaseType::MySQL,
            "INTEGER AUTO_INCREMENT PRIMARY KEY",
        )
        .await;
    }
}

#[tokio::test]
async fn sqlite_resolves_nonconsecutive_keys_and_rolls_back_unknown_references() {
    use seedkit_core::output::direct::insert_direct_with_offset;
    use seedkit_core::schema::{introspect::SchemaIntrospector, sqlite::SqliteIntrospector};
    let file = tempfile::NamedTempFile::new().unwrap();
    let url = format!("sqlite://{}", file.path().display());
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE parents (id INTEGER PRIMARY KEY);
        CREATE TABLE children (owner INTEGER NOT NULL REFERENCES parents);
        INSERT INTO parents VALUES (40);
        CREATE TRIGGER gap AFTER INSERT ON parents BEGIN
            INSERT INTO parents VALUES (NEW.id + 1);
        END;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let schema = SqliteIntrospector::new(pool.clone())
        .introspect()
        .await
        .unwrap();
    let mut data = GeneratedData {
        tables: IndexMap::from([
            ("parents".into(), vec![IndexMap::new(); 2]),
            (
                "children".into(),
                vec![
                    IndexMap::from([("owner".into(), Value::Int(11))]),
                    IndexMap::from([("owner".into(), Value::Int(12))]),
                ],
            ),
        ]),
        deferred_updates: Vec::new(),
    };
    insert_direct_with_offset(&data, &schema, &url, 10, None)
        .await
        .unwrap();
    let owners: Vec<i64> = sqlx::query_scalar("SELECT owner FROM children ORDER BY rowid")
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(owners, [41, 43]);
    // ID 40 exists in the database but was never generated in this batch.
    data.tables["children"][0].insert("owner".into(), Value::Int(40));
    let err = insert_direct_with_offset(&data, &schema, &url, 10, None)
        .await
        .unwrap_err();
    assert!(err.to_string().contains("No inserted key"));
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM parents")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 5);
}

#[tokio::test]
async fn shared_primary_keys_follow_the_new_parent_through_three_tables() {
    use seedkit_core::classify::rules::classify_schema;
    use seedkit_core::generate::{engine::execute_plan, plan::GenerationPlan};
    use seedkit_core::schema::{introspect::SchemaIntrospector, sqlite::SqliteIntrospector};
    let file = tempfile::NamedTempFile::new().unwrap();
    let url = format!("sqlite://{}", file.path().display());
    let pool = sqlx::SqlitePool::connect(&url).await.unwrap();
    sqlx::raw_sql(
        "CREATE TABLE people (id INTEGER PRIMARY KEY);
        CREATE TABLE profiles (id INTEGER PRIMARY KEY REFERENCES people);
        CREATE TABLE notes (profile_id INTEGER NOT NULL REFERENCES profiles);
        INSERT INTO people VALUES (1), (2), (25);
        INSERT INTO profiles VALUES (1);",
    )
    .execute(&pool)
    .await
    .unwrap();
    let schema = SqliteIntrospector::new(pool.clone())
        .introspect()
        .await
        .unwrap();
    let tables = ["people".into(), "profiles".into(), "notes".into()];
    let plan = GenerationPlan::build(
        &schema,
        &classify_schema(&schema),
        &tables,
        vec![],
        8,
        &Default::default(),
        42,
        None,
        &Default::default(),
        None,
    );
    let data = execute_plan(&plan, &schema, None).unwrap();
    insert_direct(&data, &schema, &url, None).await.unwrap();
    let profiles: Vec<i64> =
        sqlx::query_scalar("SELECT id FROM profiles WHERE id <> 1 ORDER BY id")
            .fetch_all(&pool)
            .await
            .unwrap();
    assert_eq!(profiles, (26..=33).collect::<Vec<_>>());
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM notes JOIN profiles ON profiles.id = notes.profile_id JOIN people ON people.id = profiles.id WHERE people.id > 25")
        .fetch_one(&pool).await.unwrap();
    assert_eq!(count, 8);
}
