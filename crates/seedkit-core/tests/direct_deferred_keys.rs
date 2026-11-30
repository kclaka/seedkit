use indexmap::IndexMap;
use seedkit_core::generate::engine::{DeferredUpdate, GeneratedData};
use seedkit_core::generate::value::Value;
use seedkit_core::output::direct::insert_direct;
use seedkit_core::schema::types::{
    Column, DataType, DatabaseSchema, DatabaseType, PrimaryKey, Table,
};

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

    let mut schema = DatabaseSchema::new(db_type, "test".to_owned());
    let mut table = Table::new(name.clone());
    let mut id = Column::new("id".into(), DataType::Integer, "integer".into());
    id.is_auto_increment = true;
    table.columns.insert("id".into(), id);
    table.primary_key = Some(PrimaryKey {
        name: None,
        columns: vec!["id".into()],
    });
    schema.tables.insert(name.clone(), table);
    let row = IndexMap::from([("parent_id".into(), Value::Null)]);
    let data = GeneratedData {
        tables: IndexMap::from([(name.clone(), vec![row; 2])]),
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

    let result = insert_direct(&data, &schema, url, None).await;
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
    sqlx::query(&format!("DROP TABLE {name}"))
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        matches!(
            result,
            Err(seedkit_core::error::SeedKitError::DeferredUpdateTarget { .. })
        ),
        "{result:?}"
    );
    assert_eq!(rows.len(), 2);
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
