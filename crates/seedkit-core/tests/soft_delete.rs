//! `deleted_at` is generated with `created_at` and `updated_at` as one
//! temporal group. Whether it is NULL must come from the column itself: never
//! for a NOT NULL column, and the column's null rate for a nullable one.

use std::collections::BTreeMap;

use seedkit_core::classify::rules::classify_schema;
use seedkit_core::config::SeedKitConfig;
use seedkit_core::generate::{engine::execute_plan, plan::GenerationPlan, value::Value};
use seedkit_core::schema::types::{
    Column, DataType, DatabaseSchema, DatabaseType, PrimaryKey, Table,
};

fn posts(deleted_at_nullable: bool) -> DatabaseSchema {
    let mut table = Table::new("posts".into());
    let mut id = Column::new("id".into(), DataType::Serial, "serial".into());
    id.nullable = false;
    id.is_auto_increment = true;
    table.columns.insert("id".into(), id);
    for (name, nullable) in [
        ("created_at", false),
        ("updated_at", false),
        ("deleted_at", deleted_at_nullable),
    ] {
        let mut column = Column::new(name.into(), DataType::TimestampTz, "timestamptz".into());
        column.nullable = nullable;
        table.columns.insert(name.into(), column);
    }
    table.primary_key = Some(PrimaryKey {
        columns: vec!["id".into()],
        name: None,
    });
    let mut schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "app".into());
    schema.tables.insert("posts".into(), table);
    schema
}

fn rows(schema: &DatabaseSchema, config: &str, count: usize) -> Vec<BTreeMap<String, Value>> {
    let config: SeedKitConfig = toml::from_str(config).unwrap();
    config.validate().unwrap();
    let plan = GenerationPlan::build(
        schema,
        &classify_schema(schema),
        &["posts".into()],
        vec![],
        count,
        &BTreeMap::new(),
        7,
        None,
        &config.columns,
        None,
    );
    execute_plan(&plan, schema, None).unwrap().tables["posts"]
        .iter()
        .map(|row| row.iter().map(|(k, v)| (k.clone(), v.clone())).collect())
        .collect()
}

fn timestamp(value: &Value) -> chrono::NaiveDateTime {
    match value {
        Value::Timestamp(t) => *t,
        other => panic!("expected a timestamp, got {other:?}"),
    }
}

#[test]
fn not_null_deleted_at_always_gets_a_timestamp_after_updated_at() {
    let schema = posts(false);
    for row in rows(&schema, "", 300) {
        let created = timestamp(&row["created_at"]);
        let updated = timestamp(&row["updated_at"]);
        let deleted = timestamp(&row["deleted_at"]);
        assert!(created <= updated && updated <= deleted, "{row:?}");
    }
}

#[test]
fn nullable_deleted_at_is_null_80_percent_of_the_time_by_default() {
    let schema = posts(true);
    let rows = rows(&schema, "", 500);
    let nulls = rows.iter().filter(|r| r["deleted_at"].is_null()).count();
    // 400 expected; the standard deviation is about 9.
    assert!((350..=450).contains(&nulls), "{nulls} of 500 NULL");
    for row in rows.iter().filter(|r| !r["deleted_at"].is_null()) {
        assert!(timestamp(&row["updated_at"]) <= timestamp(&row["deleted_at"]));
    }
}

#[test]
fn null_rate_controls_a_nullable_deleted_at() {
    let schema = posts(true);
    let none = rows(
        &schema,
        "[columns.\"posts.deleted_at\"]\nnull_rate = 0.0\n",
        200,
    );
    assert!(none.iter().all(|r| !r["deleted_at"].is_null()));

    let all = rows(
        &schema,
        "[columns.\"posts.deleted_at\"]\nnull_rate = 1.0\n",
        200,
    );
    assert!(all.iter().all(|r| r["deleted_at"].is_null()));
}
