use std::collections::HashSet;

use seedkit_core::classify::rules::classify_schema;
use seedkit_core::generate::{engine::execute_plan, plan::GenerationPlan, value::Value};
use seedkit_core::schema::types::{
    Column, DataType, DatabaseSchema, DatabaseType, PrimaryKey, Table, UniqueConstraint,
};

fn column(name: &str, data_type: DataType, raw: &str, max_length: Option<u32>) -> Column {
    let mut column = Column::new(name.into(), data_type, raw.into());
    column.nullable = false;
    column.max_length = max_length;
    column
}

/// The shape PostgreSQL and MySQL introspection report for bounded text columns.
fn bounded_users() -> DatabaseSchema {
    let mut users = Table::new("users".into());
    let mut id = column("id", DataType::Serial, "integer", None);
    id.is_auto_increment = true;
    for col in [
        id,
        column("username", DataType::VarChar, "character varying", Some(6)),
        column("state", DataType::Char, "character", Some(2)),
        column("email", DataType::VarChar, "character varying", Some(12)),
        column("bio", DataType::Text, "text", None),
    ] {
        users.columns.insert(col.name.clone(), col);
    }
    users.primary_key = Some(PrimaryKey {
        columns: vec!["id".into()],
        name: None,
    });
    users.unique_constraints.push(UniqueConstraint {
        predicate: None,
        name: Some("users_username_key".into()),
        columns: vec!["username".into()],
    });
    let mut schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "app".into());
    schema.tables.insert("users".into(), users);
    schema
}

#[test]
fn generated_text_fits_declared_column_lengths() {
    let schema = bounded_users();
    let plan = GenerationPlan::build(
        &schema,
        &classify_schema(&schema),
        &["users".into()],
        vec![],
        200,
        &Default::default(),
        42,
        None,
        &Default::default(),
        None,
    );
    let data = execute_plan(&plan, &schema, None).unwrap();
    let rows = &data.tables["users"];
    assert_eq!(rows.len(), 200);

    let mut usernames = HashSet::new();
    let mut long_bio = false;
    for row in rows {
        for (name, limit) in [("username", 6), ("state", 2), ("email", 12)] {
            let Value::String(text) = &row[name] else {
                panic!("{name} should be text: {:?}", row[name]);
            };
            assert!(
                text.chars().count() <= limit,
                "{name} {text:?} exceeds {limit} characters"
            );
        }
        assert!(usernames.insert(row["username"].to_string()));
        if let Value::String(bio) = &row["bio"] {
            long_bio |= bio.chars().count() > 12;
        }
    }
    assert!(long_bio, "unbounded columns keep their full values");
}
