use std::collections::{BTreeMap, HashSet};

use seedkit_core::classify::rules::classify_schema;
use seedkit_core::classify::semantic::SemanticType;
use seedkit_core::config::SeedKitConfig;
use seedkit_core::generate::{engine::execute_plan, plan::GenerationPlan, value::Value};
use seedkit_core::schema::types::{
    Column, DataType, DatabaseSchema, DatabaseType, PrimaryKey, Table, UniqueConstraint,
};

fn column(name: &str, data_type: DataType, nullable: bool) -> Column {
    let mut column = Column::new(name.into(), data_type.clone(), data_type.to_string());
    column.nullable = nullable;
    column
}

fn orders() -> DatabaseSchema {
    let mut table = Table::new("orders".into());
    let mut id = column("id", DataType::Serial, false);
    id.is_auto_increment = true;
    let mut total = column("total", DataType::Numeric, true);
    total.numeric_precision = Some(10);
    total.numeric_scale = Some(2);
    for col in [
        id,
        column("number", DataType::VarChar, false),
        column("code", DataType::VarChar, false),
        column("qty", DataType::Integer, false),
        total,
        column("employer", DataType::Text, false),
        column("note", DataType::Text, true),
        column("memo", DataType::Text, true),
    ] {
        table.columns.insert(col.name.clone(), col);
    }
    table.primary_key = Some(PrimaryKey {
        columns: vec!["id".into()],
        name: None,
    });
    table.unique_constraints.push(UniqueConstraint {
        predicate: None,
        name: None,
        columns: vec!["code".into()],
    });
    let mut schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "app".into());
    schema.tables.insert("orders".into(), table);
    schema
}

fn plan(schema: &DatabaseSchema, rows: usize) -> GenerationPlan {
    let config: SeedKitConfig = toml::from_str(
        r#"
[columns."orders.number"]
pattern = "INV-{row:06}"

[columns."orders.code"]
pattern = "??-##"

[columns."orders.qty"]
range = [1, 3]

[columns."orders.total"]
range = [5, 500.5]
null_rate = 0.0

[columns."orders.employer"]
semantic = "CompanyName"

[columns."orders.note"]
null_rate = 1.0

[columns."orders.memo"]
null_rate = 0.0
"#,
    )
    .unwrap();
    config.validate().unwrap();
    GenerationPlan::build(
        schema,
        &classify_schema(schema),
        &["orders".into()],
        vec![],
        rows,
        &BTreeMap::new(),
        11,
        None,
        &config.columns,
        None,
    )
}

#[test]
fn configured_generators_shape_every_row() {
    let schema = orders();
    let plan = plan(&schema, 120);
    let employer = plan.table_plans[0]
        .column_plans
        .iter()
        .find(|c| c.column_name == "employer")
        .unwrap();
    assert_eq!(employer.semantic_type, SemanticType::CompanyName);

    let rows = &execute_plan(&plan, &schema, None).unwrap().tables["orders"];
    assert_eq!(rows.len(), 120);
    let code = regex::Regex::new(r"^[A-Z]{2}-\d{2}$").unwrap();
    let mut codes = HashSet::new();
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(
            row["number"],
            Value::String(format!("INV-{:06}", i + 1).into())
        );
        let Value::String(c) = &row["code"] else {
            panic!("{:?}", row["code"])
        };
        assert!(code.is_match(c), "{c}");
        assert!(codes.insert(c.clone()), "unique code repeated: {c}");
        assert!(matches!(row["qty"], Value::Int(1..=3)), "{:?}", row["qty"]);
        let Value::Float(total) = row["total"] else {
            panic!("{:?}", row["total"])
        };
        assert!((5.0..=500.5).contains(&total), "{total}");
        assert_eq!((total * 100.0).round() / 100.0, total, "two decimal places");
        assert!(matches!(row["employer"], Value::String(_)));
        assert_eq!(row["note"], Value::Null);
        assert!(!row["memo"].is_null());
    }
}
