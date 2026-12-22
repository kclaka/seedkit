use seedkit_core::classify::rules::classify_schema;
use seedkit_core::generate::{engine::execute_plan, plan::GenerationPlan, value::Value};
use seedkit_core::output::sql::write_sql;
use seedkit_core::schema::{introspect::SchemaIntrospector, sqlite::SqliteIntrospector};

#[tokio::test]
async fn unclassified_numeric_values_import_into_strict_tables() {
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::query("CREATE TABLE unit (unit_multiplier REAL NOT NULL, xq INTEGER NOT NULL UNIQUE, notes_blob TEXT NOT NULL) STRICT")
        .execute(&pool).await.unwrap();
    let schema = SqliteIntrospector::new(pool.clone())
        .introspect()
        .await
        .unwrap();
    let plan = GenerationPlan::build(
        &schema,
        &classify_schema(&schema),
        &["unit".into()],
        vec![],
        150,
        &Default::default(),
        42,
        None,
        &Default::default(),
        None,
    );
    let data = execute_plan(&plan, &schema, None).unwrap();
    let mut sql = Vec::new();
    write_sql(&mut sql, &data, &schema).unwrap();
    sqlx::raw_sql(std::str::from_utf8(&sql).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    for row in &data.tables["unit"] {
        assert!(matches!(row["unit_multiplier"], Value::Float(_)));
        assert!(matches!(row["xq"], Value::Int(_)));
        assert!(matches!(row["notes_blob"], Value::String(_)));
    }
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM unit WHERE typeof(unit_multiplier) = 'real' AND typeof(xq) = 'integer'").fetch_one(&pool).await.unwrap();
    assert_eq!(count, 150);
}

#[test]
fn storage_width_scale_and_numeric_checks_constrain_fallback_values() {
    use rand::{rngs::StdRng, SeedableRng};
    use seedkit_core::generate::numeric::NumericFallback;
    use seedkit_core::schema::types::{Column, DataType, ParsedCheck};

    let mut rng = StdRng::seed_from_u64(7);
    let tiny = Column::new("x".into(), DataType::SmallInt, "tinyint".into());
    let tiny = NumericFallback::for_column(&tiny).unwrap();
    let mut decimal = Column::new("x".into(), DataType::Numeric, "decimal".into());
    decimal.numeric_precision = Some(2);
    decimal.numeric_scale = Some(4);
    let decimal = NumericFallback::for_column(&decimal).unwrap();
    let checks = [
        ParsedCheck::GreaterThan {
            column: "x".into(),
            value: 0.0005,
        },
        ParsedCheck::LessThan {
            column: "x".into(),
            value: 0.001,
        },
    ];
    for _ in 0..100 {
        assert!(matches!(
            tiny.sample(&mut rng, &[]),
            Some(Value::Int(0..=127))
        ));
        let Some(Value::Float(value)) = decimal.sample(&mut rng, &checks) else {
            panic!("expected decimal")
        };
        assert!([0.0006, 0.0007, 0.0008, 0.0009].contains(&value));
    }
    assert!(tiny.sample(&mut rng, &checks).is_none());
}

#[tokio::test]
async fn a_full_unique_numeric_domain_reports_exhaustion() {
    use seedkit_core::error::SeedKitError;
    use seedkit_core::schema::types::{CheckConstraint, ParsedCheck};
    let pool = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::query("CREATE TABLE samples (xq INTEGER UNIQUE NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let mut schema = SqliteIntrospector::new(pool).introspect().await.unwrap();
    schema.tables["samples"]
        .check_constraints
        .push(CheckConstraint {
            released: None,
            extended: None,
            name: None,
            expression: "xq BETWEEN 0 AND 1".into(),
            parsed: Some(ParsedCheck::Between {
                column: "xq".into(),
                low: 0.0,
                high: 1.0,
            }),
        });
    let plan = GenerationPlan::build(
        &schema,
        &classify_schema(&schema),
        &["samples".into()],
        vec![],
        3,
        &Default::default(),
        42,
        None,
        &Default::default(),
        None,
    );
    assert!(matches!(
        execute_plan(&plan, &schema, None),
        Err(SeedKitError::UniqueExhausted { .. })
    ));
}
