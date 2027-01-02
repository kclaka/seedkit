//! Integration tests for SeedKit against a real MySQL database.
//!
//! These tests require a running MySQL instance. Set the
//! `TEST_MYSQL_URL` environment variable to enable them:
//!
//! ```bash
//! docker-compose -f docker/docker-compose.test.yml up -d
//! TEST_MYSQL_URL=mysql://seedkit:seedkit@localhost:3306/seedkit_test cargo test --test integration_mysql
//! ```

use std::collections::BTreeMap;

use seedkit_core::check::{check_drift, compute_schema_hash};
use seedkit_core::classify::rules::classify_schema;
use seedkit_core::generate::engine;
use seedkit_core::generate::plan::{filter_insertion_order, GenerationPlan};
use seedkit_core::graph::cycle::break_cycles;
use seedkit_core::graph::dag::DependencyGraph;
use seedkit_core::graph::topo::topological_sort;
use seedkit_core::output;
use seedkit_core::schema::introspect::SchemaIntrospector;
use seedkit_core::schema::mysql::MySqlIntrospector;

#[tokio::test]
async fn references_alternate_and_composite_keys() {
    let Some(url) = get_mysql_url() else { return };
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        include_str!("../../../tests/fixtures/schemas/referenced_keys.sql"),
    )
    .await;
    let (schema, data, _) = run_full_pipeline(&pool, &extract_db_name(&url), 42, 12).await;
    let fk = schema.tables["tasks"]
        .foreign_keys
        .iter()
        .find(|fk| fk.source_columns.len() == 2)
        .unwrap();
    assert_eq!(fk.source_columns, ["tenant_fk", "project_fk"]);
    assert_eq!(fk.referenced_columns, ["tenant_code", "project_code"]);
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let valid: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tasks t JOIN projects p ON p.tenant_code = t.tenant_fk AND p.project_code = t.project_fk JOIN projects r ON r.role_code = t.role_code").fetch_one(&pool).await.unwrap();
    assert_eq!(valid, 12);
}

#[tokio::test]
async fn null_guarded_date_order_reaches_mysql() {
    let Some(url) = get_mysql_url() else { return };
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE staff (
            hired_on DATE NOT NULL,
            left_on DATE,
            CHECK (left_on IS NULL OR hired_on < left_on)
        );",
    )
    .await;
    let (schema, data, _) = run_full_pipeline_with_base_time(
        &pool,
        &extract_db_name(&url),
        42,
        200,
        Some(fixed_base_time()),
    )
    .await;
    // information_schema renders ((`left_on` is null) or (`hired_on` < `left_on`)).
    assert!(matches!(
        schema.tables["staff"].check_constraints[0].parsed,
        Some(seedkit_core::schema::types::ParsedCheck::ColumnLessThan { ref left, ref right, .. })
            if left == "hired_on" && right == "left_on"
    ));
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let ended: i64 = sqlx::query_scalar("SELECT COUNT(left_on) FROM staff")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(ended > 100, "{ended} end dates");
}

#[tokio::test]
async fn awkward_enum_labels_years_and_extended_checks_reach_mysql() {
    let Some(url) = get_mysql_url() else { return };
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        r"CREATE TABLE customers (
            tier ENUM('free','o''brien','enter\\prise','a,b') NOT NULL,
            born YEAR NOT NULL,
            label VARCHAR(40) NOT NULL,
            price_cents INT NOT NULL,
            discount_cents INT NOT NULL,
            CHECK (label <> ''),
            CHECK (discount_cents <= price_cents)
        );",
    )
    .await;
    let (schema, data, _) = run_full_pipeline_with_base_time(
        &pool,
        &extract_db_name(&url),
        42,
        200,
        Some(fixed_base_time()),
    )
    .await;
    let customers = &schema.tables["customers"];
    assert_eq!(
        customers.columns["tier"].enum_values.as_deref().unwrap(),
        ["free", "o'brien", r"enter\prise", "a,b"]
    );
    assert!(customers
        .check_constraints
        .iter()
        .all(|check| check.extended.is_some()));
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let tiers: i64 = sqlx::query_scalar("SELECT COUNT(DISTINCT tier) FROM customers")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(tiers, 4);
}

#[tokio::test]
async fn spatial_columns_are_left_to_mysql() {
    let Some(url) = get_mysql_url() else { return };
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE places (
            name VARCHAR(40) NOT NULL,
            geo POINT,
            shape GEOMETRY,
            route LINESTRING
        );",
    )
    .await;
    let (schema, data, _) = run_full_pipeline_with_base_time(
        &pool,
        &extract_db_name(&url),
        42,
        100,
        Some(fixed_base_time()),
    )
    .await;
    // MySQL answered a quoted point with "Cannot get geometry object from
    // data you send to the GEOMETRY field".
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let empty: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM places WHERE geo IS NULL AND shape IS NULL AND route IS NULL",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(empty, 100);
}

fn get_mysql_url() -> Option<String> {
    std::env::var("TEST_MYSQL_URL").ok()
}

#[tokio::test]
async fn default_generated_distinguishes_literal_and_function() {
    let Some(url) = get_mysql_url() else { return };
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE items (code VARCHAR(64) DEFAULT 'uuid()');",
    )
    .await;
    let reader = MySqlIntrospector::new(pool.clone(), extract_db_name(&url));
    let literal = reader.introspect().await.unwrap();
    sqlx::query("ALTER TABLE items MODIFY code VARCHAR(64) DEFAULT (uuid())")
        .execute(&pool)
        .await
        .unwrap();
    let generated = reader.introspect().await.unwrap();
    let hash = compute_schema_hash(&literal);
    assert_eq!(hash, compute_schema_hash(&generated));
    assert!(check_drift(&literal, &hash, &generated)
        .summary()
        .contains("items.code: default_changed"));
}

/// Fixed base time for deterministic tests.
fn fixed_base_time() -> chrono::NaiveDateTime {
    chrono::NaiveDateTime::new(
        chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap(),
        chrono::NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
    )
}

fn extract_db_name(url: &str) -> String {
    url.rsplit('/')
        .next()
        .map(|s| s.split('?').next().unwrap_or(s).to_string())
        .unwrap_or_else(|| "seedkit_test".to_string())
}

/// Helper: run the full pipeline against a MySQL schema.
async fn run_full_pipeline(
    pool: &sqlx::MySqlPool,
    db_name: &str,
    seed: u64,
    rows: usize,
) -> (
    seedkit_core::schema::types::DatabaseSchema,
    engine::GeneratedData,
    GenerationPlan,
) {
    run_full_pipeline_with_base_time(pool, db_name, seed, rows, None).await
}

/// Helper with explicit base_time for deterministic tests.
async fn run_full_pipeline_with_base_time(
    pool: &sqlx::MySqlPool,
    db_name: &str,
    seed: u64,
    rows: usize,
    base_time: Option<chrono::NaiveDateTime>,
) -> (
    seedkit_core::schema::types::DatabaseSchema,
    engine::GeneratedData,
    GenerationPlan,
) {
    let introspector = MySqlIntrospector::new(pool.clone(), db_name.to_string());
    let schema = introspector.introspect().await.expect("introspect failed");

    let mut dep_graph = DependencyGraph::from_schema(&schema);
    let deferred = break_cycles(&mut dep_graph, &[]).expect("cycle break failed");
    let insertion_order = topological_sort(&dep_graph).expect("topo sort failed");

    let classifications = classify_schema(&schema);
    let filtered_order = filter_insertion_order(&insertion_order.tables, &schema, &[], &[]);

    let plan = GenerationPlan::build(
        &schema,
        &classifications,
        &filtered_order,
        deferred,
        rows,
        &BTreeMap::new(),
        seed,
        base_time,
        &BTreeMap::new(),
        None,
    );

    let data = engine::execute_plan(&plan, &schema, None).expect("execute_plan failed");
    (schema, data, plan)
}

/// Helper: drop all tables and recreate from fixture SQL.
/// MySQL fixtures need to be executed statement-by-statement.
async fn setup_schema(pool: &sqlx::MySqlPool, fixture_sql: &str) {
    // FOREIGN_KEY_CHECKS is session-local. Pin cleanup and fixture DDL
    // to one connection so every DROP uses the intended setting.
    let mut conn = pool.acquire().await.expect("acquire fixture connection");
    sqlx::query("SET FOREIGN_KEY_CHECKS = 0")
        .execute(&mut *conn)
        .await
        .expect("disable FK checks failed");

    // Get all tables (CAST to CHAR for MySQL 8.4+ VARBINARY compatibility)
    let tables: Vec<(String,)> = sqlx::query_as(
        "SELECT CAST(table_name AS CHAR) FROM information_schema.tables WHERE table_schema = DATABASE() AND table_type = 'BASE TABLE'"
    )
    .fetch_all(&mut *conn)
    .await
    .expect("list tables failed");

    // Drop each table
    for (table_name,) in &tables {
        let drop_sql = format!("DROP TABLE IF EXISTS `{}`", table_name);
        sqlx::query(&drop_sql)
            .execute(&mut *conn)
            .await
            .expect("drop table failed");
    }

    // Re-enable FK checks
    sqlx::query("SET FOREIGN_KEY_CHECKS = 1")
        .execute(&mut *conn)
        .await
        .expect("enable FK checks failed");

    // Execute fixture SQL statement-by-statement. Strip comment lines first.
    let cleaned: String = fixture_sql
        .lines()
        .filter(|line| !line.trim_start().starts_with("--"))
        .collect::<Vec<_>>()
        .join("\n");
    for stmt in cleaned.split(';') {
        let stmt = stmt.trim();
        if stmt.is_empty() {
            continue;
        }
        sqlx::query(stmt)
            .execute(&mut *conn)
            .await
            .unwrap_or_else(|e| panic!("fixture SQL failed: {}\nStatement: {}", e, stmt));
    }
}

// ---------------------------------------------------------------------------
// E-commerce schema tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_mysql_ecommerce_introspect() {
    let url = match get_mysql_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_MYSQL_URL not set");
            return;
        }
    };

    let db_name = extract_db_name(&url);
    let pool = sqlx::MySqlPool::connect(&url)
        .await
        .expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce_mysql.sql");
    setup_schema(&pool, fixture).await;

    let introspector = MySqlIntrospector::new(pool.clone(), db_name);
    let schema = introspector.introspect().await.expect("introspect failed");

    // Verify tables
    assert_eq!(schema.table_count(), 5, "ecommerce should have 5 tables");
    assert!(schema.tables.contains_key("users"));
    assert!(schema.tables.contains_key("categories"));
    assert!(schema.tables.contains_key("products"));
    assert!(schema.tables.contains_key("orders"));
    assert!(schema.tables.contains_key("order_items"));

    // Verify FKs
    let order_items = &schema.tables["order_items"];
    assert_eq!(
        order_items.foreign_keys.len(),
        2,
        "order_items should have 2 FKs"
    );

    // Verify enum on orders.status
    let orders = &schema.tables["orders"];
    let status_col = &orders.columns["status"];
    assert!(
        status_col.enum_values.is_some(),
        "orders.status should have enum values"
    );

    // Verify unique constraint on users.email
    let users = &schema.tables["users"];
    assert!(
        users
            .unique_constraints
            .iter()
            .any(|uc| uc.columns.contains(&"email".to_string())),
        "users.email should have unique constraint"
    );

    pool.close().await;
}

#[tokio::test]
async fn test_mysql_ecommerce_generate_and_insert() {
    let url = match get_mysql_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_MYSQL_URL not set");
            return;
        }
    };

    let db_name = extract_db_name(&url);
    let pool = sqlx::MySqlPool::connect(&url)
        .await
        .expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce_mysql.sql");
    setup_schema(&pool, fixture).await;

    let (schema, data, _plan) = run_full_pipeline(&pool, &db_name, 42, 50).await;

    // Verify all tables have data
    for (table_name, rows) in &data.tables {
        assert!(!rows.is_empty(), "table {} should have rows", table_name);
    }

    // Direct insert
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .expect("direct insert failed");

    // Verify rows in DB
    let user_count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM users")
        .fetch_one(&pool)
        .await
        .expect("count query failed");
    assert!(user_count.0 > 0, "users table should have rows");

    let order_count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM orders")
        .fetch_one(&pool)
        .await
        .expect("count query failed");
    assert!(order_count.0 > 0, "orders table should have rows");

    // Verify FK integrity
    let orphan_count: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM orders o WHERE NOT EXISTS (SELECT 1 FROM users u WHERE u.id = o.user_id)"
    )
    .fetch_one(&pool)
    .await
    .expect("orphan check failed");
    assert_eq!(orphan_count.0, 0, "no orphaned FK references should exist");

    // Verify enum values are valid
    let invalid_status: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM orders WHERE status NOT IN ('pending', 'processing', 'shipped', 'delivered', 'cancelled')"
    )
    .fetch_one(&pool)
    .await
    .expect("enum check failed");
    assert_eq!(invalid_status.0, 0, "all order statuses should be valid");

    // Verify check constraints — price >= 0
    let negative_price: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM products WHERE price < 0")
        .fetch_one(&pool)
        .await
        .expect("check constraint query failed");
    assert_eq!(
        negative_price.0, 0,
        "no products should have negative price"
    );

    pool.close().await;
}

#[tokio::test]
async fn test_mysql_ecommerce_sql_output() {
    let url = match get_mysql_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_MYSQL_URL not set");
            return;
        }
    };

    let db_name = extract_db_name(&url);
    let pool = sqlx::MySqlPool::connect(&url)
        .await
        .expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce_mysql.sql");
    setup_schema(&pool, fixture).await;

    let (schema, data, _plan) = run_full_pipeline(&pool, &db_name, 42, 20).await;

    // Write SQL output
    let mut buf = Vec::new();
    output::sql::write_sql(&mut buf, &data, &schema).expect("write_sql failed");
    let sql_output = String::from_utf8(buf).expect("invalid utf8");

    assert!(
        sql_output.contains("INSERT INTO"),
        "should contain INSERT statements"
    );

    // MySQL should use backtick quoting
    assert!(
        sql_output.contains('`'),
        "MySQL SQL output should use backtick quoting"
    );

    pool.close().await;
}

#[tokio::test]
async fn test_mysql_ecommerce_deterministic_with_seed() {
    let url = match get_mysql_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_MYSQL_URL not set");
            return;
        }
    };

    let db_name = extract_db_name(&url);
    let pool = sqlx::MySqlPool::connect(&url)
        .await
        .expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce_mysql.sql");
    setup_schema(&pool, fixture).await;

    let bt = Some(fixed_base_time());
    let (_schema1, data1, _plan1) =
        run_full_pipeline_with_base_time(&pool, &db_name, 12345, 30, bt).await;
    let (_schema2, data2, _plan2) =
        run_full_pipeline_with_base_time(&pool, &db_name, 12345, 30, bt).await;

    for (table_name, rows1) in &data1.tables {
        let rows2 = data2
            .tables
            .get(table_name)
            .expect("table missing in second run");
        assert_eq!(
            rows1.len(),
            rows2.len(),
            "row counts differ for {}",
            table_name
        );

        for (i, (row1, row2)) in rows1.iter().zip(rows2.iter()).enumerate() {
            assert_eq!(
                format!("{:?}", row1),
                format!("{:?}", row2),
                "row {} in {} differs between seed-identical runs",
                i,
                table_name
            );
        }
    }

    pool.close().await;
}

// ---------------------------------------------------------------------------
// Circular FK tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_mysql_circular_fk_handling() {
    let url = match get_mysql_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_MYSQL_URL not set");
            return;
        }
    };

    let db_name = extract_db_name(&url);
    let pool = sqlx::MySqlPool::connect(&url)
        .await
        .expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/circular_mysql.sql");
    setup_schema(&pool, fixture).await;

    let (schema, data, _plan) = run_full_pipeline(&pool, &db_name, 42, 30).await;

    assert!(
        data.tables.contains_key("employees"),
        "should have employees"
    );
    assert!(
        data.tables.contains_key("departments"),
        "should have departments"
    );

    // Verify row counts
    assert_eq!(
        data.tables["employees"].len(),
        30,
        "employees should have 30 rows"
    );
    assert_eq!(
        data.tables["departments"].len(),
        30,
        "departments should have 30 rows"
    );

    // Verify SQL output works
    let mut buf = Vec::new();
    output::sql::write_sql(&mut buf, &data, &schema).expect("write_sql failed");
    let sql_output = String::from_utf8(buf).expect("invalid utf8");
    assert!(
        sql_output.contains("employees"),
        "SQL should reference employees"
    );

    pool.close().await;
}

// ---------------------------------------------------------------------------
// Schema drift detection
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_mysql_schema_drift_detection() {
    let url = match get_mysql_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_MYSQL_URL not set");
            return;
        }
    };

    let db_name = extract_db_name(&url);
    let pool = sqlx::MySqlPool::connect(&url)
        .await
        .expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce_mysql.sql");
    setup_schema(&pool, fixture).await;

    let introspector = MySqlIntrospector::new(pool.clone(), db_name.clone());
    let schema_before = introspector.introspect().await.expect("introspect failed");
    let hash_before = compute_schema_hash(&schema_before);

    // No drift
    let report = check_drift(&schema_before, &hash_before, &schema_before);
    assert!(!report.has_drift, "identical schema should not have drift");

    // Alter schema
    sqlx::query("ALTER TABLE users ADD COLUMN phone VARCHAR(20)")
        .execute(&pool)
        .await
        .expect("alter table failed");

    let introspector2 = MySqlIntrospector::new(pool.clone(), db_name);
    let schema_after = introspector2.introspect().await.expect("introspect failed");

    let report = check_drift(&schema_before, &hash_before, &schema_after);
    assert!(report.has_drift, "schema change should be detected");
    assert!(
        report.new_columns.iter().any(|c| c.column == "phone"),
        "should detect new 'phone' column"
    );

    pool.close().await;
}

// ---------------------------------------------------------------------------
// Large dataset stress test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_mysql_generate_500_rows() {
    let url = match get_mysql_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_MYSQL_URL not set");
            return;
        }
    };

    let db_name = extract_db_name(&url);
    let pool = sqlx::MySqlPool::connect(&url)
        .await
        .expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce_mysql.sql");
    setup_schema(&pool, fixture).await;

    let (schema, data, _plan) = run_full_pipeline(&pool, &db_name, 99, 500).await;

    for (table_name, rows) in &data.tables {
        assert!(
            !rows.is_empty(),
            "table {} should have rows at 500-row scale",
            table_name,
        );
    }

    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .expect("500-row direct insert failed");

    let total: (i64,) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM users) + (SELECT COUNT(*) FROM orders) + (SELECT COUNT(*) FROM products)"
    )
    .fetch_one(&pool)
    .await
    .expect("count query failed");
    assert!(total.0 > 0, "should have rows after 500-row insert");

    pool.close().await;
}

#[tokio::test]
async fn replace_direct_clears_self_referencing_tables() {
    // The positive reset case needs access to the full InnoDB catalog.
    let Some(url) = std::env::var("TEST_MYSQL_ADMIN_URL")
        .ok()
        .or_else(get_mysql_url)
    else {
        return;
    };
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE staff (
             id INT AUTO_INCREMENT PRIMARY KEY,
             name VARCHAR(50) NOT NULL,
             manager_id INT NULL,
             FOREIGN KEY (manager_id) REFERENCES staff(id)
         );
         INSERT INTO staff (id, name) VALUES (1, 'old boss');
         INSERT INTO staff (id, name, manager_id) VALUES (2, 'old report', 1);",
    )
    .await;
    let (schema, data, _) = run_full_pipeline(&pool, &extract_db_name(&url), 4, 6).await;
    let tables: Vec<String> = data.tables.keys().cloned().collect();
    output::direct::replace_direct(&data, &schema, &url, &tables, 0, None)
        .await
        .unwrap();
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM staff")
        .fetch_one(&pool)
        .await
        .unwrap();
    let old: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM staff WHERE name LIKE 'old %'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!((total, old), (6, 0));
}

#[tokio::test]
async fn schema_files_match_live_mysql_introspection() {
    let Some(url) = get_mysql_url() else { return };
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    for (name, ddl) in [
        (
            "ecommerce",
            include_str!("../../../tests/fixtures/schemas/ecommerce_mysql.sql"),
        ),
        (
            "circular",
            include_str!("../../../tests/fixtures/schemas/circular_mysql.sql"),
        ),
    ] {
        setup_schema(&pool, ddl).await;
        let live = MySqlIntrospector::new(pool.clone(), extract_db_name(&url))
            .introspect()
            .await
            .unwrap();
        let parsed = seedkit_core::schema::ddl::parse_schema(
            ddl,
            seedkit_core::schema::types::DatabaseType::MySQL,
            &extract_db_name(&url),
            "public",
        )
        .unwrap();
        let shape = |schema: &seedkit_core::schema::types::DatabaseSchema| {
            let mut lines = Vec::new();
            for (table_name, table) in &schema.tables {
                for (column_name, c) in &table.columns {
                    lines.push(format!(
                        "{table_name}.{column_name}: {:?} nullable={} auto={} len={:?} enum={:?}",
                        c.data_type, c.nullable, c.is_auto_increment, c.max_length, c.enum_values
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
            }
            lines
        };
        assert_eq!(shape(&parsed), shape(&live), "{name}");
    }
}

#[tokio::test]
async fn introspection_keeps_every_check_constraint() {
    let Some(url) = get_mysql_url() else {
        eprintln!("Skipping: TEST_MYSQL_URL not set");
        return;
    };
    let db_name = extract_db_name(&url);
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE students (
            id INT PRIMARY KEY,
            age INT NOT NULL CHECK (age BETWEEN 3 AND 6),
            code VARCHAR(10) NOT NULL CHECK (lower(code) = code)
        )",
    )
    .await;
    let schema = MySqlIntrospector::new(pool, db_name)
        .introspect()
        .await
        .unwrap();
    let checks = &schema.tables["students"].check_constraints;
    assert_eq!(checks.len(), 2, "{checks:?}");
    assert!(
        checks.iter().any(|c| matches!(
            c.parsed,
            Some(seedkit_core::schema::types::ParsedCheck::Between { ref column, low, high })
                if column == "age" && low == 3.0 && high == 6.0
        )),
        "{checks:?}"
    );
    // Kept for drift detection even though generation can't use it.
    assert!(
        checks
            .iter()
            .any(|c| c.parsed.is_none() && c.expression.contains("lower")),
        "{checks:?}"
    );
}

#[tokio::test]
async fn native_types_win_over_incompatible_names() {
    let Some(url) = get_mysql_url() else { return };
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE events (
        start_time TIME NOT NULL, end_time TIME NOT NULL,
        starts_at TIMESTAMP NOT NULL, ends_at TIMESTAMP NOT NULL,
        tags JSON NOT NULL, profile JSON NOT NULL, body JSON NOT NULL,
        unmapped VARCHAR(2) NOT NULL UNIQUE
    );
    CREATE TABLE contacts (
        code VARCHAR(32) PRIMARY KEY CHECK (length(code) > 8),
        first_name TEXT NOT NULL, middle_name TEXT NOT NULL, last_name TEXT NOT NULL,
        line1 TEXT NOT NULL, line2 TEXT NOT NULL,
        expires_at TIMESTAMP NOT NULL, birth_date TIMESTAMP NOT NULL
    );",
    )
    .await;
    let (schema, data, _) = run_full_pipeline_with_base_time(
        &pool,
        &extract_db_name(&url),
        42,
        200,
        Some(fixed_base_time()),
    )
    .await;
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(DISTINCT unmapped) FROM events WHERE start_time < end_time AND starts_at < ends_at")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 200);
    let valid: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM contacts
         WHERE expires_at > '2025-01-01' AND birth_date < '2008-01-01'
         AND length(code) > 8 AND line1 <> line2",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(valid, 200);
    let independent: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM contacts WHERE middle_name <> first_name")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert!(independent > 180);
}
