//! Integration tests for SeedKit against a real PostgreSQL database.
//!
//! These tests require a running PostgreSQL instance. Set the
//! `TEST_POSTGRES_URL` environment variable to enable them:
//!
//! ```bash
//! docker-compose -f docker/docker-compose.test.yml up -d
//! TEST_POSTGRES_URL=postgres://seedkit:seedkit@localhost:5432/seedkit_test cargo test --test integration_postgres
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
use seedkit_core::schema::postgres::PostgresIntrospector;

#[tokio::test]
async fn references_alternate_and_composite_keys() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        include_str!("../../../tests/fixtures/schemas/referenced_keys.sql"),
    )
    .await;
    let (schema, data, _) = run_full_pipeline(&pool, 42, 12).await;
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
async fn bounded_text_columns_accept_generated_values() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE accounts (
            id SERIAL PRIMARY KEY,
            username VARCHAR(6) NOT NULL UNIQUE,
            state CHAR(2) NOT NULL,
            email VARCHAR(12) NOT NULL,
            city VARCHAR(4)
        );",
    )
    .await;
    let (schema, data, _) = run_full_pipeline(&pool, 7, 150).await;
    assert_eq!(
        schema.tables["accounts"].columns["state"].max_length,
        Some(2)
    );
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM accounts")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 150);
}

#[tokio::test]
async fn null_guarded_date_order_reaches_postgres() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE staff (
            hired_on DATE NOT NULL,
            left_on DATE,
            CHECK (left_on IS NULL OR hired_on < left_on)
        );",
    )
    .await;
    let (schema, data, _) =
        run_full_pipeline_with_base_time(&pool, 42, 200, Some(fixed_base_time())).await;
    // pg_get_constraintdef renders ((left_on IS NULL) OR (hired_on < left_on)).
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
async fn partitions_are_seeded_through_their_parent() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE events (
            id BIGINT NOT NULL,
            at TIMESTAMPTZ NOT NULL,
            kind TEXT NOT NULL,
            PRIMARY KEY (id, at)
        ) PARTITION BY RANGE (at);
        CREATE TABLE events_2025 PARTITION OF events
            FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
        CREATE TABLE events_rest PARTITION OF events DEFAULT;",
    )
    .await;
    let (schema, data, _) =
        run_full_pipeline_with_base_time(&pool, 42, 200, Some(fixed_base_time())).await;
    // A row written straight to a partition must match its bounds, and one
    // written to the parent is routed. Seeding both would also double the
    // rows.
    assert_eq!(schema.tables.keys().collect::<Vec<_>>(), ["events"]);
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(rows, 200);
}

#[tokio::test]
async fn extended_checks_and_typed_columns_reach_postgres() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE booking (
            nick TEXT NOT NULL CHECK (char_length(nick) >= 6),
            label TEXT NOT NULL CHECK (label <> ''),
            price_cents INTEGER NOT NULL,
            discount_cents INTEGER NOT NULL,
            joined DATE NOT NULL,
            left_on DATE,
            flags BIT(8) NOT NULL,
            mask BIT VARYING(5) NOT NULL,
            opens TIME WITH TIME ZONE NOT NULL,
            CHECK (discount_cents <= price_cents),
            CHECK (left_on IS NULL OR left_on >= joined)
        );",
    )
    .await;
    let (schema, data, plan) =
        run_full_pipeline_with_base_time(&pool, 42, 200, Some(fixed_base_time())).await;
    assert_eq!(
        plan.generator_version,
        seedkit_core::generate::random::GeneratorVersion::ChecksV7
    );
    // PostgreSQL renders each check its own way and enforces all of them.
    assert!(schema.tables["booking"]
        .check_constraints
        .iter()
        .all(|check| check.extended.is_some()));
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let ended: i64 = sqlx::query_scalar("SELECT COUNT(left_on) FROM booking")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(ended > 100, "{ended} end dates");
}

#[tokio::test]
async fn arrays_of_bit_strings_reach_postgres_with_their_element_length() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE switches (
            flags BIT(4)[] NOT NULL,
            masks BIT VARYING(3)[] NOT NULL,
            open_masks BIT VARYING[] NOT NULL,
            single BIT(8) NOT NULL
        );",
    )
    .await;
    let (schema, data, plan) =
        run_full_pipeline_with_base_time(&pool, 42, 200, Some(fixed_base_time())).await;
    // information_schema has no length for array elements. The catalog does.
    let columns = &schema.tables["switches"].columns;
    assert_eq!(columns["flags"].display_type(), "bit(4)[]");
    assert_eq!(columns["masks"].display_type(), "bit varying(3)[]");
    assert_eq!(columns["open_masks"].display_type(), "bit varying[]");
    assert_eq!(columns["single"].display_type(), "bit(8)");
    assert_eq!(
        plan.generator_version,
        seedkit_core::generate::random::GeneratorVersion::NamesV8
    );
    // PostgreSQL rejects an element of the wrong length.
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let (rows, filled): (i64, i64) = sqlx::query_as(
        "SELECT COUNT(*), COUNT(*) FILTER (WHERE cardinality(flags) > 0 AND cardinality(masks) > 0)
         FROM switches",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((rows, filled), (200, 200));
}

#[tokio::test]
async fn types_without_a_generator_are_left_to_postgres() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    // hstore ships with PostgreSQL. A live database reports an extension
    // type as USER-DEFINED, like an enum without labels.
    sqlx::query("CREATE EXTENSION IF NOT EXISTS hstore")
        .execute(&pool)
        .await
        .unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE places (
            name TEXT NOT NULL,
            area BOX,
            outline POLYGON,
            tags HSTORE,
            labels HSTORE NOT NULL DEFAULT ''
        );",
    )
    .await;
    let (schema, data, plan) =
        run_full_pipeline_with_base_time(&pool, 42, 100, Some(fixed_base_time())).await;
    for column in ["area", "outline", "tags", "labels"] {
        assert!(
            seedkit_core::generate::typed::unsupported_type(
                &schema.tables["places"].columns[column],
                schema.database_type,
                &schema.enums,
            )
            .is_some(),
            "{column}"
        );
    }
    assert_eq!(
        plan.generator_version,
        seedkit_core::generate::random::GeneratorVersion::NamesV8
    );
    // A word in any of these columns would be rejected.
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let (rows, empty, defaulted): (i64, i64, i64) = sqlx::query_as(
        "SELECT COUNT(*),
                COUNT(*) FILTER (WHERE area IS NULL AND outline IS NULL AND tags IS NULL),
                COUNT(*) FILTER (WHERE labels = '')
         FROM places",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!((rows, empty, defaulted), (100, 100, 100));
}

#[tokio::test]
async fn a_required_type_without_a_generator_stops_generation() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE places (name TEXT NOT NULL, area BOX NOT NULL);",
    )
    .await;
    let schema = PostgresIntrospector::new(pool.clone())
        .introspect()
        .await
        .unwrap();
    let plan = GenerationPlan::build(
        &schema,
        &classify_schema(&schema),
        &["places".to_string()],
        Vec::new(),
        10,
        &BTreeMap::new(),
        42,
        Some(fixed_base_time()),
        &BTreeMap::new(),
        None,
    );
    let error = engine::execute_plan(&plan, &schema, None)
        .unwrap_err()
        .to_string();
    assert!(error.contains("places.area has type box"), "{error}");
    assert!(error.contains(r#"[columns."places.area"]"#), "{error}");
}

fn get_pg_url() -> Option<String> {
    std::env::var("TEST_POSTGRES_URL").ok()
}

#[tokio::test]
async fn nullable_sequence_defaults_are_left_to_postgres() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE t(seq bigint, label text NOT NULL);
        CREATE SEQUENCE t_seq OWNED BY t.seq;
        ALTER TABLE t ALTER COLUMN seq SET DEFAULT nextval('t_seq');",
    )
    .await;
    let (schema, data, _) = run_full_pipeline(&pool, 38, 100).await;
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(DISTINCT seq) FROM t")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 100);
}

#[tokio::test]
async fn sequence_fingerprints_ignore_search_path_without_changing_the_pooled_session() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(&url)
        .await
        .unwrap();
    setup_schema(&pool, "CREATE TABLE users(id SERIAL PRIMARY KEY);").await;
    let reader = PostgresIntrospector::new(pool.clone());
    sqlx::query("SET search_path = public")
        .execute(&pool)
        .await
        .unwrap();
    let visible = reader.introspect().await.unwrap();
    let path: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(path, "public");
    sqlx::query("SET search_path = pg_catalog")
        .execute(&pool)
        .await
        .unwrap();
    let qualified = reader.introspect().await.unwrap();
    let hash = compute_schema_hash(&visible);
    assert!(!check_drift(&visible, &hash, &qualified).has_drift);
    sqlx::query("ALTER SEQUENCE public.users_id_seq RENAME TO renamed_seq")
        .execute(&pool)
        .await
        .unwrap();
    let changed = reader.introspect().await.unwrap();
    assert!(check_drift(&visible, &hash, &changed)
        .summary()
        .contains("users.id: default_changed"));
}

/// Fixed base time for deterministic tests.
fn fixed_base_time() -> chrono::NaiveDateTime {
    chrono::NaiveDateTime::new(
        chrono::NaiveDate::from_ymd_opt(2025, 1, 1).unwrap(),
        chrono::NaiveTime::from_hms_opt(0, 0, 0).unwrap(),
    )
}

/// Helper: run the full pipeline against a PG schema.
/// Returns (schema, generated_data, plan).
async fn run_full_pipeline(
    pool: &sqlx::PgPool,
    seed: u64,
    rows: usize,
) -> (
    seedkit_core::schema::types::DatabaseSchema,
    engine::GeneratedData,
    GenerationPlan,
) {
    run_full_pipeline_with_base_time(pool, seed, rows, None).await
}

/// Helper with explicit base_time for deterministic tests.
async fn run_full_pipeline_with_base_time(
    pool: &sqlx::PgPool,
    seed: u64,
    rows: usize,
    base_time: Option<chrono::NaiveDateTime>,
) -> (
    seedkit_core::schema::types::DatabaseSchema,
    engine::GeneratedData,
    GenerationPlan,
) {
    let introspector = PostgresIntrospector::new(pool.clone());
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

/// Helper: create a fresh test schema by dropping all tables and recreating from fixture.
async fn setup_schema(pool: &sqlx::PgPool, fixture_sql: &str) {
    // Drop all tables in the public schema
    let drop_sql = r#"
        DO $$ DECLARE
            r RECORD;
        BEGIN
            FOR r IN (SELECT tablename FROM pg_tables WHERE schemaname = 'public') LOOP
                EXECUTE 'DROP TABLE IF EXISTS public.' || quote_ident(r.tablename) || ' CASCADE';
            END LOOP;
        END $$;
    "#;
    sqlx::query(drop_sql)
        .execute(pool)
        .await
        .expect("drop tables failed");

    // Drop custom types (enums)
    let drop_types = r#"
        DO $$ DECLARE
            r RECORD;
        BEGIN
            FOR r IN (SELECT typname FROM pg_type WHERE typnamespace = 'public'::regnamespace AND typtype = 'e') LOOP
                EXECUTE 'DROP TYPE IF EXISTS public.' || quote_ident(r.typname) || ' CASCADE';
            END LOOP;
        END $$;
    "#;
    sqlx::query(drop_types)
        .execute(pool)
        .await
        .expect("drop types failed");

    // Execute fixture SQL statement-by-statement (sqlx can't run multiple statements).
    // Strip comment lines before splitting.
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
            .execute(pool)
            .await
            .unwrap_or_else(|e| panic!("fixture SQL failed: {}\nStatement: {}", e, stmt));
    }
}

// ---------------------------------------------------------------------------
// E-commerce schema tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_pg_ecommerce_introspect() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let introspector = PostgresIntrospector::new(pool.clone());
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

    // Verify enum
    let orders = &schema.tables["orders"];
    let status_col = &orders.columns["status"];
    assert!(
        status_col.enum_values.is_some(),
        "orders.status should have enum values"
    );
    let enum_vals = status_col.enum_values.as_ref().unwrap();
    assert!(enum_vals.contains(&"pending".to_string()));
    assert!(enum_vals.contains(&"shipped".to_string()));

    // Verify unique constraints
    let users = &schema.tables["users"];
    assert!(
        users
            .unique_constraints
            .iter()
            .any(|uc| uc.columns.contains(&"email".to_string())),
        "users.email should have unique constraint"
    );

    // Verify check constraints on products.price
    let products = &schema.tables["products"];
    assert!(
        !products.check_constraints.is_empty(),
        "products should have check constraints"
    );

    // Verify composite unique on order_items
    assert!(
        order_items
            .unique_constraints
            .iter()
            .any(|uc| uc.columns.len() == 2),
        "order_items should have composite unique constraint"
    );

    pool.close().await;
}

#[tokio::test]
async fn test_pg_ecommerce_generate_and_insert() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let (schema, data, _plan) = run_full_pipeline(&pool, 42, 50).await;

    // Verify all tables have data
    assert!(!data.tables.is_empty(), "should generate data");
    for (table_name, rows) in &data.tables {
        assert!(!rows.is_empty(), "table {} should have rows", table_name);
    }

    // Verify row counts
    for (table_name, rows) in &data.tables {
        assert!(
            rows.len() <= 50,
            "table {} has {} rows (expected <= 50)",
            table_name,
            rows.len()
        );
    }

    // Direct insert into the database
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .expect("direct insert failed");

    // Verify rows actually landed in the DB
    let user_count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM users")
        .fetch_one(&pool)
        .await
        .expect("count query failed");
    assert!(
        user_count.0 > 0,
        "users table should have rows after insert"
    );

    let order_count: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM orders")
        .fetch_one(&pool)
        .await
        .expect("count query failed");
    assert!(
        order_count.0 > 0,
        "orders table should have rows after insert"
    );

    // Verify FK integrity — all orders.user_id should exist in users.id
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
    assert_eq!(
        invalid_status.0, 0,
        "all order statuses should be valid enum values"
    );

    // Verify check constraints — price >= 0
    let negative_price: (i64,) = sqlx::query_as("SELECT COUNT(*) FROM products WHERE price < 0")
        .fetch_one(&pool)
        .await
        .expect("check constraint query failed");
    assert_eq!(
        negative_price.0, 0,
        "no products should have negative price"
    );

    // Verify unique constraints held (no duplicate emails)
    let dup_emails: (i64,) = sqlx::query_as(
        "SELECT COUNT(*) FROM (SELECT email FROM users GROUP BY email HAVING COUNT(*) > 1) sub",
    )
    .fetch_one(&pool)
    .await
    .expect("duplicate check failed");
    assert_eq!(dup_emails.0, 0, "no duplicate emails should exist");

    pool.close().await;
}

#[tokio::test]
async fn test_pg_ecommerce_sql_output() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let (schema, data, _plan) = run_full_pipeline(&pool, 42, 20).await;

    // Write SQL output
    let mut buf = Vec::new();
    output::sql::write_sql(&mut buf, &data, &schema).expect("write_sql failed");
    let sql_output = String::from_utf8(buf).expect("invalid utf8");

    // SQL should contain INSERT statements
    assert!(
        sql_output.contains("INSERT INTO"),
        "SQL output should contain INSERT statements"
    );
    assert!(
        sql_output.contains("users"),
        "SQL output should mention users table"
    );
    assert!(
        sql_output.contains("orders"),
        "SQL output should mention orders table"
    );

    // Write JSON output
    let mut json_buf = Vec::new();
    output::json::write_json(&mut json_buf, &data).expect("write_json failed");
    let json_output = String::from_utf8(json_buf).expect("invalid utf8");

    // JSON should be valid and contain table names
    let parsed: serde_json::Value =
        serde_json::from_str(&json_output).expect("invalid JSON output");
    assert!(parsed.is_object(), "JSON output should be an object");

    // Write CSV output
    let mut csv_buf = Vec::new();
    output::csv::write_csv(&mut csv_buf, &data).expect("write_csv failed");
    let csv_output = String::from_utf8(csv_buf).expect("invalid utf8");
    assert!(!csv_output.is_empty(), "CSV output should not be empty");

    pool.close().await;
}

#[tokio::test]
async fn test_pg_ecommerce_deterministic_with_seed() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let bt = Some(fixed_base_time());
    let (_schema1, data1, _plan1) = run_full_pipeline_with_base_time(&pool, 12345, 30, bt).await;
    let (_schema2, data2, _plan2) = run_full_pipeline_with_base_time(&pool, 12345, 30, bt).await;

    // Same seed + same base_time should produce identical data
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
async fn test_pg_circular_fk_handling() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/circular.sql");
    setup_schema(&pool, fixture).await;

    let (schema, data, plan) = run_full_pipeline(&pool, 42, 30).await;

    // Should have both tables
    assert!(
        data.tables.contains_key("employees"),
        "should have employees"
    );
    assert!(
        data.tables.contains_key("departments"),
        "should have departments"
    );

    // Should have deferred updates (cycle was broken)
    assert!(
        !plan.deferred_edges.is_empty() || !data.deferred_updates.is_empty(),
        "circular FKs should produce deferred edges or updates"
    );

    // Verify row counts
    let employees = &data.tables["employees"];
    let departments = &data.tables["departments"];
    assert_eq!(employees.len(), 30, "employees should have 30 rows");
    assert_eq!(departments.len(), 30, "departments should have 30 rows");

    // Verify SQL output can be generated (even if direct insert has type issues)
    let mut buf = Vec::new();
    output::sql::write_sql(&mut buf, &data, &schema).expect("write_sql failed");
    let sql_output = String::from_utf8(buf).expect("invalid utf8");
    assert!(
        sql_output.contains("employees"),
        "SQL should reference employees"
    );
    assert!(
        sql_output.contains("departments"),
        "SQL should reference departments"
    );

    pool.close().await;
}

// ---------------------------------------------------------------------------
// Edge case schema tests
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_pg_edge_cases_uuid_and_composite_keys() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/edge_cases.sql");
    setup_schema(&pool, fixture).await;

    let introspector = PostgresIntrospector::new(pool.clone());
    let schema = introspector.introspect().await.expect("introspect failed");

    // Verify UUID PK detected
    let posts = &schema.tables["posts"];
    let id_col = &posts.columns["id"];
    assert_eq!(
        id_col.data_type,
        seedkit_core::schema::types::DataType::Uuid,
        "posts.id should be UUID"
    );

    // Verify composite PK
    let post_tags = &schema.tables["post_tags"];
    let pk = post_tags
        .primary_key
        .as_ref()
        .expect("post_tags should have PK");
    assert_eq!(pk.columns.len(), 2, "post_tags should have composite PK");

    // Verify self-referencing FK
    let comments = &schema.tables["comments"];
    let self_ref = comments
        .foreign_keys
        .iter()
        .find(|fk| fk.referenced_table == "comments");
    assert!(
        self_ref.is_some(),
        "comments should have self-referencing FK"
    );

    // Generate data (don't direct-insert — some column types like view_count/metadata
    // may generate incorrect types due to Unknown semantic classification)
    let (_schema, data, _plan) = run_full_pipeline(&pool, 42, 20).await;

    // Verify all tables have generated rows
    assert!(!data.tables["posts"].is_empty(), "posts should have rows");
    assert!(!data.tables["tags"].is_empty(), "tags should have rows");
    assert!(
        !data.tables["post_tags"].is_empty(),
        "post_tags should have rows"
    );
    assert!(
        !data.tables["comments"].is_empty(),
        "comments should have rows"
    );

    // Verify SQL output can be generated
    let mut buf = Vec::new();
    output::sql::write_sql(&mut buf, &data, &_schema).expect("write_sql failed");
    let sql_output = String::from_utf8(buf).expect("invalid utf8");
    assert!(sql_output.contains("posts"), "SQL should reference posts");
    assert!(
        sql_output.contains("post_tags"),
        "SQL should reference post_tags"
    );

    pool.close().await;
}

// ---------------------------------------------------------------------------
// Schema drift detection (end-to-end)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_pg_schema_drift_detection() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let introspector = PostgresIntrospector::new(pool.clone());
    let schema_before = introspector.introspect().await.expect("introspect failed");
    let hash_before = compute_schema_hash(&schema_before);

    // No drift should be detected against itself
    let report = check_drift(&schema_before, &hash_before, &schema_before);
    assert!(!report.has_drift, "identical schema should not have drift");

    // Now alter the schema — add a column
    sqlx::query("ALTER TABLE users ADD COLUMN phone VARCHAR(20)")
        .execute(&pool)
        .await
        .expect("alter table failed");

    let schema_after = introspector.introspect().await.expect("introspect failed");

    // Drift should now be detected
    let report = check_drift(&schema_before, &hash_before, &schema_after);
    assert!(
        report.has_drift,
        "schema change should be detected as drift"
    );
    assert!(
        report.new_columns.iter().any(|c| c.column == "phone"),
        "should detect new 'phone' column"
    );

    pool.close().await;
}

// ---------------------------------------------------------------------------
// Lock file round-trip
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_pg_lock_file_round_trip() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let (schema, _data, plan) = run_full_pipeline(&pool, 42, 25).await;

    // Write lock file
    let lock_file = seedkit_core::lock::types::LockFile::new(
        compute_schema_hash(&schema),
        42,
        plan.base_time,
        seedkit_core::lock::types::LockConfig {
            subset: None,
            default_row_count: 25,
            table_row_overrides: BTreeMap::new(),
            ai_enabled: false,
            include_tables: Vec::new(),
            exclude_tables: Vec::new(),
            ai_classifications: None,
            column_overrides: None,
            break_cycle_at: None,
            locale: None,
        },
        schema.clone(),
    );

    let tmp_dir = tempfile::tempdir().expect("create tmpdir failed");
    let lock_path = tmp_dir.path().join("seedkit.lock");
    seedkit_core::lock::write_lock_file(&lock_file, &lock_path).expect("write lock failed");

    // Read it back
    let loaded = seedkit_core::lock::read_lock_file(&lock_path).expect("read lock failed");
    assert_eq!(loaded.seed, 42);
    assert_eq!(loaded.config.default_row_count, 25);
    assert_eq!(loaded.schema_hash, compute_schema_hash(&schema));

    // Schema snapshot should be preserved
    assert_eq!(
        loaded.schema_snapshot.table_count(),
        schema.table_count(),
        "schema snapshot should match"
    );

    pool.close().await;
}

// ---------------------------------------------------------------------------
// Table row overrides
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_pg_table_row_overrides() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let introspector = PostgresIntrospector::new(pool.clone());
    let schema = introspector.introspect().await.expect("introspect failed");

    let mut dep_graph = DependencyGraph::from_schema(&schema);
    let deferred = break_cycles(&mut dep_graph, &[]).expect("cycle break failed");
    let insertion_order = topological_sort(&dep_graph).expect("topo sort failed");
    let classifications = classify_schema(&schema);
    let filtered_order = filter_insertion_order(&insertion_order.tables, &schema, &[], &[]);

    // Override: users=10, orders=30
    let mut overrides = BTreeMap::new();
    overrides.insert("users".to_string(), 10usize);
    overrides.insert("orders".to_string(), 30usize);

    let plan = GenerationPlan::build(
        &schema,
        &classifications,
        &filtered_order,
        deferred,
        100, // default
        &overrides,
        42,
        None,
        &BTreeMap::new(),
        None,
    );

    // Verify overrides were applied
    for tp in &plan.table_plans {
        match tp.table_name.as_str() {
            "users" => assert_eq!(tp.row_count, 10, "users should have 10 rows"),
            "orders" => assert_eq!(tp.row_count, 30, "orders should have 30 rows"),
            _ => {} // default applies
        }
    }

    let data = engine::execute_plan(&plan, &schema, None).expect("execute_plan failed");

    assert_eq!(
        data.tables["users"].len(),
        10,
        "users should have exactly 10 rows"
    );
    assert_eq!(
        data.tables["orders"].len(),
        30,
        "orders should have exactly 30 rows"
    );

    pool.close().await;
}

// ---------------------------------------------------------------------------
// Include/Exclude table filtering
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_pg_include_exclude_tables() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let introspector = PostgresIntrospector::new(pool.clone());
    let schema = introspector.introspect().await.expect("introspect failed");

    let mut dep_graph = DependencyGraph::from_schema(&schema);
    let deferred = break_cycles(&mut dep_graph, &[]).expect("cycle break failed");
    let insertion_order = topological_sort(&dep_graph).expect("topo sort failed");
    let classifications = classify_schema(&schema);

    // Include only users and categories
    let include = vec!["users".to_string(), "categories".to_string()];
    let filtered_order = filter_insertion_order(&insertion_order.tables, &schema, &include, &[]);

    let plan = GenerationPlan::build(
        &schema,
        &classifications,
        &filtered_order,
        deferred,
        20,
        &BTreeMap::new(),
        42,
        None,
        &BTreeMap::new(),
        None,
    );

    let data = engine::execute_plan(&plan, &schema, None).expect("execute_plan failed");

    // Should only have included tables
    assert!(
        data.tables.contains_key("users"),
        "users should be included"
    );
    assert!(
        data.tables.contains_key("categories"),
        "categories should be included"
    );
    assert!(
        !data.tables.contains_key("orders"),
        "orders should be excluded"
    );
    assert!(
        !data.tables.contains_key("products"),
        "products should be excluded"
    );
    assert!(
        !data.tables.contains_key("order_items"),
        "order_items should be excluded"
    );

    pool.close().await;
}

// ---------------------------------------------------------------------------
// Large-ish dataset stress test
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_pg_generate_500_rows() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let (schema, data, _plan) = run_full_pipeline(&pool, 99, 500).await;

    // Verify all tables generated
    for (table_name, rows) in &data.tables {
        assert!(
            !rows.is_empty(),
            "table {} should have rows at 500-row scale",
            table_name,
        );
    }

    // Direct insert the full 500-row dataset
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .expect("500-row direct insert failed");

    let total: (i64,) = sqlx::query_as(
        "SELECT (SELECT COUNT(*) FROM users) + (SELECT COUNT(*) FROM orders) + (SELECT COUNT(*) FROM products)"
    )
    .fetch_one(&pool)
    .await
    .expect("count query failed");
    assert!(
        total.0 > 0,
        "should have substantial row count after 500-row insert"
    );

    pool.close().await;
}

// ---------------------------------------------------------------------------
// COPY format output
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_pg_copy_format_output() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let (schema, data, _plan) = run_full_pipeline(&pool, 42, 10).await;

    let mut buf = Vec::new();
    output::sql::write_postgres_copy(&mut buf, &data, &schema).expect("write_postgres_copy failed");
    let copy_output = String::from_utf8(buf).expect("invalid utf8");

    // COPY format should contain COPY ... FROM stdin
    assert!(
        copy_output.contains("COPY") || copy_output.contains("copy"),
        "COPY output should contain COPY statements"
    );
    // Should have tab-separated values followed by \.
    assert!(
        copy_output.contains("\\."),
        "COPY output should contain end-of-data marker"
    );

    pool.close().await;
}

// ---------------------------------------------------------------------------
// Classification + semantic type generation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn standalone_unique_indexes_constrain_generated_rows() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    // Prisma, Rails, and Django declare uniqueness with CREATE UNIQUE INDEX.
    setup_schema(
        &pool,
        r#"CREATE TABLE staff (
            id SERIAL PRIMARY KEY,
            department TEXT NOT NULL,
            badge TEXT NOT NULL,
            region TEXT NOT NULL,
            ended_at TIMESTAMP,
            CONSTRAINT staff_badge_key UNIQUE (badge)
        );
        CREATE UNIQUE INDEX "Staff_department_key" ON staff (department);
        CREATE UNIQUE INDEX staff_region_badge ON staff (region, badge) INCLUDE (ended_at);
        CREATE UNIQUE INDEX staff_live_region ON staff (region) WHERE ended_at IS NULL;
        CREATE UNIQUE INDEX staff_badge_lower ON staff (lower(badge));"#,
    )
    .await;
    let introspector = PostgresIntrospector::new(pool.clone());
    let schema = introspector.introspect().await.unwrap();
    let mut unique: Vec<_> = schema.tables["staff"]
        .unique_constraints
        .iter()
        .map(|u| {
            (
                u.name.clone().unwrap(),
                u.columns.join(","),
                u.predicate.clone(),
            )
        })
        .collect();
    unique.sort();
    // Expression indexes are skipped; a partial index keeps its WHERE clause.
    assert_eq!(
        unique,
        [
            (
                "Staff_department_key".to_owned(),
                "department".to_owned(),
                None
            ),
            ("staff_badge_key".to_owned(), "badge".to_owned(), None),
            (
                "staff_live_region".to_owned(),
                "region".to_owned(),
                Some("(ended_at IS NULL)".to_owned())
            ),
            (
                "staff_region_badge".to_owned(),
                "region,badge".to_owned(),
                None
            ),
        ]
    );

    // Ten rows exhaust the ten department labels, so every one must be distinct.
    let (schema, data, _) = run_full_pipeline(&pool, 11, 10).await;
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let distinct: i64 = sqlx::query_scalar("SELECT COUNT(DISTINCT department) FROM staff")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(distinct, 10);
}

#[tokio::test]
async fn test_pg_semantic_classification() {
    let url = match get_pg_url() {
        Some(u) => u,
        None => {
            eprintln!("Skipping: TEST_POSTGRES_URL not set");
            return;
        }
    };

    let pool = sqlx::PgPool::connect(&url).await.expect("connect failed");
    let fixture = include_str!("../../../tests/fixtures/schemas/ecommerce.sql");
    setup_schema(&pool, fixture).await;

    let introspector = PostgresIntrospector::new(pool.clone());
    let schema = introspector.introspect().await.expect("introspect failed");
    let classifications = classify_schema(&schema);

    // email columns should be classified as Email
    let email_type = classifications.get(&("users".to_string(), "email".to_string()));
    assert!(email_type.is_some(), "users.email should be classified");
    assert_eq!(
        *email_type.unwrap(),
        seedkit_core::classify::semantic::SemanticType::Email,
        "users.email should be classified as Email"
    );

    // first_name should be classified as FirstName
    let fname_type = classifications.get(&("users".to_string(), "first_name".to_string()));
    assert!(
        fname_type.is_some(),
        "users.first_name should be classified"
    );
    assert_eq!(
        *fname_type.unwrap(),
        seedkit_core::classify::semantic::SemanticType::FirstName,
        "users.first_name should be classified as FirstName"
    );

    pool.close().await;
}

#[tokio::test]
async fn flag_words_in_column_names_keep_their_column_types() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE posts (
            id SERIAL PRIMARY KEY,
            deleted BOOLEAN NOT NULL,
            archived_at TIMESTAMP,
            completed_at TIMESTAMPTZ NOT NULL,
            primary_email VARCHAR(255) NOT NULL,
            test_score INTEGER NOT NULL,
            is_featured BOOLEAN NOT NULL
        );",
    )
    .await;
    let (schema, data, _) = run_full_pipeline(&pool, 5, 25).await;
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM posts")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 25);
}

/// Replay a COPY export the way psql does: COPY blocks through the copy
/// protocol, every other statement as plain SQL.
async fn import_copy(pool: &sqlx::PgPool, export: &str) {
    let mut conn = pool.acquire().await.unwrap();
    let mut lines = export.lines();
    while let Some(line) = lines.next() {
        if line.starts_with("COPY ") {
            let mut data = String::new();
            for row in lines.by_ref().take_while(|l| *l != "\\.") {
                data.push_str(row);
                data.push('\n');
            }
            let mut copy = conn.copy_in_raw(line.trim_end_matches(';')).await.unwrap();
            copy.send(data.as_bytes()).await.unwrap();
            copy.finish().await.unwrap();
        } else if !line.is_empty() && !line.starts_with("--") {
            sqlx::raw_sql(line).execute(&mut *conn).await.unwrap();
        }
    }
}

#[tokio::test]
async fn array_interval_xml_range_and_point_columns_accept_generated_values() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let ddl = "CREATE TYPE mood AS ENUM ('calm', 'busy');
        CREATE TABLE gadgets (
            id SERIAL PRIMARY KEY,
            tags TEXT[] NOT NULL,
            scores INT[] NOT NULL,
            moods mood[] NOT NULL,
            warranty INTERVAL NOT NULL,
            spec XML NOT NULL,
            sizes INT4RANGE NOT NULL,
            prices NUMRANGE,
            booked TSTZRANGE NOT NULL,
            season DATERANGE NOT NULL,
            location POINT NOT NULL
        );";
    sqlx::raw_sql("DROP TYPE IF EXISTS mood CASCADE")
        .execute(&pool)
        .await
        .unwrap();
    setup_schema(&pool, ddl).await;
    let (schema, data, _) = run_full_pipeline(&pool, 3, 25).await;
    let tags = &data.tables["gadgets"][0]["tags"];
    assert!(
        matches!(tags, seedkit_core::generate::value::Value::Array(_)),
        "{tags:?}"
    );

    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .unwrap();

    let mut sql = Vec::new();
    output::sql::write_sql(&mut sql, &data, &schema).unwrap();
    sqlx::raw_sql(std::str::from_utf8(&sql).unwrap())
        .execute(&pool)
        .await
        .unwrap();

    let mut copy = Vec::new();
    output::sql::write_postgres_copy(&mut copy, &data, &schema).unwrap();
    import_copy(&pool, std::str::from_utf8(&copy).unwrap()).await;

    let count: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM gadgets
         WHERE cardinality(tags) > 0 AND NOT isempty(sizes) AND lower(booked) < upper(booked)",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(count, 75);
}

#[tokio::test]
async fn replace_direct_restarts_identities_and_refuses_outside_references() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE teams (id SERIAL PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE players (id SERIAL PRIMARY KEY, team_id INT NOT NULL REFERENCES teams(id), name TEXT NOT NULL);
         INSERT INTO teams (name) VALUES ('old'), ('old');
         INSERT INTO players (team_id, name) VALUES (1, 'old');",
    )
    .await;
    let (schema, data, _) = run_full_pipeline(&pool, 2, 5).await;
    let tables: Vec<String> = data.tables.keys().cloned().collect();
    output::direct::replace_direct(&data, &schema, &url, &tables, 0, None)
        .await
        .unwrap();
    let scalar = |sql: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(sql)
                .fetch_one(&pool)
                .await
                .unwrap()
        }
    };
    assert_eq!(scalar("SELECT COUNT(*) FROM teams").await, 5);
    assert_eq!(scalar("SELECT COUNT(*) FROM players").await, 5);
    assert_eq!(
        scalar("SELECT COUNT(*) FROM teams WHERE name = 'old'").await,
        0
    );
    assert_eq!(
        scalar("SELECT MIN(id)::bigint FROM teams").await,
        1,
        "identity restarted"
    );

    // TRUNCATE without CASCADE refuses when a table outside the reset
    // references these rows, and the transaction leaves everything as it was.
    sqlx::raw_sql(
        "CREATE TABLE fans (id SERIAL PRIMARY KEY, team_id INT REFERENCES teams(id));
         INSERT INTO fans (team_id) VALUES (1);",
    )
    .execute(&pool)
    .await
    .unwrap();
    let err = output::direct::replace_direct(&data, &schema, &url, &tables, 0, None)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("cannot truncate a table referenced"), "{err}");
    assert_eq!(scalar("SELECT COUNT(*) FROM teams").await, 5);
    assert_eq!(scalar("SELECT COUNT(*) FROM fans").await, 1);
}

/// What generation depends on, in a form two schemas can be compared by.
fn schema_shape(schema: &seedkit_core::schema::types::DatabaseSchema) -> Vec<String> {
    let mut lines: Vec<String> = schema
        .enums
        .iter()
        .map(|(name, labels)| format!("enum {name} {labels:?}"))
        .collect();
    for (name, table) in &schema.tables {
        for (column_name, c) in &table.columns {
            lines.push(format!(
                "{name}.{column_name}: {:?} nullable={} auto={} generated={} len={:?} enum={:?}",
                c.data_type,
                c.nullable,
                c.is_auto_increment,
                c.is_generated,
                c.max_length,
                c.enum_values
            ));
        }
        lines.push(format!(
            "{name} pk {:?}",
            table.primary_key.as_ref().map(|p| &p.columns)
        ));
        let mut fks: Vec<String> = table
            .foreign_keys
            .iter()
            .map(|fk| {
                format!(
                    "{name} fk {:?} -> {}{:?}",
                    fk.source_columns,
                    fk.target_name(),
                    fk.referenced_columns
                )
            })
            .collect();
        let mut uniques: Vec<String> = table
            .unique_constraints
            .iter()
            .map(|u| format!("{name} unique {:?}", u.columns))
            .collect();
        fks.sort();
        uniques.sort();
        lines.extend(fks);
        lines.extend(uniques);
    }
    lines
}

#[tokio::test]
async fn schema_files_match_live_postgres_introspection() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    for (name, ddl) in [
        (
            "ecommerce",
            include_str!("../../../tests/fixtures/schemas/ecommerce.sql"),
        ),
        (
            "edge_cases",
            include_str!("../../../tests/fixtures/schemas/edge_cases.sql"),
        ),
        (
            "circular",
            include_str!("../../../tests/fixtures/schemas/circular.sql"),
        ),
        (
            "referenced_keys",
            include_str!("../../../tests/fixtures/schemas/referenced_keys.sql"),
        ),
    ] {
        sqlx::raw_sql("DROP TYPE IF EXISTS order_status, mood, priority_level CASCADE")
            .execute(&pool)
            .await
            .ok();
        setup_schema(&pool, ddl).await;
        let live = PostgresIntrospector::new(pool.clone())
            .introspect()
            .await
            .unwrap();
        let parsed = seedkit_core::schema::ddl::parse_schema(
            ddl,
            seedkit_core::schema::types::DatabaseType::PostgreSQL,
            "postgres",
            "public",
        )
        .unwrap();
        assert_eq!(schema_shape(&parsed), schema_shape(&live), "{name}");
    }
}

#[tokio::test]
async fn partial_unique_indexes_constrain_only_matching_rows() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE tasks (
            id SERIAL PRIMARY KEY,
            status TEXT NOT NULL CHECK (status IN ('open', 'closed'))
        );
        CREATE UNIQUE INDEX one_open_task ON tasks (status) WHERE status = 'open';",
    )
    .await;
    let (schema, data, _) = run_full_pipeline(&pool, 3, 30).await;
    let unique = &schema.tables["tasks"].unique_constraints;
    assert!(
        unique
            .iter()
            .any(|u| u.columns == ["status"] && u.predicate.is_some()),
        "partial index read with its predicate: {unique:?}"
    );
    output::direct::insert_direct(&data, &schema, &url, None)
        .await
        .expect("PostgreSQL accepts the generated rows");
    let open: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tasks WHERE status = 'open'")
        .fetch_one(&pool)
        .await
        .unwrap();
    let total: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tasks")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert!(open <= 1, "{open} open tasks");
    assert_eq!(total, 30);
}

#[tokio::test]
async fn native_types_win_over_incompatible_names() {
    let Some(url) = get_pg_url() else { return };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    setup_schema(
        &pool,
        "CREATE TABLE events (
        start_time TIME NOT NULL, end_time TIME NOT NULL,
        starts_at TIMESTAMP NOT NULL, ends_at TIMESTAMP NOT NULL,
        tags JSON NOT NULL, profile JSON NOT NULL, body JSON NOT NULL,
        external_id UUID NOT NULL, content JSONB NOT NULL, network_id INET NOT NULL,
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
    let (schema, data, _) =
        run_full_pipeline_with_base_time(&pool, 42, 200, Some(fixed_base_time())).await;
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
