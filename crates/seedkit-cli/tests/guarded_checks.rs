//! An ordering CHECK guarded by `IS NULL` on a compared column (#110).
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs,
    process::{Command, Output},
};

const SCHEMA: &str = "CREATE TABLE staff (
    hired_on DATE NOT NULL,
    left_on DATE,
    CHECK (left_on IS NULL OR hired_on < left_on)
);";

fn run(dir: &tempfile::TempDir, dialect: &str, args: &[&str]) -> Vec<u8> {
    let out: Output = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir.path())
        .env_remove("DATABASE_URL")
        .args(args)
        .args(["--schema-file", "schema.sql", "--dialect", dialect])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

fn generate(dir: &tempfile::TempDir, dialect: &str, format: &str) -> Vec<u8> {
    run(
        dir,
        dialect,
        &[
            "generate",
            "--rows",
            "100",
            "--seed",
            "42",
            "--as-of",
            "2026-01-01",
            "--format",
            format,
        ],
    )
}

fn lock(dir: &tempfile::TempDir) -> Value {
    serde_json::from_slice(&fs::read(dir.path().join("seedkit.lock")).unwrap()).unwrap()
}

#[test]
fn fresh_plans_honor_null_guarded_ordering_checks() {
    let mixed_case = SCHEMA.replace("left_on IS NULL", "LEFT_ON IS NULL");
    for (schema, dialect) in [
        (SCHEMA, "postgres"),
        (SCHEMA, "mysql"),
        (SCHEMA, "sqlite"),
        (&mixed_case, "postgres"),
    ] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("schema.sql"), schema).unwrap();
        let data: Value = serde_json::from_slice(&generate(&dir, dialect, "json")).unwrap();
        let rows = data["staff"].as_array().unwrap();
        assert_eq!(rows.len(), 100);
        let ended: Vec<_> = rows.iter().filter(|r| !r["left_on"].is_null()).collect();
        // The guard must not be satisfied by leaving every end date empty.
        assert!(ended.len() > 50, "{dialect}: {} end dates", ended.len());
        for row in ended {
            // ISO dates compare chronologically as strings.
            assert!(
                row["hired_on"].as_str() < row["left_on"].as_str(),
                "{dialect}: {row}"
            );
        }
        assert_eq!(lock(&dir)["generator_version"], "domains-v6", "{dialect}");
    }
}

#[test]
fn plans_warn_when_seedkit_cannot_compare_the_values() {
    const WARNING: &str = "only the database can validate";
    let check = |a: &str, b: &str, rule: &str| {
        format!("CREATE TABLE staff (a {a} NOT NULL, b {b}, CHECK ({rule}));")
    };
    let guarded = "b IS NULL OR a < b";
    let text_values = "[columns.\"staff.a\"]\nvalues = [\"2025-06-01\"]\n\
                       [columns.\"staff.b\"]\nvalues = [\"2025-01-01\"]";
    let pg = "postgres";
    // (dialect, schema, seedkit.toml, whether SeedKit could still use domains-v6)
    for (dialect, schema, config, v6) in [
        (pg, check("DATE", "TIMESTAMP", guarded), "", false),
        (pg, check("TIMESTAMP", "DATE", guarded), "", false),
        (
            pg,
            check(
                "INTEGER",
                "INTEGER",
                "b IS NULL OR CAST(a AS TEXT) < CAST(b AS TEXT)",
            ),
            "",
            false,
        ),
        // Casts that drop part of a value or wrap it change the order.
        (
            pg,
            check(
                "TIMESTAMP",
                "TIMESTAMP",
                "b IS NULL OR CAST(a AS TIME) < CAST(b AS TIME)",
            ),
            "",
            false,
        ),
        (
            pg,
            check(
                "NUMERIC",
                "NUMERIC",
                "CAST(a AS INTEGER) < CAST(b AS INTEGER)",
            ),
            "",
            true,
        ),
        (
            "mysql",
            check(
                "INTEGER",
                "INTEGER",
                "CAST(a AS UNSIGNED) < CAST(b AS UNSIGNED)",
            ),
            "",
            true,
        ),
        // Configured literals stay text, which the engine does not order.
        (pg, check("DATE", "DATE", guarded), text_values, true),
        // Released generators never compared these types either.
        (pg, check("DATE", "TIMESTAMP", "a < b"), "", false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("schema.sql"), &schema).unwrap();
        fs::write(dir.path().join("seedkit.toml"), config).unwrap();
        let plan = String::from_utf8(run(
            &dir,
            dialect,
            &["plan", "--rows", "10", "--seed", "42"],
        ))
        .unwrap();
        assert!(plan.contains(WARNING), "{schema} {config}\n{plan}");
        generate(&dir, dialect, "json");
        if !v6 {
            assert_ne!(lock(&dir)["generator_version"], "domains-v6", "{schema}");
        }
    }
}

#[test]
fn plans_warn_only_when_the_lock_leaves_the_check_to_the_database() {
    const WARNING: &str = "only the database can validate";
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), SCHEMA).unwrap();
    let plan = |args: &[&str]| String::from_utf8(run(&dir, "postgres", args)).unwrap();
    let fresh = plan(&["plan", "--rows", "10", "--seed", "42"]);
    assert!(!fresh.contains(WARNING), "{fresh}");
    generate(&dir, "postgres", "sql");
    let mut lock = lock(&dir);
    lock["generator_version"] = "semantics-v5".into();
    fs::write(
        dir.path().join("seedkit.lock"),
        serde_json::to_vec(&lock).unwrap(),
    )
    .unwrap();
    let replay = plan(&["plan", "--from-lock"]);
    assert!(replay.contains(WARNING), "{replay}");
}

/// Replays a lock pinned to each released generator that validates row
/// checks, and compares the export with bytes captured from v2.6.0.
fn assert_released(schema: &str, dialect: &str, schema_hash: &str, sql: &str, json: &str) {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), schema).unwrap();
    generate(&dir, dialect, "sql");
    let mut lock = lock(&dir);
    assert_eq!(lock["schema_hash"], schema_hash, "{dialect}");
    for version in ["constraints-v4", "semantics-v5"] {
        lock["generator_version"] = version.into();
        fs::write(
            dir.path().join("seedkit.lock"),
            serde_json::to_vec(&lock).unwrap(),
        )
        .unwrap();
        for (format, expected) in [("sql", sql), ("json", json)] {
            let bytes = run(
                &dir,
                dialect,
                &["generate", "--from-lock", "--format", format],
            );
            assert_eq!(
                hex::encode(Sha256::digest(bytes)),
                expected,
                "{dialect} {version} {format}"
            );
        }
    }
}

#[test]
fn released_locks_keep_their_output_and_schema_hash() {
    // v2.6.0 left this check to the database.
    const JSON: &str = "121344d3ffc4f76ee45e87007f6cbee10f8f9cbbc855f4e7e361ed0e2818c4a8";
    for (dialect, schema_hash, sql) in [
        (
            "postgres",
            "63d44139f07f43dec342dbff7d9d5c9669c383870d570009ee18b005adbe877a",
            "161f675b57a97fd7e49d0f836aeb0eefc761bb9b2f82c48709ff2f6275e30146",
        ),
        (
            "mysql",
            "7896b0d736df2e05799f626dfa6257da0c701afc9669aef004f3759c1ad9e31b",
            "7017607984ca4057ea053ea8185b96f6fce46b6bbf7677a197edc51b88b97982",
        ),
        (
            "sqlite",
            "baa2ac73688a015daaf580193b6f250c37948a3e6da1d727e9efa06158cbf57d",
            "d3d33a4e3b1bbcf02b13de9a1f7848e530ab4898da2c638cf2cf2bfacb34dfc8",
        ),
    ] {
        assert_released(SCHEMA, dialect, schema_hash, sql, JSON);
    }
}

fn cast_schema(dialect: &str) -> String {
    let text = if dialect == "mysql" { "CHAR" } else { "TEXT" };
    format!("CREATE TABLE t (a INTEGER NOT NULL, b INTEGER, CHECK (CAST(a AS {text}) < CAST(b AS {text})));")
}

#[test]
fn released_locks_keep_their_rule_for_text_casts() {
    // v2.6.0 compared the integers themselves. Old locks keep doing so.
    const JSON: &str = "74be19565aed053aba500164af6b7ec309415c86509750dc45e0d51a1383acf3";
    for (dialect, schema_hash, sql) in [
        (
            "postgres",
            "e64542175991e1c960ca2c08c5e198a84089a3523f4c92890b32ce6581ab4667",
            "69e09f9147cd915db43b56338a08859e43ed391d599f56ed8849b51df3144f2f",
        ),
        (
            "mysql",
            "1c3cc1a3c3cd32f27ccabcd1ecef477e021cc2c594b52e5fde475874c311fd47",
            "ce7d907cda4025fe0baf3f7d145dbebe209e98d4f58406d0f39bcd8bfc512c48",
        ),
        (
            "sqlite",
            "3246354e4330edc2849e7c1b415031d267fdaaf535c3cb0cda7841d4926592db",
            "95ee7c9d779751db6a4eaaacdbc73498288d9f94c27988e8ee1f601ccc7b5b01",
        ),
    ] {
        assert_released(&cast_schema(dialect), dialect, schema_hash, sql, JSON);
    }
}

#[test]
fn text_casts_are_left_to_the_database_and_reported() {
    const WARNING: &str = "only the database can validate";
    for dialect in ["postgres", "mysql", "sqlite"] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("schema.sql"), cast_schema(dialect)).unwrap();
        let plan = |args: &[&str]| String::from_utf8(run(&dir, dialect, args)).unwrap();
        let fresh = plan(&["plan", "--rows", "10", "--seed", "42"]);
        assert!(fresh.contains(WARNING), "{dialect}: {fresh}");
        // New plans stop applying the numeric order.
        generate(&dir, dialect, "json");
        let mut lock = lock(&dir);
        assert_eq!(lock["generator_version"], "domains-v6", "{dialect}");
        // A released lock still applies it, and that does not validate the check.
        lock["generator_version"] = "semantics-v5".into();
        fs::write(
            dir.path().join("seedkit.lock"),
            serde_json::to_vec(&lock).unwrap(),
        )
        .unwrap();
        let replay = plan(&["plan", "--from-lock"]);
        assert!(replay.contains(WARNING), "{dialect}: {replay}");
    }
}

#[test]
fn postgres_quoted_guards_name_their_own_column() {
    // "B" is a third column. With it NULL, PostgreSQL accepts a = 2, b = 1,
    // so generating these values must not fail on `a < b`.
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("schema.sql"),
        r#"CREATE TABLE t (a INTEGER NOT NULL, b INTEGER NOT NULL, "B" INTEGER, CHECK ("B" IS NULL OR a < b));"#,
    )
    .unwrap();
    fs::write(
        dir.path().join("seedkit.toml"),
        "[columns.\"t.a\"]\nvalues = [2]\n[columns.\"t.b\"]\nvalues = [1]",
    )
    .unwrap();
    let plan = String::from_utf8(run(
        &dir,
        "postgres",
        &["plan", "--rows", "10", "--seed", "42"],
    ))
    .unwrap();
    assert!(plan.contains("only the database can validate"), "{plan}");
    let data: Value = serde_json::from_slice(&generate(&dir, "postgres", "json")).unwrap();
    assert_eq!(data["t"].as_array().unwrap().len(), 100);
}

#[test]
fn postgres_unquoted_operands_fold_to_their_column() {
    // Unquoted B names b. "B" is another column the check never reads.
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("schema.sql"),
        r#"CREATE TABLE staff (a INTEGER NOT NULL, b INTEGER, "B" INTEGER, CHECK (b IS NULL OR a < B));"#,
    )
    .unwrap();
    let data: Value = serde_json::from_slice(&generate(&dir, "postgres", "json")).unwrap();
    let rows = data["staff"].as_array().unwrap();
    let ended: Vec<_> = rows.iter().filter(|r| !r["b"].is_null()).collect();
    assert!(ended.len() > 50, "{} values of b", ended.len());
    for row in ended {
        assert!(row["a"].as_i64() < row["b"].as_i64(), "{row}");
    }
}

const COLLIDING: &str = r#"CREATE TABLE staff (a INTEGER NOT NULL, b INTEGER, "B" INTEGER, CHECK (a < B), CHECK (B > 0));"#;

#[test]
fn released_locks_keep_their_reading_of_unquoted_names() {
    // v2.6.0 read B as the column "B". Old locks keep doing so.
    assert_released(
        COLLIDING,
        "postgres",
        "91d65e0ab0f13ca1ebb03d50ae39a751e8d48202e09aba7334b01f10508f2ba4",
        "63391942e42a9e0ff3defcf788d9a03e00a3eef4ada90dd3a8fb69ea5db3ab4f",
        "7d629b87d72a70784a3fc892ddd91d7da8cf9bb50a9d026fba84b9bf47e4b069",
    );
}

#[test]
fn fresh_plans_read_unquoted_postgres_names_as_the_database_does() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), COLLIDING).unwrap();
    let data: Value = serde_json::from_slice(&generate(&dir, "postgres", "json")).unwrap();
    let rows = data["staff"].as_array().unwrap();
    let set: Vec<_> = rows.iter().filter(|r| !r["b"].is_null()).collect();
    assert!(set.len() > 50, "{} values of b", set.len());
    for row in set {
        let (a, b) = (row["a"].as_i64().unwrap(), row["b"].as_i64().unwrap());
        assert!(a < b && b > 0, "{row}");
    }
    assert_eq!(lock(&dir)["generator_version"], "domains-v6");
}
