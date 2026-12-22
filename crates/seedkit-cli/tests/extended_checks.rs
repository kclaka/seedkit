//! CHECK forms that released generators left to the database: column orders
//! that allow equal values, and minimum lengths written with `>=`.
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs,
    process::{Command, Output},
};

const ORDER: &str = "CREATE TABLE booking (
    price_cents INTEGER NOT NULL,
    discount_cents INTEGER NOT NULL,
    joined DATE NOT NULL,
    left_on DATE,
    CHECK (discount_cents <= price_cents),
    CHECK (left_on IS NULL OR left_on >= joined)
);";

const LENGTH: &str = "CREATE TABLE member (
    nick VARCHAR(40) NOT NULL,
    bio TEXT NOT NULL,
    CHECK (char_length(nick) >= 6),
    CHECK (3 <= length(bio))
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
            "200",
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

fn rows(dir: &tempfile::TempDir, dialect: &str, table: &str) -> Vec<Value> {
    let data: Value = serde_json::from_slice(&generate(dir, dialect, "json")).unwrap();
    data[table].as_array().unwrap().clone()
}

#[test]
fn fresh_plans_honor_column_orders_that_allow_equal_values() {
    for dialect in ["postgres", "mysql", "sqlite"] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("schema.sql"), ORDER).unwrap();
        let rows = rows(&dir, dialect, "booking");
        assert_eq!(rows.len(), 200);
        for row in &rows {
            assert!(
                row["discount_cents"].as_i64() <= row["price_cents"].as_i64(),
                "{dialect}: {row}"
            );
            if !row["left_on"].is_null() {
                // ISO dates compare chronologically as strings.
                assert!(
                    row["left_on"].as_str() >= row["joined"].as_str(),
                    "{dialect}: {row}"
                );
            }
        }
        assert_eq!(lock(&dir)["generator_version"], "checks-v7", "{dialect}");
    }
}

#[test]
fn fresh_plans_honor_minimum_lengths_written_with_greater_or_equal() {
    for dialect in ["postgres", "mysql", "sqlite"] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("schema.sql"), LENGTH).unwrap();
        for row in rows(&dir, dialect, "member") {
            assert!(
                row["nick"].as_str().unwrap().chars().count() >= 6,
                "{dialect}: {row}"
            );
            assert!(
                row["bio"].as_str().unwrap().chars().count() >= 3,
                "{dialect}: {row}"
            );
        }
        assert_eq!(lock(&dir)["generator_version"], "checks-v7", "{dialect}");
    }
}

#[test]
fn plans_stop_warning_about_checks_seedkit_now_validates() {
    const WARNING: &str = "only the database can validate";
    for schema in [ORDER, LENGTH] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("schema.sql"), schema).unwrap();
        let plan = String::from_utf8(run(
            &dir,
            "postgres",
            &["plan", "--rows", "10", "--seed", "42"],
        ))
        .unwrap();
        assert!(!plan.contains(WARNING), "{plan}");
    }
}

/// Replays a lock pinned to the generator v2.7.0 chose and compares the
/// export with bytes captured from that release.
fn assert_released(schema: &str, dialect: &str, released: &str, schema_hash: &str, sql: &str) {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), schema).unwrap();
    generate(&dir, dialect, "sql");
    let mut lock = lock(&dir);
    assert_eq!(lock["schema_hash"], schema_hash, "{dialect}");
    lock["generator_version"] = released.into();
    fs::write(
        dir.path().join("seedkit.lock"),
        serde_json::to_vec(&lock).unwrap(),
    )
    .unwrap();
    let bytes = run(
        &dir,
        dialect,
        &["generate", "--from-lock", "--format", "sql"],
    );
    assert_eq!(hex::encode(Sha256::digest(bytes)), sql, "{dialect}");
}

#[test]
fn released_locks_keep_their_output_and_schema_hash() {
    // v2.7.0 left these checks to the database.
    for (schema, dialect, released, schema_hash, sql) in RELEASED {
        assert_released(schema, dialect, released, schema_hash, sql);
    }
}

const RELEASED: [(&str, &str, &str, &str, &str); 6] = [
    (
        ORDER,
        "postgres",
        "constraints-v4",
        "f750be87fd784fe54efc0b395e181486ad9f2d903afd4e5dd33d92ee70390107",
        "25eef6eed339af159f69480858cb0c54a86e61bf51c7a01a75c114482d95c467",
    ),
    (
        ORDER,
        "mysql",
        "constraints-v4",
        "43f175ec51e2eef87f50215e6bf5c930557ceea18212a348d39489f713fdd30f",
        "5382142d2880a3deb78b75979d963246ccd75ba9bed9a184ea0bfc04174870da",
    ),
    (
        ORDER,
        "sqlite",
        "constraints-v4",
        "548c955d45a79dec6429ef6e1f28fa1304bc46e23aaedb2fb3ec1e6bf573997a",
        "2a5d7e0a0f65ef8f17bff09a64fdba38fd654dbc2067975c820b004cc4b79f94",
    ),
    (
        LENGTH,
        "postgres",
        "fields-v2",
        "884e5c22e70d895809d922eb838d16e539c0b2b64ec3ab1da6985eb40d274472",
        "b3ba02bc2fc68036631ecd60b07c56e7f4294c45f3e72d98d0ea56024494370f",
    ),
    (
        LENGTH,
        "mysql",
        "fields-v2",
        "f0fb6580fbe704ad38cef42ebf9c4a11c7ac1f3eaf5eab7612333546da497891",
        "7ee717bcf0e3e1122e2dd99e3b01e0d144e99b55cde02f163becdf24f140c50b",
    ),
    (
        LENGTH,
        "sqlite",
        "fields-v2",
        "a64e278f6a1c519653aa76d08e66713103df663bcfdf986e3f7c2a4840e6b74b",
        "4ea3da7894bf42b7705103c971e4f2286f2c9b3da5b2a508d78f130e1c83d929",
    ),
];
