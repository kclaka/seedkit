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
    // (schema, seedkit.toml, whether SeedKit could still use domains-v6)
    for (schema, config, v6) in [
        (check("DATE", "TIMESTAMP", guarded), "", false),
        (check("TIMESTAMP", "DATE", guarded), "", false),
        (
            check(
                "INTEGER",
                "INTEGER",
                "b IS NULL OR CAST(a AS TEXT) < CAST(b AS TEXT)",
            ),
            "",
            false,
        ),
        // Configured literals stay text, which the engine does not order.
        (check("DATE", "DATE", guarded), text_values, true),
        // Released generators never compared these types either.
        (check("DATE", "TIMESTAMP", "a < b"), "", false),
    ] {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("schema.sql"), &schema).unwrap();
        fs::write(dir.path().join("seedkit.toml"), config).unwrap();
        let plan = String::from_utf8(run(
            &dir,
            "postgres",
            &["plan", "--rows", "10", "--seed", "42"],
        ))
        .unwrap();
        assert!(plan.contains(WARNING), "{schema} {config}\n{plan}");
        generate(&dir, "postgres", "json");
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

#[test]
fn released_locks_keep_their_output_and_schema_hash() {
    // Captured with the v2.6.0 release, which left this check to the database.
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
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("schema.sql"), SCHEMA).unwrap();
        generate(&dir, dialect, "sql");
        let mut lock = lock(&dir);
        assert_eq!(lock["schema_hash"], schema_hash, "{dialect}");
        // Versions that validate row checks must still ignore this one.
        for version in ["constraints-v4", "semantics-v5"] {
            lock["generator_version"] = version.into();
            fs::write(
                dir.path().join("seedkit.lock"),
                serde_json::to_vec(&lock).unwrap(),
            )
            .unwrap();
            for (format, expected) in [("sql", sql), ("json", JSON)] {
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
}
