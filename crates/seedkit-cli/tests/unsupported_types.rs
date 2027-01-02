//! Column types SeedKit has no generator for (#118). A word in a geometry
//! or vector column only fails later, in the database, with an error that
//! doesn't name the cause.
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{fs, path::Path, process::Command, process::Output};

const PG_OPTIONAL: &str =
    "CREATE TABLE places (name TEXT NOT NULL, area BOX, tags HSTORE, embedding VECTOR(3), geom GEOMETRY(Point, 4326));";
const MYSQL_OPTIONAL: &str =
    "CREATE TABLE places (name VARCHAR(40) NOT NULL, geo POINT, shape GEOMETRY);";

fn seedkit(dir: &Path, dialect: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .env_remove("DATABASE_URL")
        .args(args)
        .args(["--schema-file", "schema.sql", "--dialect", dialect])
        .output()
        .unwrap()
}

fn project(schema: &str, config: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), schema).unwrap();
    if !config.is_empty() {
        fs::write(dir.path().join("seedkit.toml"), config).unwrap();
    }
    dir
}

const GENERATE: [&str; 9] = [
    "generate",
    "--rows",
    "20",
    "--seed",
    "42",
    "--as-of",
    "2026-01-01",
    "--format",
    "json",
];

fn rows(dir: &Path, dialect: &str) -> Vec<Value> {
    let out = seedkit(dir, dialect, &GENERATE);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let data: Value = serde_json::from_slice(&out.stdout).unwrap();
    data["places"].as_array().unwrap().clone()
}

fn lock(dir: &Path) -> Value {
    serde_json::from_slice(&fs::read(dir.join("seedkit.lock")).unwrap()).unwrap()
}

fn text(out: &Output) -> String {
    String::from_utf8_lossy(&out.stdout).into_owned() + &String::from_utf8_lossy(&out.stderr)
}

#[test]
fn optional_columns_of_these_types_are_left_empty() {
    for (schema, dialect, columns) in [
        (
            PG_OPTIONAL,
            "postgres",
            &["area", "tags", "embedding", "geom"][..],
        ),
        (MYSQL_OPTIONAL, "mysql", &["geo", "shape"][..]),
    ] {
        let dir = project(schema, "");
        for row in rows(dir.path(), dialect) {
            assert!(row["name"].is_string(), "{row}");
            for column in columns {
                assert!(row[*column].is_null(), "{dialect} {column}: {row}");
            }
        }
        assert_eq!(
            lock(dir.path())["generator_version"],
            "names-v8",
            "{dialect}"
        );
        // The plan says which columns it is leaving alone, and still passes.
        let plan = seedkit(dir.path(), dialect, &["plan", "--rows", "20"]);
        let report = text(&plan);
        assert!(plan.status.success(), "{report}");
        for column in columns {
            assert!(
                report.contains(&format!("places.{column} has type")),
                "{dialect} {column}: {report}"
            );
        }
        assert!(report.contains("no generator"), "{report}");
    }
}

#[test]
fn a_column_with_a_default_is_left_to_its_default() {
    let dir = project(
        "CREATE TABLE places (name TEXT NOT NULL, area BOX NOT NULL DEFAULT '((0,0),(1,1))');",
        "",
    );
    for row in rows(dir.path(), "postgres") {
        // Omitted, so the database applies the default.
        assert!(row.get("area").is_none(), "{row}");
    }
}

#[test]
fn a_required_column_stops_the_run_and_says_what_to_do() {
    for (schema, dialect, column, kind, hint) in [
        (
            "CREATE TABLE places (name TEXT NOT NULL, embedding VECTOR(3) NOT NULL);",
            "postgres",
            "embedding",
            "vector",
            r#"[columns."places.embedding"]"#,
        ),
        (
            "CREATE TABLE places (name VARCHAR(40) NOT NULL, geo POINT NOT NULL);",
            "mysql",
            "geo",
            "point",
            "a default",
        ),
    ] {
        let dir = project(schema, "");
        let out = seedkit(dir.path(), dialect, &GENERATE);
        let message = text(&out);
        assert!(!out.status.success(), "{message}");
        assert!(
            message.contains(&format!("places.{column} has type {kind}")),
            "{message}"
        );
        assert!(message.contains(hint), "{message}");
        assert!(out.stdout.is_empty(), "no rows are written");
        assert!(!dir.path().join("seedkit.lock").exists());

        let plan = seedkit(dir.path(), dialect, &["plan", "--rows", "20"]);
        let report = text(&plan);
        assert!(!plan.status.success(), "{report}");
        assert!(
            report.contains(&format!("places.{column} has type {kind}")),
            "{report}"
        );
    }
}

#[test]
fn configured_values_fill_the_column() {
    let dir = project(
        "CREATE TABLE places (name TEXT NOT NULL, embedding VECTOR(3) NOT NULL);",
        "[columns.\"places.embedding\"]\nvalues = [\"[1,2,3]\", \"[4,5,6]\"]\n",
    );
    for row in rows(dir.path(), "postgres") {
        assert!(
            matches!(row["embedding"].as_str(), Some("[1,2,3]" | "[4,5,6]")),
            "{row}"
        );
    }
    let plan = seedkit(dir.path(), "postgres", &["plan", "--rows", "20"]);
    assert!(plan.status.success(), "{}", text(&plan));
    assert!(!text(&plan).contains("no generator"), "{}", text(&plan));
}

#[test]
fn types_that_take_text_keep_their_values() {
    // An unfamiliar type is not assumed to be unusable.
    let dir = project(
        "CREATE TABLE places (email CITEXT NOT NULL, search TSVECTOR NOT NULL, path LTREE NOT NULL, spot POINT NOT NULL);",
        "",
    );
    for row in rows(dir.path(), "postgres") {
        for column in ["email", "search", "path", "spot"] {
            assert!(row[column].is_string(), "{column}: {row}");
        }
    }
}

#[test]
fn released_locks_keep_their_output_and_schema_hash() {
    // v2.8.0 filled these columns with a word, or a point literal in MySQL.
    for (schema, dialect, schema_hash, json) in [
        (
            PG_OPTIONAL,
            "postgres",
            "d4b6cc249f204d4b12304e9e4a5ede83f8d9f1315a2310ad83f7f10d3fb96243",
            "f31f5298231c14df1890492bb1bb2f9aa48da904733f317d5e2c862bc1d13d41",
        ),
        (
            MYSQL_OPTIONAL,
            "mysql",
            "60f456edb6d214b1cf01d1cd8b511b0af1404055020b9b4319fd868c8af2f34f",
            "34f4266ca0005c46cbc9c7186b98290a98e62173b25b6efd8103a39ecb9a9166",
        ),
    ] {
        let dir = project(schema, "");
        rows(dir.path(), dialect);
        let path = dir.path().join("seedkit.lock");
        let mut lock = lock(dir.path());
        assert_eq!(lock["schema_hash"], schema_hash, "{dialect}");
        lock["generator_version"] = "fields-v2".into();
        fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
        let replay = seedkit(
            dir.path(),
            dialect,
            &["generate", "--from-lock", "--format", "json"],
        );
        assert!(replay.status.success(), "{}", text(&replay));
        assert_eq!(
            hex::encode(Sha256::digest(&replay.stdout)),
            json,
            "{dialect}"
        );
    }
}
