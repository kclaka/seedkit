//! `--include-keys`: JSON and CSV exports carry the keys the database would
//! assign, so the child rows' references resolve inside the file (#116).
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, fs, path::Path, process::Command, process::Output};

const LIBRARY: &str = "CREATE TABLE authors (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL
);
CREATE TABLE books (
    id SERIAL PRIMARY KEY,
    author_id INTEGER NOT NULL REFERENCES authors(id),
    pages INTEGER NOT NULL
);";

fn seedkit(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .env_remove("DATABASE_URL")
        .args(["generate", "--seed", "42", "--as-of", "2026-01-01"])
        .args(["--schema-file", "schema.sql", "--dialect", "postgres"])
        .args(args)
        .output()
        .unwrap()
}

fn project(schema: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), schema).unwrap();
    dir
}

fn stdout(out: Output) -> Vec<u8> {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

fn json(dir: &Path, args: &[&str]) -> Value {
    serde_json::from_slice(&stdout(seedkit(dir, args))).unwrap()
}

fn ids(rows: &Value, column: &str) -> Vec<i64> {
    rows.as_array()
        .unwrap()
        .iter()
        .map(|row| row[column].as_i64().unwrap_or_else(|| panic!("{row}")))
        .collect()
}

#[test]
fn json_rows_carry_the_keys_their_children_reference() {
    let dir = project(LIBRARY);
    let args = ["--rows", "20", "--format", "json", "--include-keys"];
    let text = String::from_utf8(stdout(seedkit(dir.path(), &args))).unwrap();
    let data: Value = serde_json::from_str(&text).unwrap();
    // Numbered as an empty database assigns them, in row order.
    assert_eq!(ids(&data["authors"], "id"), (1..=20).collect::<Vec<_>>());
    assert_eq!(ids(&data["books"], "id"), (1..=20).collect::<Vec<_>>());
    let authors: BTreeSet<_> = ids(&data["authors"], "id").into_iter().collect();
    assert!(ids(&data["books"], "author_id")
        .iter()
        .all(|id| authors.contains(id)));
    // The key sits where the table declares it.
    let books = &text[text.find("\"books\"").unwrap()..];
    let position = |key: &str| books.find(&format!("\"{key}\":")).unwrap();
    assert!(position("id") < position("author_id") && position("author_id") < position("pages"));
}

#[test]
fn exports_without_the_flag_are_unchanged() {
    // The JSON export v2.8.0 wrote for LIBRARY with 20 rows.
    const RELEASED: &str = "75ae82a5cbed80b9e13feab5460ba5c683c68dff8137e60d2816a4aa06a11633";
    let dir = project(LIBRARY);
    let bytes = stdout(seedkit(dir.path(), &["--rows", "20", "--format", "json"]));
    assert_eq!(hex::encode(Sha256::digest(&bytes)), RELEASED);
    let data: Value = serde_json::from_slice(&bytes).unwrap();
    assert!(data["authors"][0].get("id").is_none());
}

#[test]
fn csv_files_and_directories_carry_the_keys() {
    let dir = project(LIBRARY);
    let single = String::from_utf8(stdout(seedkit(
        dir.path(),
        &["--rows", "3", "--format", "csv", "--include-keys"],
    )))
    .unwrap();
    assert!(single.contains("# Table: authors\nid,name\n1,"), "{single}");
    assert!(
        single.contains("# Table: books\nid,author_id,pages\n1,"),
        "{single}"
    );

    let out = seedkit(
        dir.path(),
        &[
            "--rows",
            "3",
            "--format",
            "csv",
            "--output",
            "seed/",
            "--include-keys",
        ],
    );
    stdout(out);
    let books = fs::read_to_string(dir.path().join("seed/books.csv")).unwrap();
    let mut lines = books.lines();
    assert_eq!(lines.next(), Some("id,author_id,pages"));
    assert!(lines.next().unwrap().starts_with("1,"), "{books}");
}

#[test]
fn large_exports_number_keys_across_batches() {
    // More than one 1,000-row batch, written straight to a file.
    let dir = project(LIBRARY);
    stdout(seedkit(
        dir.path(),
        &["--rows", "2500", "--output", "seed.json", "--include-keys"],
    ));
    let data: Value =
        serde_json::from_slice(&fs::read(dir.path().join("seed.json")).unwrap()).unwrap();
    assert_eq!(ids(&data["books"], "id"), (1..=2500).collect::<Vec<_>>());
    // A replay with the flag writes the same file.
    let replay = stdout(
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .env_remove("DATABASE_URL")
            .args([
                "generate",
                "--from-lock",
                "--format",
                "json",
                "--include-keys",
            ])
            .args(["--schema-file", "schema.sql", "--dialect", "postgres"])
            .output()
            .unwrap(),
    );
    assert_eq!(replay, fs::read(dir.path().join("seed.json")).unwrap());
}

#[test]
fn circular_references_resolve_to_keys_in_the_file() {
    let dir = project(
        "CREATE TABLE departments (id SERIAL PRIMARY KEY, name TEXT NOT NULL, manager_id INTEGER);
         CREATE TABLE employees (id SERIAL PRIMARY KEY, department_id INTEGER NOT NULL REFERENCES departments(id));
         ALTER TABLE departments ADD FOREIGN KEY (manager_id) REFERENCES employees(id);",
    );
    let data = json(
        dir.path(),
        &["--rows", "10", "--format", "json", "--include-keys"],
    );
    let employees: BTreeSet<_> = ids(&data["employees"], "id").into_iter().collect();
    assert_eq!(employees.len(), 10);
    let updates = data["_deferred_updates"].as_array().unwrap();
    assert!(!updates.is_empty());
    for update in updates {
        assert!(
            employees.contains(&update["value"].as_i64().unwrap()),
            "{update}"
        );
    }
}

#[test]
fn the_flag_is_refused_where_the_database_assigns_the_keys() {
    let dir = project(LIBRARY);
    for args in [
        ["--rows", "3", "--format", "sql", "--include-keys"].as_slice(),
        ["--rows", "3", "--output", "seed.sql", "--include-keys"].as_slice(),
    ] {
        let out = seedkit(dir.path(), args);
        let stderr = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success(), "{stderr}");
        assert!(
            stderr.contains("--include-keys applies to JSON and CSV"),
            "{stderr}"
        );
        assert!(!dir.path().join("seed.sql").exists());
        assert!(!dir.path().join("seedkit.lock").exists());
    }
}
