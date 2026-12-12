//! Numeric CHECK constraints from a schema file are honored in every dialect.

use std::fs;
use std::process::Command;

use serde_json::Value;

#[test]
fn between_constraints_bound_generated_values_in_every_dialect() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::write(
        dir.join("schema.sql"),
        "CREATE TABLE venues (id INTEGER PRIMARY KEY, seats INT NOT NULL CHECK (seats BETWEEN 3 AND 6));\n",
    )
    .unwrap();

    for dialect in ["postgres", "mysql", "sqlite"] {
        let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir)
            .args([
                "generate",
                "--schema-file",
                "schema.sql",
                "--dialect",
                dialect,
            ])
            .args(["--rows", "50", "--seed", "42", "--format", "json"])
            .env_remove("DATABASE_URL")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let data: Value = serde_json::from_slice(&out.stdout).unwrap();
        let seats: Vec<i64> = data["venues"]
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["seats"].as_i64().unwrap())
            .collect();
        assert_eq!(seats.len(), 50);
        assert!(
            seats.iter().all(|s| (3..=6).contains(s)),
            "{dialect}: {seats:?}"
        );
    }
}

fn generate_json(schema: &str, rows: &str) -> Value {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::write(dir.join("schema.sql"), schema).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args([
            "generate",
            "--schema-file",
            "schema.sql",
            "--dialect",
            "sqlite",
        ])
        .args(["--rows", rows, "--seed", "42", "--format", "json"])
        .env_remove("DATABASE_URL")
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

fn column(data: &Value, table: &str, column: &str) -> Vec<f64> {
    data[table]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row[column].as_f64().unwrap())
        .collect()
}

#[test]
fn constraints_outrank_semantic_generators() {
    let data = generate_json(
        "CREATE TABLE people (
            id INTEGER PRIMARY KEY,
            age INT NOT NULL CHECK (age > 100)
        );
        CREATE TABLE students (
            id INTEGER PRIMARY KEY,
            age INT NOT NULL CHECK (age BETWEEN 3 AND 6)
        );
        CREATE TABLE drivers (
            id INTEGER PRIMARY KEY,
            age INT NOT NULL CHECK (age >= 21)
        );
        CREATE TABLE cars (
            id INTEGER PRIMARY KEY,
            price NUMERIC(10, 2) NOT NULL CHECK (price BETWEEN 1000 AND 2000)
        );
        CREATE TABLE stops (
            id INTEGER PRIMARY KEY,
            latitude NUMERIC(9, 6) NOT NULL CHECK (latitude BETWEEN 40 AND 41),
            longitude NUMERIC(9, 6) NOT NULL CHECK (longitude BETWEEN -74 AND -73)
        );",
        "60",
    );
    let within = |values: Vec<f64>, low: f64, high: f64, what: &str| {
        assert!(
            values.iter().all(|v| (low..=high).contains(v)),
            "{what}: {values:?}"
        );
    };
    within(column(&data, "people", "age"), 101.0, f64::MAX, "age > 100");
    within(
        column(&data, "students", "age"),
        3.0,
        6.0,
        "age BETWEEN 3 AND 6",
    );
    within(
        column(&data, "cars", "price"),
        1000.0,
        2000.0,
        "price BETWEEN 1000 AND 2000",
    );
    within(
        column(&data, "stops", "latitude"),
        40.0,
        41.0,
        "correlated latitude",
    );
    within(
        column(&data, "stops", "longitude"),
        -74.0,
        -73.0,
        "correlated longitude",
    );

    // Where the realistic range fits the constraint, it is kept: adult ages,
    // not values spread up to some arbitrary ceiling.
    let drivers = column(&data, "drivers", "age");
    within(drivers.clone(), 21.0, 90.0, "age >= 21 stays realistic");
    // Out-of-range ages are drawn near the bound, not thousands above it.
    assert!(column(&data, "people", "age").iter().all(|a| *a <= 201.0));
}
