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
