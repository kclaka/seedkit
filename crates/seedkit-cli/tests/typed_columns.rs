//! Column types whose values need their own syntax, whatever the column is
//! called: PostgreSQL bit strings and `time with time zone`, MySQL `YEAR`.
use serde_json::Value;
use std::{fs, process::Command};

fn generate(schema: &str, dialect: &str) -> (Vec<Value>, Value) {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), schema).unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir.path())
        .env_remove("DATABASE_URL")
        .args(["generate", "--rows", "50", "--seed", "42", "--as-of"])
        .args(["2026-01-01", "--format", "json", "--schema-file"])
        .args(["schema.sql", "--dialect", dialect])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let data: Value = serde_json::from_slice(&out.stdout).unwrap();
    let lock: Value =
        serde_json::from_slice(&fs::read(dir.path().join("seedkit.lock")).unwrap()).unwrap();
    (data["t"].as_array().unwrap().clone(), lock)
}

fn is_time(text: &str) -> bool {
    chrono::NaiveTime::parse_from_str(text, "%H:%M:%S").is_ok()
}

#[test]
fn postgres_times_with_a_zone_get_times_whatever_the_column_is_called() {
    let (rows, lock) = generate(
        "CREATE TABLE t (tz TIMETZ NOT NULL, opens TIME WITH TIME ZONE NOT NULL);",
        "postgres",
    );
    for row in rows {
        for column in ["tz", "opens"] {
            assert!(is_time(row[column].as_str().unwrap()), "{row}");
        }
    }
    assert_eq!(lock["generator_version"], "checks-v7");
}

#[test]
fn postgres_varying_bit_strings_get_bits_within_their_length() {
    let (rows, lock) = generate(
        "CREATE TABLE t (mask BIT VARYING(5) NOT NULL, flags VARBIT NOT NULL);",
        "postgres",
    );
    for row in rows {
        let mask = row["mask"].as_str().unwrap();
        let flags = row["flags"].as_str().unwrap();
        assert!((1..=5).contains(&mask.len()), "{row}");
        assert!(!flags.is_empty(), "{row}");
        assert!(
            mask.chars()
                .chain(flags.chars())
                .all(|c| c == '0' || c == '1'),
            "{row}"
        );
    }
    assert_eq!(lock["generator_version"], "checks-v7");
}

#[test]
fn mysql_years_get_four_digit_years() {
    let (rows, lock) = generate("CREATE TABLE t (born YEAR NOT NULL);", "mysql");
    for row in rows {
        let year = row["born"].as_i64().unwrap_or_else(|| panic!("{row}"));
        assert!((1950..=2026).contains(&year), "{row}");
    }
    assert_eq!(lock["generator_version"], "checks-v7");
}

#[test]
fn schemas_without_these_types_keep_a_generator_older_releases_replay() {
    let (_, lock) = generate(
        "CREATE TABLE t (opens TIME NOT NULL, label TEXT);",
        "postgres",
    );
    assert_ne!(lock["generator_version"], "checks-v7");
}
