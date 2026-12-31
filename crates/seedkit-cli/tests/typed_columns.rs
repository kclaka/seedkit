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
fn postgres_varying_bit_strings_without_a_length_get_one_bit() {
    // One bit fits whatever length the database enforces.
    let (rows, lock) = generate("CREATE TABLE t (flags VARBIT NOT NULL);", "postgres");
    for row in rows {
        assert!(matches!(row["flags"].as_str(), Some("0" | "1")), "{row}");
    }
    assert_eq!(lock["generator_version"], "checks-v7");
}

const BITS: &str =
    "CREATE TABLE t (flags BIT(8) NOT NULL, one BIT NOT NULL, mask BIT VARYING(5) NOT NULL, label TEXT);";

#[test]
fn postgres_bit_strings_in_a_schema_file_keep_their_declared_length() {
    // A schema file used to record BIT as boolean and drop every length (#117).
    let (rows, lock) = generate(BITS, "postgres");
    let bits = |row: &Value, column: &str| {
        let text = row[column]
            .as_str()
            .unwrap_or_else(|| panic!("{column} is not a bit string: {row}"))
            .to_owned();
        assert!(text.chars().all(|c| c == '0' || c == '1'), "{row}");
        text
    };
    let mut mask_lengths = std::collections::BTreeSet::new();
    for row in &rows {
        assert_eq!(bits(row, "flags").len(), 8, "{row}");
        assert_eq!(bits(row, "one").len(), 1, "{row}");
        mask_lengths.insert(bits(row, "mask").len());
    }
    // A varying string uses its range, not only one bit.
    assert_eq!(
        mask_lengths.into_iter().collect::<Vec<_>>(),
        [1, 2, 3, 4, 5]
    );
    assert_eq!(lock["generator_version"], "names-v8");
}

#[test]
fn released_locks_keep_their_booleans_for_schema_file_bit_columns() {
    use sha2::{Digest, Sha256};
    // v2.8.0: schema hash, generator and JSON export hash for `BITS`.
    const RELEASED: (&str, &str, &str) = (
        "7cf2e7f6a83e87265467b6a4d1505dad546cf230b812c066f5b941567d1e6aed",
        "checks-v7",
        "314bd8d8f304ff5a32c1ab1add455099128dc6211b7ceb134987ec08326ff874",
    );
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), BITS).unwrap();
    let run = |args: &[&str]| {
        let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .env_remove("DATABASE_URL")
            .args(args)
            .args(["--format", "json", "--schema-file", "schema.sql"])
            .args(["--dialect", "postgres"])
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        out.stdout
    };
    run(&[
        "generate",
        "--rows",
        "50",
        "--seed",
        "42",
        "--as-of",
        "2026-01-01",
    ]);
    let path = dir.path().join("seedkit.lock");
    let mut lock: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(lock["schema_hash"], RELEASED.0);
    lock["generator_version"] = RELEASED.1.into();
    fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
    let replay = run(&["generate", "--from-lock"]);
    assert_eq!(hex::encode(Sha256::digest(replay)), RELEASED.2);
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

fn seedkit(dir: &std::path::Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .env_remove("DATABASE_URL")
        .args(args)
        .args(["--schema-file", "schema.sql", "--dialect", "postgres"])
        .output()
        .unwrap()
}

#[test]
fn arrays_of_bit_strings_hold_bit_strings_of_the_declared_length() {
    let (rows, lock) = generate(
        "CREATE TABLE t (flags BIT(4)[] NOT NULL, masks BIT VARYING(3)[] NOT NULL);",
        "postgres",
    );
    let lengths = |row: &Value, column: &str| -> Vec<usize> {
        let items = row[column].as_array().unwrap_or_else(|| panic!("{row}"));
        assert!(!items.is_empty(), "{column} is empty: {row}");
        items
            .iter()
            .map(|item| {
                let text = item.as_str().unwrap_or_else(|| panic!("{row}"));
                assert!(text.chars().all(|c| c == '0' || c == '1'), "{row}");
                text.len()
            })
            .collect()
    };
    for row in &rows {
        assert!(lengths(row, "flags").iter().all(|&n| n == 4), "{row}");
        assert!(
            lengths(row, "masks").iter().all(|n| (1..=3).contains(n)),
            "{row}"
        );
    }
    assert_eq!(lock["generator_version"], "names-v8");
}

#[test]
fn introspect_shows_bit_strings_with_their_length() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("schema.sql"),
        "CREATE TABLE t (flags BIT(8), one BIT, mask BIT VARYING(5), open VARBIT, many BIT(4)[], done BOOLEAN);",
    )
    .unwrap();
    let out = seedkit(dir.path(), &["introspect"]);
    let report = String::from_utf8_lossy(&out.stdout);
    let shown = |column: &str| -> String {
        let line = report
            .lines()
            .find(|l| {
                l.trim_start_matches('|')
                    .trim()
                    .starts_with(&format!("{column} "))
            })
            .unwrap_or_else(|| panic!("{column} missing from\n{report}"));
        line.split('|').nth(2).unwrap().trim().to_owned()
    };
    assert_eq!(shown("flags"), "bit(8)");
    assert_eq!(shown("one"), "bit(1)");
    assert_eq!(shown("mask"), "bit varying(5)");
    assert_eq!(shown("open"), "bit varying");
    assert_eq!(shown("many"), "bit(4)[]");
    assert_eq!(shown("done"), "boolean");
}

#[test]
fn changing_a_declared_bit_length_is_schema_drift() {
    let dir = tempfile::tempdir().unwrap();
    let schema = dir.path().join("schema.sql");
    fs::write(&schema, "CREATE TABLE t (flags BIT(8) NOT NULL);").unwrap();
    let generated = seedkit(
        dir.path(),
        &["generate", "--rows", "3", "--seed", "1", "--format", "json"],
    );
    assert!(generated.status.success());
    assert!(seedkit(dir.path(), &["check"]).status.success());

    fs::write(&schema, "CREATE TABLE t (flags BIT(16) NOT NULL);").unwrap();
    let drift = seedkit(dir.path(), &["check"]);
    let report = String::from_utf8_lossy(&drift.stdout).into_owned()
        + &String::from_utf8_lossy(&drift.stderr);
    assert!(!drift.status.success(), "{report}");
    assert!(report.contains("bit(8) → bit(16)"), "{report}");
    // Replay refuses what check reports.
    let replay = seedkit(dir.path(), &["generate", "--from-lock", "--format", "json"]);
    assert!(!replay.status.success());

    // A lock from a release that did not record the length has nothing to
    // compare, so it still matches.
    let path = dir.path().join("seedkit.lock");
    let mut lock: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let column = &mut lock["schema_snapshot"]["tables"]["t"]["columns"]["flags"];
    assert_eq!(column["bit_length"], 8);
    column.as_object_mut().unwrap().remove("bit_length");
    lock["generator_version"] = "checks-v7".into();
    fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
    let old = seedkit(dir.path(), &["check"]);
    assert!(
        old.status.success(),
        "{}",
        String::from_utf8_lossy(&old.stderr)
    );
}
