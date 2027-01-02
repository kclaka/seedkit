//! Numeric columns whose name says what range they hold: percentages,
//! weights and salaries (#123).
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{fs, path::Path, process::Command, process::Output};

const OFFERS: &str = "CREATE TABLE offers (
    percent_off INTEGER NOT NULL,
    discount_pct NUMERIC(5,2) NOT NULL,
    tax_percent REAL NOT NULL,
    weight_kg REAL NOT NULL,
    net_weight NUMERIC(6,2) NOT NULL,
    salary NUMERIC(9,2) NOT NULL,
    base_salary INTEGER NOT NULL,
    annual_income NUMERIC(7,2) NOT NULL,
    pct INTEGER NOT NULL
);";

fn seedkit(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .env_remove("DATABASE_URL")
        .args(args)
        .args(["--schema-file", "schema.sql", "--dialect", "postgres"])
        .output()
        .unwrap()
}

const GENERATE: [&str; 9] = [
    "generate",
    "--rows",
    "200",
    "--seed",
    "42",
    "--as-of",
    "2026-01-01",
    "--format",
    "json",
];

fn project(schema: &str) -> tempfile::TempDir {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), schema).unwrap();
    dir
}

fn lock(dir: &Path) -> Value {
    serde_json::from_slice(&fs::read(dir.join("seedkit.lock")).unwrap()).unwrap()
}

fn generate(schema: &str) -> (Vec<Value>, Value) {
    let dir = project(schema);
    let out = seedkit(dir.path(), &GENERATE);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let data: Value = serde_json::from_slice(&out.stdout).unwrap();
    let rows = data.as_object().unwrap().values().next().unwrap();
    (rows.as_array().unwrap().clone(), lock(dir.path()))
}

/// The smallest and largest value of a column.
fn range(rows: &[Value], column: &str) -> (f64, f64) {
    let values: Vec<f64> = rows
        .iter()
        .map(|row| row[column].as_f64().unwrap_or_else(|| panic!("{row}")))
        .collect();
    (
        values.iter().copied().fold(f64::INFINITY, f64::min),
        values.iter().copied().fold(f64::NEG_INFINITY, f64::max),
    )
}

#[test]
fn percentages_stay_between_0_and_100() {
    let (rows, lock) = generate(OFFERS);
    for column in ["percent_off", "discount_pct", "tax_percent", "pct"] {
        let (low, high) = range(&rows, column);
        assert!(low >= 0.0 && high <= 100.0, "{column}: {low} to {high}");
        // The whole range is used, not a sliver of it.
        assert!(low < 20.0 && high > 80.0, "{column}: {low} to {high}");
    }
    assert!(rows.iter().all(|row| row["percent_off"].is_i64()));
    assert_eq!(lock["generator_version"], "identifiers-v9");
}

#[test]
fn weights_are_plausible() {
    let (rows, _) = generate(OFFERS);
    for column in ["weight_kg", "net_weight"] {
        let (low, high) = range(&rows, column);
        assert!(low > 0.0 && high <= 150.0, "{column}: {low} to {high}");
    }
}

#[test]
fn salaries_look_like_salaries_where_the_column_has_room() {
    let (rows, _) = generate(OFFERS);
    for column in ["salary", "base_salary"] {
        let (low, high) = range(&rows, column);
        assert!(
            low >= 20_000.0 && high <= 250_000.0,
            "{column}: {low} to {high}"
        );
        assert!(high > 150_000.0, "{column}: {low} to {high}");
    }
    assert!(rows.iter().all(|row| row["base_salary"].is_i64()));
    // NUMERIC(7,2) holds at most 99,999.99.
    let (low, high) = range(&rows, "annual_income");
    assert!(low >= 20_000.0 && high < 100_000.0, "{low} to {high}");
}

#[test]
fn a_column_too_small_for_a_salary_still_gets_values_that_fit() {
    let (rows, _) =
        generate("CREATE TABLE staff (salary NUMERIC(5,2) NOT NULL, wage SMALLINT NOT NULL);");
    let (low, high) = range(&rows, "salary");
    assert!(low >= 0.0 && high <= 999.99, "{low} to {high}");
}

#[test]
fn roles_that_already_existed_fit_small_columns_too() {
    // v2.9.0 wrote prices up to 997.96 into NUMERIC(3,1), which holds 99.9.
    let (rows, lock) = generate(
        "CREATE TABLE items (price NUMERIC(3,1) NOT NULL, height NUMERIC(4,2) NOT NULL, weight NUMERIC(3,2) NOT NULL);",
    );
    for (column, largest) in [("price", 99.9), ("height", 99.99), ("weight", 9.99)] {
        let (low, high) = range(&rows, column);
        assert!(low >= 0.0 && high <= largest, "{column}: {low} to {high}");
    }
    assert_eq!(lock["generator_version"], "identifiers-v9");
    // A column with room keeps the generator it had.
    let (_, lock) = generate("CREATE TABLE items (price NUMERIC(10,2) NOT NULL);");
    assert_ne!(lock["generator_version"], "identifiers-v9");
}

#[test]
fn a_check_still_decides_the_range() {
    let (rows, _) = generate(
        "CREATE TABLE offers (percent_off INTEGER NOT NULL CHECK (percent_off BETWEEN 10 AND 20), salary INTEGER NOT NULL CHECK (salary <= 30000));",
    );
    let (low, high) = range(&rows, "percent_off");
    assert!(low >= 10.0 && high <= 20.0, "{low} to {high}");
    let (_, high) = range(&rows, "salary");
    assert!(high <= 30_000.0, "{high}");
}

#[test]
fn names_that_only_look_similar_are_left_alone() {
    // Text columns, and numbers whose name doesn't say percent, weight or pay.
    let (rows, lock) = generate(
        "CREATE TABLE t (weight_class TEXT NOT NULL, percentile_rank TEXT NOT NULL, rate INTEGER NOT NULL, weighting INTEGER NOT NULL);",
    );
    assert!(rows[0]["weight_class"].is_string() && rows[0]["percentile_rank"].is_string());
    assert_ne!(lock["generator_version"], "identifiers-v9");
}

#[test]
fn introspect_names_the_roles() {
    let dir = project(OFFERS);
    let report = String::from_utf8(seedkit(dir.path(), &["introspect"]).stdout).unwrap();
    let role = |column: &str| -> String {
        let line = report
            .lines()
            .find(|l| {
                l.trim_start_matches('|')
                    .trim()
                    .starts_with(&format!("{column} "))
            })
            .unwrap_or_else(|| panic!("{column} missing from\n{report}"));
        line.split('|').rev().nth(1).unwrap().trim().to_owned()
    };
    assert_eq!(role("percent_off"), "Percentage");
    assert_eq!(role("weight_kg"), "Weight");
    assert_eq!(role("base_salary"), "Salary");
}

#[test]
fn released_locks_keep_their_output_and_schema_hash() {
    // v2.9.0 drew these from the column type's whole range.
    let dir = project(OFFERS);
    assert!(seedkit(dir.path(), &GENERATE).status.success());
    let path = dir.path().join("seedkit.lock");
    let mut lock = lock(dir.path());
    assert_eq!(
        lock["schema_hash"],
        "a237d9be5891759325a85ada16fb4551d21360d884fc565bff5030e70bfc2189"
    );
    lock["generator_version"] = "constraints-v4".into();
    fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
    let replay = seedkit(dir.path(), &["generate", "--from-lock", "--format", "json"]);
    assert!(replay.status.success());
    assert_eq!(
        hex::encode(Sha256::digest(&replay.stdout)),
        "df93fd0d116386dd119e96bab3700651f3a8ca8c15b87b33f386fde3efc774c3"
    );
}
