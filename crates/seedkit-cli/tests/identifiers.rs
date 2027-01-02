//! Gender, SSN, IBAN and card number columns (#121). The values are
//! well-formed and deliberately fake.
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{collections::BTreeSet, fs, path::Path, process::Command, process::Output};

const PEOPLE: &str = "CREATE TABLE people (
    gender TEXT NOT NULL,
    ssn TEXT NOT NULL,
    iban TEXT NOT NULL,
    credit_card TEXT NOT NULL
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

/// The values generated for each column of the schema's only table.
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

fn column(rows: &[Value], name: &str) -> Vec<String> {
    rows.iter()
        .map(|row| {
            row[name]
                .as_str()
                .unwrap_or_else(|| panic!("{row}"))
                .to_owned()
        })
        .collect()
}

fn digits(text: &str) -> Vec<u32> {
    text.chars().map(|c| c.to_digit(10).unwrap()).collect()
}

/// The check every payment card number passes.
fn luhn(number: &str) -> bool {
    let sum: u32 = digits(number)
        .iter()
        .rev()
        .enumerate()
        .map(|(i, &d)| match (i % 2, d * 2) {
            (0, _) => d,
            (_, doubled) if doubled > 9 => doubled - 9,
            (_, doubled) => doubled,
        })
        .sum();
    sum.is_multiple_of(10)
}

/// ISO 13616: move the first four characters to the end, read letters as
/// 10 to 35, and the number leaves a remainder of 1 when divided by 97.
fn iban_checks(iban: &str) -> bool {
    let rearranged = format!("{}{}", &iban[4..], &iban[..4]);
    rearranged
        .chars()
        .flat_map(|c| {
            c.to_digit(36)
                .unwrap()
                .to_string()
                .chars()
                .collect::<Vec<_>>()
        })
        .fold(0u32, |rem, c| (rem * 10 + c.to_digit(10).unwrap()) % 97)
        == 1
}

#[test]
fn genders_come_from_a_short_list() {
    let (rows, lock) = generate(PEOPLE);
    let genders: BTreeSet<_> = column(&rows, "gender").into_iter().collect();
    assert_eq!(
        genders.iter().map(String::as_str).collect::<Vec<_>>(),
        ["female", "male", "non-binary"]
    );
    assert_eq!(lock["generator_version"], "identifiers-v9");
}

#[test]
fn ssns_are_well_formed_and_never_issued() {
    let (rows, _) = generate(PEOPLE);
    for ssn in column(&rows, "ssn") {
        let parts: Vec<_> = ssn.split('-').collect();
        let [area, group, serial] = parts.as_slice() else {
            panic!("{ssn}")
        };
        assert!(
            (area.len(), group.len(), serial.len()) == (3, 2, 4),
            "{ssn}"
        );
        // The Social Security Administration never assigns areas 900 to 999.
        assert!(area.starts_with('9'), "{ssn}");
        assert!(*group != "00" && *serial != "0000", "{ssn}");
        assert!(
            ssn.replace('-', "").chars().all(|c| c.is_ascii_digit()),
            "{ssn}"
        );
    }
}

#[test]
fn ibans_have_a_valid_checksum_and_a_bank_that_does_not_exist() {
    let (rows, _) = generate(PEOPLE);
    let ibans = column(&rows, "iban");
    for iban in &ibans {
        assert!(iban_checks(iban), "{iban}");
        assert!(
            (iban.starts_with("DE") && iban.len() == 22 && &iban[4..12] == "00000000")
                || (iban.starts_with("GB") && iban.len() == 22 && &iban[4..8] == "TEST"),
            "{iban}"
        );
    }
    assert!(ibans.iter().collect::<BTreeSet<_>>().len() > 190);
}

#[test]
fn card_numbers_pass_the_luhn_check_and_use_test_prefixes() {
    for name in [
        "credit_card",
        "card_number",
        "cc_number",
        "creditCardNumber",
        "creditcardnumber",
    ] {
        // Quoted, so PostgreSQL keeps the capitals.
        let (rows, lock) = generate(&format!(
            "CREATE TABLE payments (\"{name}\" TEXT NOT NULL);"
        ));
        for number in column(&rows, name) {
            assert_eq!(number.len(), 16, "{name}: {number}");
            assert!(luhn(&number), "{name}: {number}");
            // Prefixes card networks publish for testing.
            assert!(
                ["424242", "400000", "555555", "222300"].contains(&&number[..6]),
                "{name}: {number}"
            );
        }
        assert_eq!(lock["generator_version"], "identifiers-v9", "{name}");
    }
}

#[test]
fn short_and_unique_columns_still_get_usable_values() {
    let (rows, _) = generate(
        "CREATE TABLE people (gender CHAR(1) NOT NULL, ssn CHAR(9) NOT NULL UNIQUE, sex VARCHAR(10) NOT NULL);",
    );
    for gender in column(&rows, "gender") {
        assert!(matches!(gender.as_str(), "f" | "m" | "n"), "{gender}");
    }
    assert!(column(&rows, "sex").iter().all(|s| s.len() <= 10));
    let ssns = column(&rows, "ssn");
    for ssn in &ssns {
        // Nine characters hold the digits without their dashes.
        assert!(ssn.len() == 9 && ssn.starts_with('9'), "{ssn}");
        assert!(ssn.chars().all(|c| c.is_ascii_digit()), "{ssn}");
    }
    assert_eq!(ssns.iter().collect::<BTreeSet<_>>().len(), 200);
}

#[test]
fn a_check_list_still_decides_the_values() {
    let (rows, _) =
        generate("CREATE TABLE people (gender TEXT NOT NULL CHECK (gender IN ('M', 'F', 'X')));");
    assert!(column(&rows, "gender")
        .iter()
        .all(|g| matches!(g.as_str(), "M" | "F" | "X")));
}

#[test]
fn introspect_names_the_types() {
    let dir = project(PEOPLE);
    let report = String::from_utf8(seedkit(dir.path(), &["introspect"]).stdout).unwrap();
    for name in ["Gender", "Ssn", "Iban", "CreditCardNumber"] {
        assert!(report.contains(name), "{name} missing from\n{report}");
    }
}

#[test]
fn other_schemas_keep_the_generator_they_had() {
    let (_, lock) = generate("CREATE TABLE products (name TEXT NOT NULL);");
    assert_eq!(lock["generator_version"], "names-v8");
    let (_, lock) = generate("CREATE TABLE notes (body TEXT NOT NULL);");
    assert_eq!(lock["generator_version"], "fields-v2");
    // A number is not a card or an account, whatever the column is called.
    let (rows, lock) = generate("CREATE TABLE t (ssn INTEGER NOT NULL, gender BOOLEAN NOT NULL);");
    assert!(rows[0]["ssn"].is_i64() && rows[0]["gender"].is_boolean());
    assert_ne!(lock["generator_version"], "identifiers-v9");
}

#[test]
fn released_locks_keep_their_output_and_schema_hash() {
    // v2.9.0 filled all four columns with lorem words.
    let dir = project(PEOPLE);
    assert!(seedkit(dir.path(), &GENERATE).status.success());
    let path = dir.path().join("seedkit.lock");
    let mut lock = lock(dir.path());
    assert_eq!(
        lock["schema_hash"],
        "57791a62a912330b7d36fe3c28be5adbe916459b3a4198966cfc52ee301eb729"
    );
    lock["generator_version"] = "fields-v2".into();
    fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
    let replay = seedkit(dir.path(), &["generate", "--from-lock", "--format", "json"]);
    assert!(replay.status.success());
    assert_eq!(
        hex::encode(Sha256::digest(&replay.stdout)),
        "ae73bffd7394370ad0fa249fe5f0ccba729db77f5841ca2fd06719c4cba0c811"
    );
}
