//! Product names and city columns that stand alone (#137).
use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    collections::BTreeSet,
    fs,
    process::{Command, Output},
};

const SHOP: &str = "CREATE TABLE products (
    name TEXT NOT NULL,
    price_cents INTEGER NOT NULL
);
CREATE TABLE customers (
    email TEXT NOT NULL,
    city TEXT NOT NULL
);";

fn run(dir: &tempfile::TempDir, args: &[&str]) -> Vec<u8> {
    let out: Output = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir.path())
        .env_remove("DATABASE_URL")
        .args(args)
        .args(["--schema-file", "schema.sql", "--dialect", "postgres"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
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

fn lock(dir: &tempfile::TempDir) -> Value {
    serde_json::from_slice(&fs::read(dir.path().join("seedkit.lock")).unwrap()).unwrap()
}

/// The distinct values generated for `table.column`.
fn values(schema: &str, extra: &[&str], table: &str, column: &str) -> (BTreeSet<String>, Value) {
    let dir = project(schema);
    let data: Value = serde_json::from_slice(&run(&dir, &[&GENERATE[..], extra].concat())).unwrap();
    let values = data[table]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row[column].as_str().unwrap().to_owned())
        .collect();
    (values, lock(&dir))
}

/// Endings the composed city names carry, such as "Natalie ville".
fn composed_city(city: &str) -> bool {
    [
        " ville", " mouth", " berg", " bury", " fort", " view", " port", " chester", " stad",
    ]
    .iter()
    .any(|ending| city.ends_with(ending))
}

#[test]
fn product_tables_get_product_names() {
    for (schema, table, column) in [
        (SHOP, "products", "name"),
        (
            "CREATE TABLE items (title TEXT NOT NULL);",
            "items",
            "title",
        ),
        (
            "CREATE TABLE order_lines (product_name TEXT NOT NULL);",
            "order_lines",
            "product_name",
        ),
    ] {
        let (names, lock) = values(schema, &[], table, column);
        // An adjective, a material and a thing: "Compact Steel Lamp".
        for name in &names {
            let words: Vec<_> = name.split(' ').collect();
            assert_eq!(words.len(), 3, "{table}.{column}: {name}");
            assert!(
                words
                    .iter()
                    .all(|w| w.chars().next().is_some_and(char::is_uppercase)),
                "{table}.{column}: {name}"
            );
        }
        assert!(names.len() > 100, "{table}.{column}: {} names", names.len());
        assert_eq!(lock["generator_version"], "names-v8", "{table}.{column}");
    }
}

#[test]
fn a_city_without_a_state_is_a_real_city() {
    let (cities, lock) = values(SHOP, &[], "customers", "city");
    assert!(
        cities.contains("Chicago") && cities.contains("Seattle"),
        "{cities:?}"
    );
    assert!(!cities.iter().any(|c| composed_city(c)), "{cities:?}");
    assert_eq!(lock["generator_version"], "names-v8");
}

#[test]
fn a_locale_keeps_its_own_cities() {
    let (cities, _) = values(SHOP, &["--locale", "de_DE"], "customers", "city");
    assert!(!cities.contains("Chicago"), "{cities:?}");
}

#[test]
fn a_unique_city_column_still_gets_distinct_values() {
    let schema = "CREATE TABLE hubs (city TEXT NOT NULL UNIQUE);";
    let (cities, _) = values(schema, &[], "hubs", "city");
    assert_eq!(cities.len(), 200);
}

#[test]
fn introspect_names_the_product_type() {
    let dir = project(SHOP);
    let report = String::from_utf8(run(&dir, &["introspect"])).unwrap();
    assert!(report.contains("ProductName"), "{report}");
}

#[test]
fn schemas_without_these_columns_keep_a_generator_older_releases_replay() {
    let schema = "CREATE TABLE notes (body TEXT NOT NULL, created_at TIMESTAMP NOT NULL);";
    let (_, lock) = values(schema, &[], "notes", "body");
    assert_ne!(lock["generator_version"], "names-v8");
    // A city generated with its state was already real.
    let schema = "CREATE TABLE offices (city TEXT NOT NULL, state TEXT NOT NULL);";
    let (cities, lock) = values(schema, &[], "offices", "city");
    assert!(cities.contains("Chicago"));
    assert_ne!(lock["generator_version"], "names-v8");
}

#[test]
fn released_locks_keep_their_output_and_schema_hash() {
    // v2.8.0 gave products.name a lorem title and a lone city a composed name.
    let dir = project(SHOP);
    run(&dir, &GENERATE);
    let mut lock = lock(&dir);
    assert_eq!(lock["schema_hash"], RELEASED.0);
    lock["generator_version"] = RELEASED.1.into();
    fs::write(
        dir.path().join("seedkit.lock"),
        serde_json::to_vec(&lock).unwrap(),
    )
    .unwrap();
    let bytes = run(&dir, &["generate", "--from-lock", "--format", "json"]);
    assert_eq!(hex::encode(Sha256::digest(bytes)), RELEASED.2);
}

/// Schema hash, generator and JSON export hash from v2.8.0 for `SHOP`.
const RELEASED: (&str, &str, &str) = (
    "56d3db31d7d9b40ee9aea63506fe184553465938787de6e8ea1f68783b1711aa",
    "constraints-v4",
    "ccd72609ee59eac9ea3c4348242d4bd8b9d73124cf8f07484cc516dcb47f9c30",
);
