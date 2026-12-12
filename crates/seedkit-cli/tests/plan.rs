use serde_json::Value;
use std::{fs, process::Command};

fn plan(ddl: &str, config: &str, args: &[&str], ok: bool) -> Value {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), ddl).unwrap();
    fs::write(dir.path().join("seedkit.toml"), config).unwrap();
    let lock = dir.path().join("seedkit.lock");
    fs::write(&lock, "leave this alone").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir.path())
        .args([
            "plan",
            "--schema-file",
            "schema.sql",
            "--dialect",
            "sqlite",
            "--format",
            "json",
        ])
        .args(args)
        .output()
        .unwrap();
    assert_eq!(
        out.status.success(),
        ok,
        "stdout {} stderr {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(fs::read_to_string(lock).unwrap(), "leave this alone");
    serde_json::from_slice(&out.stdout).unwrap()
}

const SHOP: &str = "CREATE TABLE users(id INTEGER PRIMARY KEY);
    CREATE TABLE orders(id INTEGER PRIMARY KEY, user_id INT NOT NULL REFERENCES users(id));
    CREATE TABLE notes(id INTEGER PRIMARY KEY);";

#[test]
fn plan_resolves_dependencies_and_scenarios_without_materializing_rows() {
    let report = plan(
        SHOP,
        "[generate]\nai=true\n[scenarios.demo]\nrows = { orders = 900000000 }",
        &[
            "--scenario",
            "demo",
            "--include",
            "orders",
            "--rows",
            "3",
            "--seed",
            "17",
            "--as-of",
            "2025-01-02",
        ],
        true,
    );
    assert_eq!(report["total_rows"], 900000003);
    assert_eq!(report["tables"][0]["name"], "users");
    assert_eq!(report["tables"][0]["rows"], 3);
    assert_eq!(report["tables"][1]["dependencies"][0]["parent"], "users");
    assert_eq!(report["preserved_tables"], serde_json::json!(["notes"]));
    assert_eq!(report["seed"], 17);
    assert_eq!(report["as_of"], "2025-01-02T00:00:00Z");
    assert!(!report["warnings"].as_array().unwrap().is_empty());
}

#[test]
fn plan_identifies_missing_and_insufficient_parents_and_honors_configured_ids() {
    let missing = plan(SHOP, "", &["--exclude", "users"], false);
    assert!(missing["errors"][0]
        .as_str()
        .unwrap()
        .contains("orders.user_id"));
    let explicit = plan(
        SHOP,
        "[columns.'orders.user_id']\nvalues=[12,17]",
        &["--exclude", "users"],
        true,
    );
    assert_eq!(
        explicit["tables"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == "orders")
            .unwrap()["dependencies"][0]["source"],
        "configured"
    );
    let single = format!("{SHOP} CREATE UNIQUE INDEX one ON orders(user_id);");
    let short = plan(&single, "", &["--table-rows", "users=2,orders=3"], false);
    assert!(short["errors"][0].as_str().unwrap().contains("distinct"));
    let empty = plan(SHOP, "", &["--table-rows", "users=0"], false);
    assert!(empty["errors"][0].as_str().unwrap().contains("0 rows"));
    let unused = plan(SHOP, "", &["--rows", "0", "--exclude", "users"], true);
    assert_eq!(unused["total_rows"], 0);
}

#[test]
fn plan_reports_deferred_keys_and_other_constraint_risks() {
    let ddl = "CREATE TABLE nodes(id INTEGER PRIMARY KEY, parent INT REFERENCES nodes(id), label TEXT NOT NULL UNIQUE);";
    let result = plan(ddl, "", &[], true);
    assert_eq!(result["tables"][0]["dependencies"][0]["source"], "deferred");
    let required = plan(
        &ddl.replace("parent INT", "parent INT NOT NULL"),
        "",
        &[],
        false,
    );
    assert!(required["errors"][0].as_str().unwrap().contains("NOT NULL"));
    let too_few = plan(
        ddl,
        "[columns.'nodes.label']\nvalues=['secret','secret']",
        &["--rows", "2"],
        false,
    );
    assert!(too_few["errors"][0]
        .as_str()
        .unwrap()
        .contains("nodes.label"));
    assert!(!too_few.to_string().contains("secret"));
}

#[test]
fn plan_distinguishes_partial_and_unconditional_uniqueness() {
    let args = ["--table-rows", "users=1,orders=3"];
    let indexed = |predicate: &str| {
        format!("{SHOP} CREATE UNIQUE INDEX one ON orders(user_id) WHERE {predicate};")
    };
    for predicate in ["user_id IS NOT NULL", "length(user_id) > 0"] {
        let report = plan(&indexed(predicate), "", &args, false);
        assert!(report["errors"][0].as_str().unwrap().contains("distinct"));
    }
    let report = plan(&indexed("id = 1"), "", &args, true);
    assert!(report["warnings"][0].as_str().unwrap().contains("partial"));
    let nullable = plan(
        "CREATE TABLE codes(label TEXT UNIQUE);",
        "[columns.'codes.label']\nvalues=['only']\nnull_rate=0",
        &["--rows", "2"],
        false,
    );
    assert!(nullable["errors"][0]
        .as_str()
        .unwrap()
        .contains("codes.label"));
}
