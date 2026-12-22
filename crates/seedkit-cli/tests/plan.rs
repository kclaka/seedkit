use serde_json::Value;
use std::{fs, process::Command};

fn plan(ddl: &str, config: &str, args: &[&str], ok: bool) -> Value {
    plan_dialect("sqlite", ddl, config, args, ok)
}

fn plan_dialect(dialect: &str, ddl: &str, config: &str, args: &[&str], ok: bool) -> Value {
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
            dialect,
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
    for predicate in [
        "user_id IS NOT NULL",
        "USER_ID IS NOT NULL",
        "length(user_id) > 0",
    ] {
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

#[test]
fn nullable_uniques_follow_seeded_nulls_and_parent_positions() {
    let labels = "CREATE TABLE items(label TEXT UNIQUE);";
    let values = "[columns.'items.label']\nvalues=['a','b']";
    let profiles = "CREATE TABLE users(id INTEGER PRIMARY KEY);
        CREATE TABLE profiles(user_id INT UNIQUE REFERENCES users(id));";
    for (seed, ok) in [("1", true), ("2", false)] {
        plan(
            labels,
            &format!("{values}\nnull_rate=0.5"),
            &["--rows", "4", "--seed", seed],
            ok,
        );
        plan(
            profiles,
            "[columns.'profiles.user_id']\nnull_rate=0.5",
            &["--table-rows", "users=2,profiles=4", "--seed", seed],
            ok,
        );
    }
    // Seed 4 yields [NULL, 2, NULL, 4]. Two parents cannot supply position 4.
    plan(
        profiles,
        "[columns.'profiles.user_id']\nnull_rate=0.5",
        &["--table-rows", "users=2,profiles=4", "--seed", "4"],
        false,
    );
    let rows = ["--table-rows", "users=2,profiles=50", "--seed", "42"];
    plan(profiles, "", &rows, false);
    plan(
        profiles,
        "",
        &["--table-rows", "users=0,profiles=50", "--seed", "42"],
        false,
    );
    let partial = profiles.replace("INT UNIQUE", "INT")
        + " CREATE UNIQUE INDEX p ON profiles(user_id) WHERE USER_ID IS NOT NULL;";
    let warning = plan(&partial, "", &rows, true);
    assert!(warning["warnings"][0].as_str().unwrap().contains("partial"));
    plan(
        &partial,
        "[columns.'profiles.user_id']\nnull_rate=0",
        &rows,
        false,
    );
    plan(
        profiles,
        "[columns.'profiles.user_id']\nnull_rate=1",
        &rows,
        true,
    );
    plan(labels, values, &["--rows", "900000000"], false);
    plan(
        labels,
        &format!("{values}\nnull_rate=1"),
        &["--rows", "100"],
        true,
    );
}

#[test]
fn bounded_providers_respect_inclusive_integer_and_boolean_limits() {
    for (col, config, capacity) in [
        ("code INTEGER", "[columns.'items.code']\nrange=[-2,2]", 5),
        ("is_active BOOLEAN", "", 2),
        (
            "code TEXT",
            "[columns.'items.code']\nvalues=['a','b']\nweights=[0.0,1.0]",
            1,
        ),
        (
            "code TEXT",
            "[columns.'items.code']\nvalues=['a','b']\nweights=[0.0,0.0]",
            2,
        ),
    ] {
        let ddl = format!("CREATE TABLE items({col} NOT NULL UNIQUE);");
        plan(&ddl, config, &["--rows", &capacity.to_string()], true);
        let report = plan(&ddl, config, &["--rows", "100"], false);
        assert!(report["errors"][0]
            .as_str()
            .unwrap()
            .contains(&format!("at most {capacity}")));
    }
}

#[test]
fn replay_uses_the_locked_rules_for_excluded_parents() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), SHOP).unwrap();
    let run = |cmd: &str, opts: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .arg(cmd)
            .args([
                "--schema-file",
                "schema.sql",
                "--dialect",
                "sqlite",
                "--format",
                "json",
            ])
            .args(opts)
            .output()
            .unwrap()
    };
    assert!(run("generate", &["--rows", "3", "--seed", "42"])
        .status
        .success());
    let path = dir.path().join("seedkit.lock");
    let mut lock: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    lock["config"]["exclude_tables"] = serde_json::json!(["users"]);
    for version in ["fields-v2", "constraints-v4"] {
        lock["generator_version"] = version.into();
        fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
        let report = run("plan", &["--from-lock"]);
        let replay = run("generate", &["--from-lock"]);
        assert_eq!(report.status.success(), version == "fields-v2");
        assert_eq!(report.status.success(), replay.status.success());
        let json: Value = serde_json::from_slice(&report.stdout).unwrap();
        let category = if report.status.success() {
            "warnings"
        } else {
            "errors"
        };
        assert!(json[category][0]
            .as_str()
            .unwrap()
            .contains("orders.user_id"));
    }
}

#[test]
fn short_unknown_text_keys_report_their_capacity() {
    let sql = "CREATE TABLE events(unmapped VARCHAR(1) NOT NULL UNIQUE);";
    // SQLite ignores VARCHAR(n). The other two engines enforce it.
    plan(sql, "", &["--rows", "37"], true);
    for dialect in ["postgres", "mysql"] {
        plan_dialect(dialect, sql, "", &["--rows", "36"], true);
        let result = plan_dialect(dialect, sql, "", &["--rows", "37"], false);
        assert!(result["errors"][0].as_str().unwrap().contains("at most 36"));
    }
}

#[test]
fn status_capacity_uses_the_inferred_provider_unless_overridden() {
    let ddl = "CREATE TABLE orders(state TEXT NOT NULL UNIQUE);";
    let report = plan(ddl, "", &["--rows", "6"], false);
    assert!(report["errors"][0].as_str().unwrap().contains("at most 5"));
    plan(
        ddl,
        "[columns.'orders.state']\npattern='state-{row}'",
        &["--rows", "6"],
        true,
    );
}

const TAGGING: &str = "CREATE TABLE books(id INTEGER PRIMARY KEY);
    CREATE TABLE tags(id INTEGER PRIMARY KEY);
    CREATE TABLE book_tags(
        book_id INT NOT NULL REFERENCES books(id),
        tag_id INT NOT NULL REFERENCES tags(id),
        PRIMARY KEY (book_id, tag_id));";

#[test]
fn junction_tables_cannot_hold_more_rows_than_parent_combinations() {
    let rows = |book_tags| format!("books=4,tags=3,book_tags={book_tags}");
    // Four books and three tags pair up twelve ways.
    let report = plan(TAGGING, "", &["--table-rows", &rows(13)], false);
    assert_eq!(
        report["errors"][0],
        "book_tags.(book_id, tag_id) expects 13 distinct combinations but its columns allow at most 12. Lower its row count or add parent rows."
    );
    let report = plan(TAGGING, "", &["--table-rows", &rows(12)], true);
    assert_eq!(report["errors"].as_array().map(Vec::len), Some(0));
}

#[test]
fn composite_keys_with_an_open_column_are_not_capped() {
    // The day is drawn from an unbounded domain.
    let ddl = "CREATE TABLE rooms(id INTEGER PRIMARY KEY);
        CREATE TABLE bookings(room_id INT NOT NULL REFERENCES rooms(id), day DATE NOT NULL,
            PRIMARY KEY (room_id, day));";
    let report = plan(ddl, "", &["--table-rows", "rooms=2,bookings=50"], true);
    assert_eq!(report["errors"].as_array().map(Vec::len), Some(0));
}
