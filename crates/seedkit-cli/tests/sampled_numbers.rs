use std::collections::BTreeSet;
use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;
use sqlx::SqlitePool;

fn run(dir: &Path, args: &[&str]) -> Output {
    let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(args)
        .args(["--db", "sqlite://source.db"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out
}

#[tokio::test]
async fn sampled_numeric_profiles_keep_integer_types_and_spread() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("source.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE items (id INTEGER PRIMARY KEY, quantity INTEGER NOT NULL, weight REAL NOT NULL);
         WITH RECURSIVE n(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM n WHERE x < 40)
         INSERT INTO items (quantity, weight) SELECT x % 9 + 1, x * 0.25 FROM n;",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    run(dir, &["sample", "--output", "profile.json"]);
    let out = run(
        dir,
        &[
            "generate",
            "--rows",
            "60",
            "--seed",
            "3",
            "--subset",
            "profile.json",
            "--format",
            "json",
        ],
    );
    let json: Value = serde_json::from_slice(&out.stdout).unwrap();
    let rows = json["items"].as_array().unwrap();
    assert_eq!(rows.len(), 60);

    let quantities: BTreeSet<i64> = rows
        .iter()
        .map(|row| {
            row["quantity"]
                .as_i64()
                .unwrap_or_else(|| panic!("INTEGER column got {}", row["quantity"]))
        })
        .collect();
    assert!(
        quantities.iter().all(|q| (1..=9).contains(q)),
        "{quantities:?}"
    );
    assert!(
        quantities.len() > 3,
        "SQLite profiles need a spread: {quantities:?}"
    );

    let weights: BTreeSet<String> = rows.iter().map(|row| row["weight"].to_string()).collect();
    assert!(weights.len() > 3, "{weights:?}");
}

async fn sample_chain(dir: &Path) {
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("source.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE orgs(id INTEGER PRIMARY KEY);
         CREATE TABLE teams(id INTEGER PRIMARY KEY, org_id INTEGER NOT NULL REFERENCES orgs(id));
         CREATE TABLE members(id INTEGER PRIMARY KEY, team_id INTEGER NOT NULL REFERENCES teams(id));
         INSERT INTO orgs VALUES (1);
         INSERT INTO teams(org_id) VALUES (1),(1);
         INSERT INTO members(team_id) VALUES (1),(1),(1),(2),(2),(2);",
    ).execute(&pool).await.unwrap();
    pool.close().await;
    run(dir, &["sample", "--min-rows", "1", "-o", "profile.json"]);
}

#[tokio::test]
async fn ratios_chain_through_the_actual_parent_count() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    sample_chain(dir).await;
    for (overrides, teams) in [("orgs=10", 20), ("teams=4", 4)] {
        let out = run(
            dir,
            &[
                "generate",
                "--rows",
                "10",
                "--seed",
                "42",
                "--table-rows",
                overrides,
                "--subset",
                "profile.json",
                "--format",
                "json",
            ],
        );
        let data: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(data["teams"].as_array().unwrap().len(), teams);
        assert_eq!(data["members"].as_array().unwrap().len(), teams * 3);
    }
}

#[tokio::test]
async fn replay_uses_the_locked_ratio_rules_and_random_streams() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    sample_chain(dir).await;
    let path = dir.join("seedkit.lock");
    let fresh = run(
        dir,
        &[
            "generate",
            "--rows",
            "10",
            "--seed",
            "42",
            "--subset",
            "profile.json",
            "--format",
            "json",
        ],
    )
    .stdout;
    let replay = || run(dir, &["generate", "--from-lock", "--format", "json"]).stdout;
    let mut lock: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(lock["generator_version"], "ratios-v3");
    assert_eq!(replay(), fresh);
    let data: Value = serde_json::from_slice(&fresh).unwrap();
    assert_eq!(data["members"].as_array().unwrap().len(), 60);

    // 2.1.2 multiplied the default 10 by 3 even though it generated 20 teams.
    lock["generator_version"] = "fields-v2".into();
    fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
    let v2 = replay();
    assert_eq!(replay(), v2);
    let old: Value = serde_json::from_slice(&v2).unwrap();
    assert_eq!(old["teams"], data["teams"]);
    assert_eq!(
        old["members"].as_array().unwrap(),
        &data["members"].as_array().unwrap()[..30]
    );
    let preview = run(dir, &["preview", "--from-lock"]);
    assert!(String::from_utf8_lossy(&preview.stdout).contains("members (30 rows)"));

    lock.as_object_mut().unwrap().remove("generator_version");
    fs::write(path, serde_json::to_vec(&lock).unwrap()).unwrap();
    let v1: Value = serde_json::from_slice(&replay()).unwrap();
    assert_eq!(v1["members"].as_array().unwrap().len(), 30);
    assert_ne!(v1["members"], old["members"]);
}

#[tokio::test]
async fn scenario_counts_propagate_through_sampled_descendants() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    sample_chain(dir).await;
    fs::write(
        dir.join("seedkit.toml"),
        r#"
[scenarios.small.rows]
orgs = 3
[scenarios.exact.rows]
orgs = 3
[scenarios.exact.per_parent]
"teams.org_id" = 4
"#,
    )
    .unwrap();
    for (name, teams) in [("small", 6), ("exact", 12)] {
        let out = run(
            dir,
            &[
                "generate",
                "--scenario",
                name,
                "--subset",
                "profile.json",
                "--format",
                "json",
            ],
        );
        let data: Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(data["orgs"].as_array().unwrap().len(), 3);
        assert_eq!(data["teams"].as_array().unwrap().len(), teams);
        assert_eq!(data["members"].as_array().unwrap().len(), teams * 3);
        assert_eq!(
            run(dir, &["generate", "--from-lock", "--format", "json"]).stdout,
            out.stdout
        );
    }
}

#[test]
fn large_plans_preview_a_sample_and_require_explicit_generation_counts() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let mut schema = String::from("CREATE TABLE orgs(id INTEGER PRIMARY KEY, name TEXT NOT NULL);");
    let mut profiles = vec![];
    let mut parent = "orgs";
    for (table, ratio) in [
        ("teams", 20),
        ("members", 5),
        ("posts", 50),
        ("comments", 10),
    ] {
        schema.push_str(&format!("CREATE TABLE {table}(id INTEGER PRIMARY KEY, parent_id INTEGER NOT NULL REFERENCES {parent}(id));"));
        profiles.push(serde_json::json!({
            "table_name": table, "row_count": 1,
            "column_distributions": {"__ratio_parent_id": {"Ratio": {"related_table": parent, "ratio": ratio}}}
        }));
        parent = table;
    }
    fs::write(dir.join("schema.sql"), schema).unwrap();
    fs::write(
        dir.join("profile.json"),
        serde_json::to_vec(&profiles).unwrap(),
    )
    .unwrap();
    let invoke = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir)
            .args(args)
            .args([
                "--schema-file",
                "schema.sql",
                "--dialect",
                "sqlite",
                "--subset",
                "profile.json",
            ])
            .output()
            .unwrap()
    };
    let preview = invoke(&["preview"]);
    assert!(
        preview.status.success(),
        "{}",
        String::from_utf8_lossy(&preview.stderr)
    );
    assert!(String::from_utf8_lossy(&preview.stdout).contains("comments (5000000 rows)"));
    assert!(String::from_utf8_lossy(&preview.stderr).contains("--table-rows comments="));
    let refused = invoke(&["generate"]);
    assert!(!refused.status.success() && refused.stdout.is_empty());
    assert!(String::from_utf8_lossy(&refused.stderr).contains("--table-rows comments="));
    assert!(!dir.join("seedkit.lock").exists());
    assert!(invoke(&["generate", "--table-rows", "teams=1"])
        .status
        .success());
}

#[tokio::test]
async fn constraint_rules_keep_v3_counts_without_changing_v3_values() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    sample_chain(dir).await;
    let db = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(dir.join("source.db")),
    )
    .await
    .unwrap();
    sqlx::query("ALTER TABLE members ADD COLUMN status INTEGER NOT NULL DEFAULT 0")
        .execute(&db)
        .await
        .unwrap();
    db.close().await;
    let path = dir.join("seedkit.lock");
    let fresh = run(
        dir,
        &[
            "generate",
            "--rows",
            "10",
            "--seed",
            "42",
            "--subset",
            "profile.json",
            "--format",
            "json",
        ],
    )
    .stdout;
    let replay = || run(dir, &["generate", "--from-lock", "--format", "json"]).stdout;
    let mut lock: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    assert_eq!(lock["generator_version"], "constraints-v4");
    assert_eq!(replay(), fresh);
    let v4: Value = serde_json::from_slice(&fresh).unwrap();
    assert_eq!(v4["members"].as_array().unwrap().len(), 60);
    assert!(v4["members"][0]["status"].is_i64());

    lock["generator_version"] = "ratios-v3".into();
    fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
    let v3: Value = serde_json::from_slice(&replay()).unwrap();
    assert_eq!(v3["members"].as_array().unwrap().len(), 60);
    assert!(v3["members"][0]["status"].is_string());
    assert_eq!(v4["teams"], v3["teams"]);
}
