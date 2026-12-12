use std::collections::BTreeSet;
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

#[tokio::test]
async fn ratios_chain_through_the_actual_parent_count() {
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
        "CREATE TABLE orgs(id INTEGER PRIMARY KEY);
         CREATE TABLE teams(id INTEGER PRIMARY KEY, org_id INTEGER NOT NULL REFERENCES orgs(id));
         CREATE TABLE members(id INTEGER PRIMARY KEY, team_id INTEGER NOT NULL REFERENCES teams(id));
         INSERT INTO orgs VALUES (1);
         INSERT INTO teams(org_id) VALUES (1),(1);
         INSERT INTO members(team_id) VALUES (1),(1),(1),(2),(2),(2);",
    ).execute(&pool).await.unwrap();
    pool.close().await;
    run(dir, &["sample", "--min-rows", "1", "-o", "profile.json"]);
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
