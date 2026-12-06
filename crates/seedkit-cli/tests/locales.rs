use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;
use sqlx::SqlitePool;

fn run(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args([
            "generate",
            "--db",
            "sqlite://fixture.db",
            "--format",
            "json",
        ])
        .args(args)
        .output()
        .unwrap()
}

fn generate(dir: &Path, args: &[&str]) -> Value {
    let out = run(dir, args);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

fn lock_locale(dir: &Path) -> Value {
    let lock: Value = serde_json::from_slice(&fs::read(dir.join("seedkit.lock")).unwrap()).unwrap();
    lock["config"]["locale"].clone()
}

async fn fixture() -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(temp.path().join("fixture.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE people (id INTEGER PRIMARY KEY, first_name TEXT NOT NULL,
                              last_name TEXT NOT NULL, email TEXT NOT NULL, company TEXT NOT NULL)",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    temp
}

fn column(data: &Value, name: &str) -> Vec<String> {
    data["people"]
        .as_array()
        .unwrap()
        .iter()
        .map(|row| row[name].as_str().unwrap().to_owned())
        .collect()
}

#[tokio::test]
async fn locale_flag_localizes_names_and_is_recorded_in_the_lock() {
    let temp = fixture().await;
    let dir = temp.path();

    let english = generate(dir, &["--rows", "8", "--seed", "4"]);
    assert!(column(&english, "last_name").iter().all(|n| n.is_ascii()));
    assert!(lock_locale(dir).is_null(), "English locks stay unchanged");

    let japanese = generate(dir, &["--rows", "8", "--seed", "4", "--locale", "ja_JP"]);
    assert!(column(&japanese, "last_name").iter().any(|n| !n.is_ascii()));
    assert!(column(&japanese, "email").iter().all(|e| e.is_ascii()));
    assert_eq!(lock_locale(dir), "ja_JP");
    assert_eq!(generate(dir, &["--from-lock"]), japanese);
}

#[tokio::test]
async fn locale_comes_from_seedkit_toml_and_unknown_codes_are_rejected() {
    let temp = fixture().await;
    let dir = temp.path();
    fs::write(dir.join("seedkit.toml"), "[generate]\nlocale = \"de-DE\"\n").unwrap();
    generate(dir, &["--rows", "3"]);
    assert_eq!(lock_locale(dir), "de_DE");

    let out = run(dir, &["--rows", "3", "--locale", "xx_YY"]);
    assert!(!out.status.success());
    let message = String::from_utf8_lossy(&out.stderr);
    assert!(
        message.contains("xx_YY") && message.contains("de_DE"),
        "{message}"
    );
}
