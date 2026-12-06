use std::fs;
use std::path::Path;
use std::process::Command;

use serde_json::Value;
use sqlx::SqlitePool;

fn generate(dir: &Path, args: &[&str]) -> Value {
    let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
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
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    serde_json::from_slice(&out.stdout).unwrap()
}

#[tokio::test]
async fn configured_generators_replay_from_the_lock_without_the_config() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("fixture.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE orders (id INTEGER PRIMARY KEY, number TEXT NOT NULL, qty INTEGER NOT NULL,
                              vendor TEXT NOT NULL, note TEXT)",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    fs::write(
        dir.join("seedkit.toml"),
        r#"
[columns."orders.number"]
pattern = "INV-{row:04}"

[columns."orders.qty"]
range = [2, 4]

[columns."orders.vendor"]
semantic = "CompanyName"

[columns."orders.note"]
null_rate = 1.0
"#,
    )
    .unwrap();

    let first = generate(dir, &["--rows", "6", "--seed", "5"]);
    let rows = first["orders"].as_array().unwrap();
    for (i, row) in rows.iter().enumerate() {
        assert_eq!(row["number"], format!("INV-{:04}", i + 1));
        assert!((2..=4).contains(&row["qty"].as_i64().unwrap()), "{row}");
        assert!(row["note"].is_null(), "{row}");
    }

    // Replay must not depend on the configuration file.
    fs::remove_file(dir.join("seedkit.toml")).unwrap();
    assert_eq!(generate(dir, &["--from-lock"]), first);
}
