use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use sqlx::SqlitePool;

fn seedkit(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(args)
        .args(["--db", "sqlite://fixture.db"])
        .output()
        .unwrap()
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
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);
         CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id));",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    temp
}

#[tokio::test]
async fn csv_directory_output_writes_a_file_per_table() {
    let temp = fixture().await;
    let dir = temp.path();
    let out = seedkit(
        dir,
        &[
            "generate", "--rows", "3", "--seed", "1", "--format", "csv", "--output", "seed/",
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let users = fs::read_to_string(dir.join("seed/users.csv")).unwrap();
    let orders = fs::read_to_string(dir.join("seed/orders.csv")).unwrap();
    assert_eq!(users.lines().next(), Some("email"));
    assert_eq!(orders.lines().next(), Some("user_id"));
    assert_eq!((users.lines().count(), orders.lines().count()), (4, 4));
    assert!(!users.contains('#') && !orders.contains('#'));
    assert!(String::from_utf8_lossy(&out.stderr).contains("2 files in seed/"));

    // An existing directory works without the trailing slash.
    let again = seedkit(
        dir,
        &[
            "generate", "--rows", "2", "--format", "csv", "--output", "seed",
        ],
    );
    assert!(again.status.success());
    assert_eq!(
        fs::read_to_string(dir.join("seed/users.csv"))
            .unwrap()
            .lines()
            .count(),
        3
    );
}

#[tokio::test]
async fn directory_output_requires_csv_format() {
    let temp = fixture().await;
    let out = seedkit(
        temp.path(),
        &["generate", "--rows", "1", "--output", "seed/"],
    );
    assert!(!out.status.success());
    let message = String::from_utf8_lossy(&out.stderr);
    assert!(message.contains("--format csv"), "{message}");
    assert!(!temp.path().join("seed").exists());
    assert!(!temp.path().join("seedkit.lock").exists());
}
