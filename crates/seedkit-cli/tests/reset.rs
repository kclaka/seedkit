use std::path::Path;
use std::process::{Command, Output};

use sqlx::SqlitePool;

fn reset(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(["reset", "--db", "sqlite://fixture.db"])
        .args(args)
        .output()
        .unwrap()
}

async fn pool(dir: &Path) -> SqlitePool {
    SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("fixture.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap()
}

async fn count(pool: &SqlitePool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

async fn shop() -> (tempfile::TempDir, SqlitePool) {
    let temp = tempfile::tempdir().unwrap();
    let pool = pool(temp.path()).await;
    sqlx::raw_sql(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);
         CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id));
         CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
         INSERT INTO users (id, email) VALUES (41, 'old@a.test'), (42, 'old@b.test');
         INSERT INTO orders (id, user_id) VALUES (90, 41);
         INSERT INTO notes (body) VALUES ('keep me');",
    )
    .execute(&pool)
    .await
    .unwrap();
    (temp, pool)
}

#[tokio::test]
async fn reset_replaces_the_generated_tables_and_nothing_else() {
    let (temp, pool) = shop().await;
    let out = reset(temp.path(), &["--rows", "4", "--exclude", "notes", "--yes"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM users").await, 4);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM orders").await, 4);
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM users WHERE email LIKE 'old@%'").await,
        0
    );
    assert_eq!(
        count(&pool, "SELECT MIN(id) FROM users").await,
        1,
        "ids start over"
    );
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM notes WHERE body = 'keep me'").await,
        1
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM orders o JOIN users u ON u.id = o.user_id"
        )
        .await,
        4
    );
    assert!(temp.path().join("seedkit.lock").exists());
}

#[tokio::test]
async fn reset_needs_confirmation_when_not_interactive() {
    let (temp, pool) = shop().await;
    let out = reset(temp.path(), &["--rows", "4"]);
    assert!(!out.status.success());
    let message = String::from_utf8_lossy(&out.stderr);
    assert!(
        message.contains("--yes") && message.contains("users"),
        "{message}"
    );
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM users").await,
        2,
        "nothing deleted"
    );
}

#[tokio::test]
async fn a_failed_reseed_leaves_the_old_rows() {
    let (temp, pool) = shop().await;
    sqlx::raw_sql(
        "CREATE TRIGGER no_orders BEFORE INSERT ON orders BEGIN SELECT RAISE(ABORT, 'blocked'); END;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let out = reset(temp.path(), &["--rows", "3", "--exclude", "notes", "--yes"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("blocked"));
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM users WHERE email LIKE 'old@%'").await,
        2
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM orders").await, 1);
}

#[tokio::test]
async fn reset_clears_tables_that_reference_each_other() {
    let temp = tempfile::tempdir().unwrap();
    let pool = pool(temp.path()).await;
    sqlx::raw_sql(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE teams (id INTEGER PRIMARY KEY, captain_id INTEGER REFERENCES players(id));
         CREATE TABLE players (id INTEGER PRIMARY KEY, team_id INTEGER NOT NULL REFERENCES teams(id));
         INSERT INTO teams (id) VALUES (1);
         INSERT INTO players (id, team_id) VALUES (1, 1);
         UPDATE teams SET captain_id = 1;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let out = reset(temp.path(), &["--rows", "3", "--yes"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM players").await, 3);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM teams").await, 3);
}

#[tokio::test]
async fn reset_refuses_when_an_outside_table_references_the_rows() {
    let (temp, pool) = shop().await;
    sqlx::raw_sql(
        "CREATE TABLE reviews (id INTEGER PRIMARY KEY,
                               user_id INTEGER REFERENCES users(id) ON DELETE CASCADE);
         INSERT INTO reviews (user_id) VALUES (41);",
    )
    .execute(&pool)
    .await
    .unwrap();
    // Deleting users would cascade into reviews, which the reset excludes.
    let out = reset(
        temp.path(),
        &["--rows", "3", "--exclude", "notes,reviews", "--yes"],
    );
    assert!(!out.status.success());
    let message = String::from_utf8_lossy(&out.stderr);
    assert!(
        message.contains("reviews") && message.contains("users"),
        "{message}"
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM reviews").await, 1);
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM users WHERE email LIKE 'old@%'").await,
        2
    );
}
