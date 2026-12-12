//! A partial unique index constrains only the rows its WHERE clause matches.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use sqlx::{Row, SqlitePool};

const TASKS: &str = "CREATE TABLE tasks (
    id INTEGER PRIMARY KEY,
    status TEXT NOT NULL CHECK (status IN ('open', 'closed'))
);
CREATE UNIQUE INDEX one_open_task ON tasks(status) WHERE status = 'open';";

fn seedkit(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(args)
        .env_remove("DATABASE_URL")
        .output()
        .unwrap()
}

async fn database(dir: &Path, ddl: &str) -> SqlitePool {
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("app.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql(ddl).execute(&pool).await.unwrap();
    pool
}

async fn status_counts(pool: &SqlitePool) -> (i64, i64) {
    let row = sqlx::query(
        "SELECT SUM(status = 'open') AS open, SUM(status = 'closed') AS closed FROM tasks",
    )
    .fetch_one(pool)
    .await
    .unwrap();
    (row.get("open"), row.get("closed"))
}

#[tokio::test]
async fn live_sqlite_allows_many_rows_outside_the_predicate() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let pool = database(dir, TASKS).await;
    let out = seedkit(
        dir,
        &[
            "generate",
            "--db",
            "sqlite://app.db",
            "--rows",
            "20",
            "--seed",
            "3",
            "--output",
            "direct",
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let (open, closed) = status_counts(&pool).await;
    assert!(open <= 1, "{open} open tasks");
    assert_eq!(open + closed, 20);
}

#[tokio::test]
async fn schema_file_output_respects_the_partial_index() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::write(dir.join("schema.sql"), TASKS).unwrap();
    let out = seedkit(
        dir,
        &[
            "generate",
            "--schema-file",
            "schema.sql",
            "--dialect",
            "sqlite",
            "--rows",
            "20",
            "--seed",
            "3",
        ],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let pool = database(dir, TASKS).await;
    sqlx::raw_sql(&String::from_utf8(out.stdout).unwrap())
        .execute(&pool)
        .await
        .expect("SQLite accepts the generated rows");
    let (open, closed) = status_counts(&pool).await;
    assert!(open <= 1, "{open} open tasks");
    assert_eq!(open + closed, 20);
}

#[tokio::test]
async fn predicates_it_cannot_evaluate_are_enforced_on_every_row_with_a_warning() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let _pool = database(
        dir,
        "CREATE TABLE codes (id INTEGER PRIMARY KEY, code TEXT NOT NULL);
         CREATE UNIQUE INDEX lower_codes ON codes(code) WHERE lower(code) = code;",
    )
    .await;
    let out = seedkit(
        dir,
        &[
            "generate",
            "--db",
            "sqlite://app.db",
            "--rows",
            "10",
            "--seed",
            "3",
            "--output",
            "direct",
        ],
    );
    let stderr = String::from_utf8_lossy(&out.stderr);
    assert!(out.status.success(), "{stderr}");
    assert!(stderr.contains("lower_codes"), "{stderr}");
}
