//! Table and column names that differ only in case still resolve, the way
//! each database resolves them.

use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;

fn seedkit(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(args)
        .env_remove("DATABASE_URL")
        .output()
        .unwrap()
}

fn ok(out: Output) -> String {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

/// Every posts.user_id must be an id that was generated for the users table.
fn assert_posts_reference_users(data: &Value, users_table: &str) {
    let ids: Vec<i64> = data[users_table]
        .as_array()
        .unwrap_or_else(|| panic!("no {users_table} rows in {data}"))
        .iter()
        .enumerate()
        .map(|(i, row)| {
            row.get("id")
                .and_then(Value::as_i64)
                .unwrap_or(i as i64 + 1)
        })
        .collect();
    let posts = data["posts"].as_array().unwrap();
    assert!(!posts.is_empty());
    for post in posts {
        let user_id = post["user_id"]
            .as_i64()
            .unwrap_or_else(|| panic!("user_id not a key: {post}"));
        assert!(ids.contains(&user_id), "{user_id} not in {ids:?}");
    }
}

#[test]
fn sqlite_and_mysql_schema_files_resolve_names_ignoring_case() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    for (dialect, ddl) in [
        (
            "sqlite",
            "CREATE TABLE Users (id INTEGER PRIMARY KEY);
             CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(ID));",
        ),
        (
            "mysql",
            "CREATE TABLE Users (id INT PRIMARY KEY AUTO_INCREMENT);
             CREATE TABLE posts (id INT PRIMARY KEY AUTO_INCREMENT, user_id INT NOT NULL,
                 FOREIGN KEY (USER_ID) REFERENCES Users(ID));",
        ),
    ] {
        fs::write(dir.join("schema.sql"), ddl).unwrap();
        let out = ok(seedkit(
            dir,
            &["generate", "--schema-file", "schema.sql", "--dialect", dialect, "--rows", "5", "--seed", "1", "--format", "json"],
        ));
        let data: Value = serde_json::from_str(&out).unwrap();
        // The declared spelling is kept for generated SQL.
        assert_posts_reference_users(&data, "Users");
    }
}

#[test]
fn postgres_schema_files_fold_unquoted_names_like_postgres() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::write(
        dir.join("schema.sql"),
        "CREATE TABLE Users (ID SERIAL PRIMARY KEY);
         CREATE TABLE posts (id SERIAL PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id));
         CREATE TABLE \"Teams\" (id SERIAL PRIMARY KEY);
         CREATE TABLE members (id SERIAL PRIMARY KEY, team_id INTEGER NOT NULL REFERENCES \"Teams\"(id));",
    )
    .unwrap();
    let sql = ok(seedkit(
        dir,
        &[
            "generate",
            "--schema-file",
            "schema.sql",
            "--dialect",
            "postgres",
            "--rows",
            "3",
            "--seed",
            "1",
        ],
    ));
    // PostgreSQL created users (folded) and "Teams" (quoted).
    assert!(sql.contains(r#"INSERT INTO "public"."users""#), "{sql}");
    assert!(sql.contains(r#"INSERT INTO "public"."Teams""#), "{sql}");
    assert!(
        !sql.contains("ext_"),
        "foreign keys must hold keys, not external ids: {sql}"
    );
}

#[tokio::test]
async fn live_sqlite_resolves_mixed_case_references() {
    for reference in ["users(id)", "users(ID)", "users"] {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path();
        let pool = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(dir.join("app.db"))
                .create_if_missing(true),
        )
        .await
        .unwrap();
        sqlx::raw_sql(&format!(
            "CREATE TABLE Users (id INTEGER PRIMARY KEY);
             CREATE TABLE posts (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES {reference});"
        ))
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;

        let out = seedkit(
            dir,
            &[
                "generate",
                "--db",
                "sqlite://app.db",
                "--rows",
                "4",
                "--seed",
                "1",
                "--output",
                "direct",
            ],
        );
        assert!(
            out.status.success(),
            "REFERENCES {reference}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
