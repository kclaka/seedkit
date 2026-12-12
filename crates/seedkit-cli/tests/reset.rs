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
async fn reset_cannot_replace_an_existing_parent_pool() {
    let (temp, db) = shop().await;
    std::fs::write(
        temp.path().join("seedkit.toml"),
        "[[existing_parents]]\ntable='orders'\ncolumns=['user_id']\n",
    )
    .unwrap();
    let out = reset(temp.path(), &["--rows", "2", "--yes"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("existing_parents"));
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM users WHERE id IN (41,42)").await,
        2
    );
    let out = reset(
        temp.path(),
        &["--include", "orders", "--rows", "2", "--yes"],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM orders WHERE user_id IN (41,42)").await,
        2
    );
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

fn server_reset(url: &str, args: &[&str]) -> Output {
    let dir = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir.path())
        .args(["reset", "--db", url, "--yes", "--rows", "1", "--seed", "42"])
        .args(args)
        .output()
        .unwrap()
}

#[tokio::test]
async fn postgres_refuses_to_truncate_excluded_partitions() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ns = format!(
        "sk_{}",
        dir.path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .trim_start_matches('.')
    );
    sqlx::raw_sql(&format!(
        r#"CREATE SCHEMA "{ns}";
        CREATE TABLE "{ns}".events(id INT NOT NULL) PARTITION BY RANGE(id);
        CREATE TABLE "{ns}".events_default PARTITION OF "{ns}".events DEFAULT;
        INSERT INTO "{ns}".events VALUES (654321);"#
    ))
    .execute(&pool)
    .await
    .unwrap();
    let out = server_reset(
        &url,
        &[
            "--schema",
            &ns,
            "--include",
            "events",
            "--exclude",
            "events_default",
        ],
    );
    let remaining: i64 = sqlx::query_scalar(&format!(
        r#"SELECT COUNT(*) FROM "{ns}".events_default WHERE id=654321"#
    ))
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query(&format!(r#"DROP SCHEMA "{ns}" CASCADE"#))
        .execute(&pool)
        .await
        .unwrap();
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("events_default"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(remaining, 1);
}

#[tokio::test]
async fn mysql_refuses_cross_database_cascades() {
    // Optional second connection with permission to create a sibling database.
    let (Ok(url), Ok(admin)) = (
        std::env::var("TEST_MYSQL_URL"),
        std::env::var("TEST_MYSQL_ADMIN_URL"),
    ) else {
        return;
    };
    let pool = sqlx::MySqlPool::connect(&admin).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let name = format!(
        "sk_{}",
        dir.path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .trim_start_matches('.')
    );
    let app: String = sqlx::query_scalar("SELECT CAST(DATABASE() AS CHAR)")
        .fetch_one(&pool)
        .await
        .unwrap();
    let app = app.replace('`', "``");
    for sql in [
        format!("CREATE DATABASE `{name}`"),
        format!("CREATE TABLE `{name}`(id INT AUTO_INCREMENT PRIMARY KEY)"),
        format!("INSERT INTO `{name}` VALUES (41)"),
        format!("CREATE TABLE `{name}`.audit(user_id INT, FOREIGN KEY(user_id) REFERENCES `{app}`.`{name}`(id) ON DELETE CASCADE)"),
        format!("INSERT INTO `{name}`.audit VALUES (41)"),
    ] { sqlx::query(&sql).execute(&pool).await.unwrap(); }
    // Some MySQL versions restrict the global InnoDB catalog to PROCESS.
    // A restricted account must fail closed even when it cannot see audit.
    let restricted = server_reset(&url, &["--include", &name]);
    let out = server_reset(&admin, &["--include", &name]);
    let remaining: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{name}`.audit"))
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query(&format!("DROP DATABASE `{name}`"))
        .execute(&pool)
        .await
        .unwrap();
    sqlx::query(&format!("DROP TABLE `{name}`"))
        .execute(&pool)
        .await
        .unwrap();
    let reason = String::from_utf8_lossy(&restricted.stderr);
    assert!(
        !restricted.status.success()
            && (reason.contains("audit") || reason.contains("INNODB_FOREIGN")),
        "{reason}"
    );
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("audit"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(remaining, 1);
}
