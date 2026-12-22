//! `seedkit init` in a project without Prisma or Drizzle: a starter
//! seedkit.toml for the database DATABASE_URL names.
use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use sqlx::SqlitePool;

fn init(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .env_remove("DATABASE_URL")
        .arg("init")
        .args(args)
        .output()
        .unwrap()
}

fn text(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

async fn project() -> tempfile::TempDir {
    let temp = tempfile::tempdir().unwrap();
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(temp.path().join("app.db"))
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
    fs::write(temp.path().join(".env"), "DATABASE_URL=sqlite://app.db\n").unwrap();
    temp
}

#[tokio::test]
async fn init_writes_a_starter_config_for_the_database_in_dotenv() {
    let dir = project().await;
    let config = dir.path().join("seedkit.toml");

    let preview = init(dir.path(), &["--dry-run"]);
    assert!(preview.status.success(), "{}", text(&preview.stderr));
    assert!(text(&preview.stdout).contains("Dry run. No files written."));
    assert!(!config.exists());

    let out = init(dir.path(), &["--yes"]);
    assert!(out.status.success(), "{}", text(&out.stderr));
    let stdout = text(&out.stdout);
    assert!(stdout.contains("SQLite · 2 tables"), "{stdout}");
    assert!(stdout.contains("seedkit preview"), "{stdout}");

    let written = fs::read_to_string(&config).unwrap();
    assert!(
        written.contains("[generate]\nrows = 100\nseed = 42\n"),
        "{written}"
    );
    // The connection stays in .env, where its password belongs.
    assert!(!written.contains("app.db"), "{written}");
    // Each table is listed, ready to be given its own row count.
    assert!(
        written.contains("# [tables.orders]\n# rows = 100"),
        "{written}"
    );

    // The starter works as written.
    let plan = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir.path())
        .env_remove("DATABASE_URL")
        .arg("plan")
        .output()
        .unwrap();
    assert!(plan.status.success(), "{}", text(&plan.stderr));
    assert!(
        text(&plan.stdout).contains("200 rows"),
        "{}",
        text(&plan.stdout)
    );

    // A second run leaves the file alone.
    let again = init(dir.path(), &["--yes"]);
    assert!(!again.status.success());
    assert!(text(&again.stderr).contains("Kept existing seedkit.toml"));
    assert_eq!(fs::read_to_string(&config).unwrap(), written);
}

#[test]
fn init_without_a_project_or_database_says_what_it_looked_for() {
    let dir = tempfile::tempdir().unwrap();
    let out = init(dir.path(), &["--yes"]);
    assert!(!out.status.success());
    let stderr = text(&out.stderr);
    assert!(stderr.contains("No Prisma or Drizzle project"), "{stderr}");
    assert!(stderr.contains("DATABASE_URL"), "{stderr}");
    assert!(!dir.path().join("seedkit.toml").exists());
}
