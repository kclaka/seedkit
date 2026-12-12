use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use sqlx::SqlitePool;

fn seedkit(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(args)
        .args(["--db", "sqlite://fixture.db"])
        .env_remove("RUST_LOG")
        .output()
        .unwrap()
}

fn stderr(out: &Output) -> String {
    String::from_utf8_lossy(&out.stderr).into_owned()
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
async fn unknown_tables_in_flags_stop_before_output() {
    let temp = fixture().await;
    let dir = temp.path();
    for args in [
        ["--include", "usres"],
        ["--exclude", "ordrs"],
        ["--table-rows", "user=5"],
    ] {
        let out = seedkit(dir, &["generate", args[0], args[1]]);
        assert!(!out.status.success(), "{args:?} should fail");
        let message = stderr(&out);
        let typo = args[1].split('=').next().unwrap();
        assert!(message.contains(&format!("'{typo}'")), "{message}");
        assert!(message.contains("orders, users"), "{message}");
        assert!(out.stdout.is_empty(), "no output for {args:?}");
        assert!(!dir.join("seedkit.lock").exists(), "no lock for {args:?}");
    }
}

#[tokio::test]
async fn malformed_table_rows_are_rejected() {
    let temp = fixture().await;
    for value in ["users:5", "users=many", "=5"] {
        let out = seedkit(temp.path(), &["generate", "--table-rows", value]);
        assert!(!out.status.success(), "{value} should fail");
        assert!(
            stderr(&out).contains("expected TABLE=COUNT"),
            "{}",
            stderr(&out)
        );
    }
}

#[tokio::test]
async fn stale_config_entries_warn_but_generate() {
    let temp = fixture().await;
    let dir = temp.path();
    fs::write(
        dir.join("seedkit.toml"),
        "[tables.ghosts]\nrows = 3\n\n[columns.\"users.nickname\"]\nvalues = [\"x\"]\n",
    )
    .unwrap();
    let out = seedkit(dir, &["generate", "--rows", "2"]);
    assert!(out.status.success(), "{}", stderr(&out));
    let message = stderr(&out);
    assert!(message.contains("[tables.ghosts]"), "{message}");
    assert!(message.contains("users.nickname"), "{message}");
}

#[tokio::test]
async fn replay_rejects_settings_it_would_ignore() {
    let temp = fixture().await;
    for flag in [["--rows", "5"], ["--seed", "1"], ["--include", "users"]] {
        let out = seedkit(temp.path(), &["generate", "--from-lock", flag[0], flag[1]]);
        assert!(!out.status.success(), "{flag:?} should conflict");
        assert!(
            stderr(&out).contains("cannot be used with"),
            "{}",
            stderr(&out)
        );
    }
}

#[tokio::test]
async fn replay_cannot_add_sampling_or_request_new_ai_classifications() {
    let temp = fixture().await;
    let dir = temp.path();
    assert!(seedkit(dir, &["generate", "--rows", "2"]).status.success());
    let before = fs::read(dir.join("seedkit.lock")).unwrap();
    fs::write(dir.join("sample.json"), "[]").unwrap();
    for flags in [&["--subset", "sample.json"][..], &["--ai"]] {
        let mut args = vec!["generate", "--from-lock"];
        args.extend_from_slice(flags);
        let out = seedkit(dir, &args);
        assert!(!out.status.success() && out.stdout.is_empty());
        assert!(stderr(&out).contains(flags[0]));
        assert_eq!(fs::read(dir.join("seedkit.lock")).unwrap(), before);
    }
}

#[tokio::test]
async fn copy_flag_without_postgres_warns() {
    let temp = fixture().await;
    let out = seedkit(temp.path(), &["generate", "--rows", "1", "--copy"]);
    assert!(out.status.success(), "{}", stderr(&out));
    assert!(
        stderr(&out).contains("--copy applies only to PostgreSQL"),
        "{}",
        stderr(&out)
    );
}

#[tokio::test]
async fn verbose_enables_debug_logging() {
    let temp = fixture().await;
    let quiet = seedkit(temp.path(), &["introspect"]);
    assert!(!stderr(&quiet).contains("DEBUG"), "{}", stderr(&quiet));
    let verbose = seedkit(temp.path(), &["--verbose", "introspect"]);
    assert!(verbose.status.success());
    assert!(stderr(&verbose).contains("DEBUG"), "{}", stderr(&verbose));
}

#[tokio::test]
async fn logs_never_reach_generated_stdout() {
    let temp = tempfile::tempdir().unwrap();
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(temp.path().join("fixture.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    // Four rows exhaust the boolean pairs, so generation retries collisions.
    sqlx::raw_sql(
        "CREATE TABLE pairs (id INTEGER PRIMARY KEY, is_a BOOLEAN NOT NULL, is_b BOOLEAN NOT NULL, UNIQUE (is_a, is_b));",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
    for verbose in [false, true] {
        let mut args = vec!["generate", "--rows", "4", "--seed", "2"];
        if verbose {
            args.insert(0, "--verbose");
        }
        let out = seedkit(temp.path(), &args);
        assert!(out.status.success(), "{}", stderr(&out));
        let sql = String::from_utf8(out.stdout).unwrap();
        assert!(sql.starts_with("-- Generated by SeedKit\n"), "{sql}");
        assert!(!sql.contains("WARN") && !sql.contains("DEBUG"), "{sql}");
    }
}
