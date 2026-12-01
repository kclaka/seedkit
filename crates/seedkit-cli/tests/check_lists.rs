use serde_json::Value;
use sqlx::{AnyConnection, Connection, Row};
use std::process::Command;

async fn check_lists(url: &str) {
    sqlx::any::install_default_drivers();
    let dir = tempfile::tempdir().unwrap();
    let name = format!(
        "sk_checks_{}",
        dir.path()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .trim_start_matches('.')
            .to_ascii_lowercase()
    );
    let mut db = AnyConnection::connect(url).await.unwrap();
    // PostgreSQL permits the same constraint name on different tables.
    if url.starts_with("postgres") {
        sqlx::query(&format!("CREATE TABLE {name}_other (status TEXT CONSTRAINT {name}_state CHECK (status IN ('unrelated')))"))
            .execute(&mut db).await.unwrap();
    }
    sqlx::query(&format!("CREATE TABLE {name} (status VARCHAR(30) NOT NULL CONSTRAINT {name}_state CHECK (status IN ('trialing','it''s paused','stop')), level_code INTEGER NOT NULL, CHECK (LEVEL_CODE IN (-2, 5)), CHECK (level_code IN (-2.0, 5.00, 42.0)), CHECK (status IN ('trialing','it''s paused')))"))
        .execute(&mut db).await.unwrap();
    let generate = |extra: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .env("DATABASE_URL", url)
            .args([
                "generate",
                "--rows",
                "24",
                "--seed",
                "9",
                "--include",
                &name,
                "--format",
                "json",
            ])
            .args(extra)
            .output()
            .unwrap()
    };
    let out = generate(&[]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let data: Value = serde_json::from_slice(&out.stdout).unwrap();
    let rows = data[&name].as_array().unwrap();
    assert_eq!(rows.len(), 24);
    if let Some(row) = rows.iter().find(|r| {
        !matches!(r["status"].as_str(), Some("trialing" | "it's paused"))
            || !matches!(r["level_code"].as_i64(), Some(-2 | 5))
    }) {
        let ddl = if url.starts_with("mysql") {
            sqlx::query(&format!("SHOW CREATE TABLE {name}"))
                .fetch_one(&mut db)
                .await
                .unwrap()
                .get::<String, _>(1)
        } else {
            name.clone()
        };
        panic!("Generated row {row} violates the CHECK lists in {ddl}");
    }
    let direct = generate(&["--output", "direct"]);
    assert!(
        direct.status.success(),
        "{}",
        String::from_utf8_lossy(&direct.stderr)
    );
    let count: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {name}"))
        .fetch_one(&mut db)
        .await
        .unwrap();
    assert_eq!(count, 24);
    std::fs::write(
        dir.path().join("seedkit.toml"),
        format!("[columns.\"{name}.status\"]\nvalues=['forbidden']\n"),
    )
    .unwrap();
    let bad = generate(&[]);
    assert!(!bad.status.success() && bad.stdout.is_empty());
    assert!(String::from_utf8_lossy(&bad.stderr).contains("CHECK list"));
    if url.starts_with("postgres") {
        sqlx::query(&format!("DROP TABLE {name}_other"))
            .execute(&mut db)
            .await
            .unwrap();
    }
    sqlx::query(&format!("DROP TABLE {name}"))
        .execute(&mut db)
        .await
        .unwrap();
}

#[tokio::test]
async fn sqlite_check_lists() {
    let dir = tempfile::tempdir().unwrap();
    check_lists(&format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("db.sqlite").display()
    ))
    .await;
}
#[tokio::test]
async fn postgres_check_lists() {
    if let Ok(url) = std::env::var("TEST_POSTGRES_URL") {
        check_lists(&url).await;
    }
}
#[tokio::test]
async fn mysql_check_lists() {
    if let Ok(url) = std::env::var("TEST_MYSQL_URL") {
        check_lists(&url).await;
    }
}
