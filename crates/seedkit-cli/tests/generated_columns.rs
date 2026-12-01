use serde_json::Value;
use sqlx::{AnyConnection, Connection};
use std::process::Command;

async fn check_generated_column(url: &str, postgres: bool) {
    let dir = tempfile::tempdir().unwrap();
    let name = format!(
        "sk_calc_{}",
        dir.path()
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .trim_start_matches('.')
            .to_ascii_lowercase()
    );
    sqlx::any::install_default_drivers();
    let mut db = AnyConnection::connect(url).await.unwrap();
    sqlx::query(&format!("CREATE TABLE {name} (quantity SMALLINT NOT NULL, computed_total BIGINT GENERATED ALWAYS AS (quantity + 1) STORED)"))
        .execute(&mut db).await.unwrap();
    let run = |args: &[&str]| {
        let result = Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .env("DATABASE_URL", url)
            .args(args)
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        String::from_utf8(result.stdout).unwrap()
    };
    let inspect: Value = serde_json::from_str(&run(&["introspect", "--format", "json"])).unwrap();
    assert_eq!(
        inspect["tables"][&name]["columns"]["computed_total"]["is_generated"],
        true
    );
    std::fs::write(
        dir.path().join("seedkit.toml"),
        format!("[columns.\"{name}.computed_total\"]\nvalues = ['fabricated']\n"),
    )
    .unwrap();
    for format in ["json", "sql", "csv"] {
        let data = run(&[
            "generate",
            "--include",
            &name,
            "--rows",
            "10",
            "--format",
            format,
        ]);
        assert!(data.contains("quantity") && !data.contains("computed_total"));
    }
    if postgres {
        let copy = run(&["generate", "--from-lock", "--copy"]);
        assert!(copy.contains("COPY") && !copy.contains("computed_total"));
    }
    run(&["generate", "--from-lock", "--output", "direct"]);
    let count: i64 = sqlx::query_scalar(&format!(
        "SELECT COUNT(*) FROM {name} WHERE computed_total = quantity + 1"
    ))
    .fetch_one(&mut db)
    .await
    .unwrap();
    assert_eq!(count, 10);
    sqlx::query(&format!("DROP TABLE {name}"))
        .execute(&mut db)
        .await
        .unwrap();
}

#[tokio::test]
async fn generated_columns_in_sqlite() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!(
        "sqlite://{}?mode=rwc",
        dir.path().join("db.sqlite").display()
    );
    check_generated_column(&url, false).await;
}

#[tokio::test]
async fn generated_columns_in_postgres() {
    if let Ok(url) = std::env::var("TEST_POSTGRES_URL") {
        check_generated_column(&url, true).await;
    }
}

#[tokio::test]
async fn generated_columns_in_mysql() {
    if let Ok(url) = std::env::var("TEST_MYSQL_URL") {
        check_generated_column(&url, false).await;
    }
}
