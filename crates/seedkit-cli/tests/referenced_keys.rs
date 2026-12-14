use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::process::Command;

#[tokio::test]
async fn unique_and_composite_references_work_for_appends_and_sql_exports() {
    for direct in [true, false] {
        let dir = tempfile::tempdir().unwrap();
        let pool = SqlitePoolOptions::new()
            .connect_with(
                SqliteConnectOptions::new()
                    .filename(dir.path().join("db"))
                    .foreign_keys(true)
                    .create_if_missing(true),
            )
            .await
            .unwrap();
        sqlx::raw_sql(include_str!(
            "../../../tests/fixtures/schemas/referenced_keys.sql"
        ))
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("INSERT INTO projects VALUES ('old','old','old','old')")
            .execute(&pool)
            .await
            .unwrap();
        let result = Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .args([
                "generate",
                "--db",
                "sqlite://db",
                "--rows",
                "12",
                "--seed",
                "42",
                "--output",
                if direct { "direct" } else { "data.sql" },
            ])
            .output()
            .unwrap();
        assert!(
            result.status.success(),
            "{}",
            String::from_utf8_lossy(&result.stderr)
        );
        if !direct {
            let sql = std::fs::read_to_string(dir.path().join("data.sql")).unwrap();
            sqlx::raw_sql(&sql).execute(&pool).await.unwrap();
        }
        let valid: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM tasks t JOIN projects p ON p.tenant_code=t.tenant_fk AND p.project_code=t.project_fk JOIN projects r ON r.role_code=t.role_code WHERE p.slug <> 'old' AND r.slug <> 'old'").fetch_one(&pool).await.unwrap();
        assert_eq!(valid, 12);
    }
}

#[tokio::test]
async fn unique_composite_child_keys_can_use_the_entire_parent_pool() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePoolOptions::new()
        .connect_with(
            SqliteConnectOptions::new()
                .filename(dir.path().join("db"))
                .foreign_keys(true)
                .create_if_missing(true),
        )
        .await
        .unwrap();
    sqlx::raw_sql("CREATE TABLE projects(slug TEXT NOT NULL, code TEXT NOT NULL, UNIQUE(slug,code));
        CREATE TABLE details(slug TEXT NOT NULL, code TEXT NOT NULL, PRIMARY KEY(code,slug), FOREIGN KEY(slug,code) REFERENCES projects(slug,code));").execute(&pool).await.unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir.path())
        .args([
            "generate",
            "--db",
            "sqlite://db",
            "--rows",
            "128",
            "--seed",
            "42",
            "--output",
            "direct",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let joined: i64 =
        sqlx::query_scalar("SELECT COUNT(*) FROM details JOIN projects USING(slug,code)")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(joined, 128);
}

#[tokio::test]
async fn late_generation_failure_rolls_back_batches_and_preserves_the_previous_export() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePoolOptions::new()
        .connect_with(
            SqliteConnectOptions::new()
                .filename(dir.path().join("db"))
                .create_if_missing(true),
        )
        .await
        .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE codes(code INTEGER NOT NULL UNIQUE CHECK(code BETWEEN 1 AND 1001));",
    )
    .execute(&pool)
    .await
    .unwrap();
    let file = dir.path().join("saved.sql");
    std::fs::write(&file, "previous export").unwrap();
    for dest in ["direct", "saved.sql"] {
        let result = Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .args([
                "generate",
                "--db",
                "sqlite://db",
                "--rows",
                "1002",
                "--seed",
                "42",
                "--output",
                dest,
            ])
            .output()
            .unwrap();
        let msg = String::from_utf8_lossy(&result.stderr);
        assert!(
            !result.status.success() && msg.contains("row 1001"),
            "{msg}"
        );
        assert_eq!(
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM codes")
                .fetch_one(&pool)
                .await
                .unwrap(),
            0
        );
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "previous export");
        assert!(!dir.path().join("seedkit.lock").exists());
    }
}
