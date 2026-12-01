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
