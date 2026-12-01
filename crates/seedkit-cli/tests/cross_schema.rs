use serde_json::Value;
use std::{fs, process::Command};

#[tokio::test]
async fn remote_keys_are_read_only_and_never_resolve_to_a_local_namesake() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let db = sqlx::PgPool::connect(&url).await.unwrap();
    let work = tempfile::tempdir().unwrap();
    let id = work
        .path()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .trim_start_matches('.');
    let app = format!("app_{id}");
    let auth = format!("auth.{id}");
    let users = format!(r#""{auth}".users"#);
    let dest = format!(r#""{app}"."profiles""#);
    sqlx::raw_sql(&format!(r#"
        CREATE SCHEMA "{app}"; CREATE SCHEMA "{auth}";
        CREATE TABLE {users} (id UUID PRIMARY KEY, tenant INT, code TEXT, UNIQUE(tenant, code));
        INSERT INTO {users} VALUES ('00000000-0000-4000-8000-000000000001', 3, 'A'), ('00000000-0000-4000-8000-000000000002', 8, 'B');
        CREATE TABLE "{app}".users (id UUID PRIMARY KEY);
        CREATE TABLE {dest} (id UUID PRIMARY KEY REFERENCES {users}(id), tenant INT NOT NULL, code TEXT NOT NULL,
            FOREIGN KEY (tenant, code) REFERENCES {users}(tenant, code));
        CREATE TABLE "{app}".audit (id SERIAL PRIMARY KEY, actor UUID REFERENCES {users}(id));
    "#)).execute(&db).await.unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(work.path())
            .env("DATABASE_URL", &url)
            .args(args)
            .args(["--schema", &app])
            .output()
            .unwrap()
    };
    let success = |args: &[&str]| {
        let out = run(args);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    let inspected: Value =
        serde_json::from_str(&success(&["introspect", "--format", "json"])).unwrap();
    let fks = inspected["tables"]["profiles"]["foreign_keys"]
        .as_array()
        .unwrap();
    assert_eq!(fks.len(), 2);
    assert!(fks
        .iter()
        .all(|fk| fk["referenced_schema"] == auth && fk["referenced_table"] == "users"));
    let args = [
        "generate",
        "--include",
        "profiles",
        "--rows",
        "2",
        "--seed",
        "42",
        "--format",
        "json",
    ];
    let missing = run(&args);
    assert!(!missing.status.success() && missing.stdout.is_empty());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("existing_parents"));
    let optional: Value = serde_json::from_str(&success(&[
        "generate",
        "--include",
        "audit",
        "--rows",
        "2",
        "--format",
        "json",
    ]))
    .unwrap();
    assert!(optional["audit"]
        .as_array()
        .unwrap()
        .iter()
        .all(|r| r["actor"].is_null()));
    assert!(optional.get("users").is_none());
    fs::write(work.path().join("seedkit.toml"), "[[existing_parents]]\ntable='profiles'\ncolumns=['id']\n[[existing_parents]]\ntable='profiles'\ncolumns=['tenant','code']\n").unwrap();
    let export = success(&args);
    let data: Value = serde_json::from_str(&export).unwrap();
    assert_eq!(data.as_object().unwrap().len(), 1);
    for row in data["profiles"].as_array().unwrap() {
        assert!(matches!(
            (row["tenant"].as_i64(), row["code"].as_str()),
            (Some(3), Some("A")) | (Some(8), Some("B"))
        ));
    }
    assert_eq!(
        success(&["generate", "--from-lock", "--format", "json"]),
        export
    );
    success(&["generate", "--from-lock", "--output", "direct"]);
    for table in [&dest, &users] {
        assert_eq!(
            sqlx::query_scalar::<_, i64>(&format!("SELECT count(*) FROM {table}"))
                .fetch_one(&db)
                .await
                .unwrap(),
            2
        );
    }
    sqlx::raw_sql(&format!(
        r#"DROP SCHEMA "{app}" CASCADE; DROP SCHEMA "{auth}" CASCADE;"#
    ))
    .execute(&db)
    .await
    .unwrap();
}
