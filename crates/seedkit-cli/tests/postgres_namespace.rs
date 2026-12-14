use std::path::Path;
use std::process::{Command, Output};

fn run(dir: &Path, url: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .env("DATABASE_URL", url)
        .args(args)
        .output()
        .unwrap()
}

fn success(dir: &Path, url: &str, args: &[&str]) -> String {
    let result = run(dir, url, args);
    assert!(
        result.status.success(),
        "{args:?}: {}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap()
}

#[tokio::test]
async fn every_command_uses_the_selected_postgres_schema() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let unique = dir
        .path()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .trim_start_matches('.');
    let ns = format!("tenant \"quoted\".{unique}");
    let quoted = format!("\"{}\"", ns.replace('"', "\"\""));
    let shared = format!("sk_shared_{unique}").to_ascii_lowercase();
    let marker = format!("sk_marker_{unique}").to_ascii_lowercase();
    let target = format!("{quoted}.\"{shared}\"");
    let public = format!("public.\"{shared}\"");
    sqlx::raw_sql(&format!("CREATE SCHEMA {quoted};
        CREATE TABLE {target} (id SERIAL PRIMARY KEY, name TEXT NOT NULL);
        CREATE TABLE {quoted}.{marker} (label TEXT NOT NULL, parent_id INTEGER REFERENCES {target}(id));
        CREATE TABLE {public} (id SERIAL PRIMARY KEY, name TEXT NOT NULL);
        INSERT INTO {target} (name) VALUES ('tenant A'), ('tenant B');
        INSERT INTO {public} (name) VALUES ('public only');")).execute(&pool).await.unwrap();

    let config = dir.path().join("seedkit.toml");
    std::fs::write(&config, "[database]\nschema = \"public\"\n").unwrap();
    let missing = run(
        dir.path(),
        &url,
        &["introspect", "--schema", &format!("missing_{unique}")],
    );
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stderr).contains("does not exist or is inaccessible"));
    let inspect = success(
        dir.path(),
        &url,
        &["introspect", "--schema", &ns, "--format", "json"],
    );
    let json: serde_json::Value = serde_json::from_str(&inspect).unwrap();
    assert_eq!(json["tables"].as_object().unwrap().len(), 2);
    assert_eq!(json["tables"][&shared]["schema_name"], ns);
    std::fs::write(
        &config,
        format!(
            "[database]\nschema = {}\n",
            serde_json::to_string(&ns).unwrap()
        ),
    )
    .unwrap();
    assert!(success(dir.path(), &url, &["preview", "--rows", "1"]).contains(&marker));
    assert!(success(dir.path(), &url, &["graph", "--format", "dot"]).contains(&marker));

    success(
        dir.path(),
        &url,
        &[
            "sample",
            "--tables",
            &shared,
            "--min-rows",
            "1",
            "--output",
            "profile.json",
        ],
    );
    let profile: serde_json::Value =
        serde_json::from_slice(&std::fs::read(dir.path().join("profile.json")).unwrap()).unwrap();
    assert_eq!(profile[0]["row_count"], 2);

    let sql = success(
        dir.path(),
        &url,
        &["generate", "--rows", "1", "--seed", "5"],
    );
    assert!(sql.contains(&format!("INSERT INTO {target}")));
    sqlx::raw_sql(&sql).execute(&pool).await.unwrap();
    success(
        dir.path(),
        &url,
        &["generate", "--copy", "--rows", "1", "--output", "dump.sql"],
    );
    assert!(std::fs::read_to_string(dir.path().join("dump.sql"))
        .unwrap()
        .contains(&format!("COPY {target}")));
    success(
        dir.path(),
        &url,
        &["generate", "--rows", "2", "--output", "direct"],
    );
    success(dir.path(), &url, &["check"]);
    let tenant_rows: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {target}"))
        .fetch_one(&pool)
        .await
        .unwrap();
    let public_rows: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {public}"))
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!((tenant_rows, public_rows), (5, 1));
    sqlx::query(&format!("ALTER TABLE {target} ADD COLUMN tenant_only TEXT"))
        .execute(&pool)
        .await
        .unwrap();
    let drift = run(
        dir.path(),
        &url,
        &["check", "--schema", &ns, "--format", "json"],
    );
    assert_eq!(drift.status.code(), Some(1));
    assert!(String::from_utf8(drift.stdout)
        .unwrap()
        .contains("tenant_only"));

    sqlx::raw_sql(&format!(
        "DROP SCHEMA {quoted} CASCADE; DROP TABLE {public}"
    ))
    .execute(&pool)
    .await
    .unwrap();
}

#[tokio::test]
async fn postgres_distinguishes_not_null_from_table_checks_and_reports_duplicate_inserts_once() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let ns = format!("sk_checks_{}", dir.file_name().unwrap().to_str().unwrap());
    sqlx::raw_sql(&format!(
        r#"CREATE SCHEMA "{ns}";
        CREATE TABLE "{ns}".users(id serial PRIMARY KEY, email text NOT NULL UNIQUE);
        CREATE TABLE "{ns}".posts(id serial PRIMARY KEY, title text NOT NULL,
            CONSTRAINT valid CHECK (lower(title) <> ''));
        CREATE TABLE "{ns}".scores(score integer NOT NULL CONSTRAINT valid CHECK (score >= 0));"#
    ))
    .execute(&pool)
    .await
    .unwrap();

    for args in [vec!["plan"], vec!["reset", "--dry-run"]] {
        let args = [args.as_slice(), &["--schema", &ns, "--format", "json"]].concat();
        let report: serde_json::Value = serde_json::from_str(&success(dir, &url, &args)).unwrap();
        let warnings = report["warnings"].as_array().unwrap();
        assert_eq!(warnings.len(), 1, "{report}");
        assert!(warnings[0].as_str().unwrap().contains("posts has CHECK"));
    }
    success(
        dir,
        &url,
        &["seed", "--schema", &ns, "--include", "users", "--rows", "2"],
    );
    let duplicate = run(dir, &url, &["seed", "--schema", &ns, "--locked"]);
    let error = String::from_utf8_lossy(&duplicate.stderr);
    assert!(!duplicate.status.success());
    assert_eq!(error.matches("duplicate key").count(), 1, "{error}");
    assert!(error.contains("users_email_key") && error.contains("seedkit reset --dry-run"));
    sqlx::query(&format!(r#"DROP SCHEMA "{ns}" CASCADE"#))
        .execute(&pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn postgres_copy_roundtrips_and_refuses_partial_loads() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ns = format!("copy_{}", std::process::id());
    sqlx::raw_sql(&format!("CREATE SCHEMA {ns};
        CREATE TABLE {ns}.items (id SERIAL PRIMARY KEY, label TEXT NOT NULL, code INTEGER NOT NULL UNIQUE);"))
        .execute(&pool).await.unwrap();
    std::fs::write(
        dir.path().join("seedkit.toml"),
        r#"[columns."items.label"]
values = ["one\ttwo\nthree\\N"]"#,
    )
    .unwrap();
    let args = [
        "generate", "--schema", &ns, "--rows", "2001", "--seed", "42", "--copy", "--output",
        "direct",
    ];
    let first = run(dir.path(), &url, &args);
    let msg = String::from_utf8_lossy(&first.stderr);
    assert!(
        first.status.success() && !msg.contains("Using INSERT") && !msg.contains("ignoring"),
        "{msg}"
    );
    // Make the conflict occur only after the first two chunks.
    sqlx::query(&format!("DELETE FROM {ns}.items WHERE id < 2001"))
        .execute(&pool)
        .await
        .unwrap();
    let second = run(dir.path(), &url, &args);
    assert!(!second.status.success());
    assert!(
        String::from_utf8_lossy(&second.stderr).contains("duplicate key"),
        "{second:?}"
    );
    let rows = sqlx::query_scalar::<_, String>(&format!("SELECT label FROM {ns}.items"))
        .fetch_all(&pool)
        .await
        .unwrap();
    assert_eq!(rows, ["one\ttwo\nthree\\N"]);

    // The referenced sequence has gaps. Logical keys still map to the correct row.
    sqlx::raw_sql(&format!(
        "ALTER SEQUENCE {ns}.items_id_seq INCREMENT BY 7;
        CREATE TABLE {ns}.details (item_id INT UNIQUE NOT NULL REFERENCES {ns}.items(id));"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let fallback = run(
        dir.path(),
        &url,
        &[
            "generate", "--schema", &ns, "--rows", "97", "--seed", "43", "--copy", "--output",
            "direct",
        ],
    );
    let msg = String::from_utf8_lossy(&fallback.stderr);
    assert!(
        fallback.status.success() && msg.contains("Using INSERT"),
        "{msg}"
    );
    let n = sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*) FROM {ns}.details WHERE item_id > 2001"
    ))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(n, 97);
    sqlx::raw_sql(&format!("DROP SCHEMA {ns} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
}
