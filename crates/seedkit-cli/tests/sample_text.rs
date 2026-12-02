use serde_json::Value;
use sqlx::SqlitePool;
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn run(dir: &Path, cmd: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args([cmd, "--db", "sqlite://source.db"])
        .args(args)
        .output()
        .unwrap()
}

#[tokio::test]
async fn only_selected_text_reaches_profiles_and_generated_rows() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.path().join("source.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql("CREATE TABLE contacts (id INTEGER PRIMARY KEY, name TEXT NOT NULL, note TEXT NOT NULL, email TEXT, status TEXT NOT NULL, quantity INTEGER NOT NULL);
        INSERT INTO contacts VALUES (1, 'source-name1', 'source-note1', 'source-email', 'in_review', -3),
        (2, 'source-name2', 'source-note2', 'source-email', 'in_review', 2),
        (3, 'source-name3', 'source-note3', 'source-email', 'on_hold', 7);").execute(&pool).await.unwrap();
    pool.close().await;

    for opt_in in [false, true] {
        let mut args = vec!["--min-rows", "1", "--output", "profile.json"];
        if opt_in {
            args.extend(["--allow-text", "contacts.status"]);
        }
        let out = run(dir.path(), "sample", &args);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let profile = fs::read_to_string(dir.path().join("profile.json")).unwrap();
        let json: Value = serde_json::from_str(&profile).unwrap();
        let cols = &json[0]["column_distributions"];
        let quantity = &cols["quantity"]["Numeric"];
        assert_eq!(
            [&quantity["min"], &quantity["max"], &quantity["mean"]],
            [-3.0, 7.0, 2.0]
        );
        // Population standard deviation of [-3, 2, 7].
        let stddev = quantity["stddev"].as_f64().unwrap();
        assert!((stddev - (50.0_f64 / 3.0).sqrt()).abs() < 1e-9, "{stddev}");
        assert!(
            cols.get("name").is_none() && cols.get("note").is_none() && cols.get("email").is_none()
        );
        if opt_in {
            assert_eq!(
                cols["status"]["Categorical"]["values"][0],
                serde_json::json!(["in_review", 2.0 / 3.0])
            );
        } else {
            assert!(cols.get("status").is_none());
        }

        let out = run(
            dir.path(),
            "generate",
            &[
                "--subset",
                "profile.json",
                "--rows",
                "12",
                "--seed",
                "42",
                "--format",
                "json",
            ],
        );
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let generated = String::from_utf8(out.stdout).unwrap();
        assert!(!profile.contains("source-") && !generated.contains("source-"));
        if opt_in {
            let data: Value = serde_json::from_str(&generated).unwrap();
            assert!(data["contacts"]
                .as_array()
                .unwrap()
                .iter()
                .all(|r| matches!(r["status"].as_str(), Some("in_review" | "on_hold"))));
        }
    }
    for invalid in ["contacts.email", "contacts.typo", "status"] {
        assert!(!run(dir.path(), "sample", &["--allow-text", invalid])
            .status
            .success());
    }
}

#[tokio::test]
async fn mysql_samples_numeric_aggregates_and_opted_in_text() {
    let Ok(url) = std::env::var("TEST_MYSQL_URL") else {
        return;
    };
    let dir = tempfile::tempdir().unwrap();
    let suffix = dir
        .path()
        .file_name()
        .unwrap()
        .to_str()
        .unwrap()
        .trim_start_matches('.')
        .to_ascii_lowercase();
    let table = format!("sk_sample_{suffix}");
    let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
    sqlx::query(&format!("CREATE TABLE {table} (quantity INTEGER, price DECIMAL(10,2), status VARCHAR(20), note TEXT)"))
        .execute(&pool).await.unwrap();
    sqlx::query(&format!("INSERT INTO {table} VALUES (-3, 1.25, 'open', 'private'), (7, 3.75, 'open', 'private'), (NULL, NULL, 'closed', 'private')"))
        .execute(&pool).await.unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir.path())
        .env("DATABASE_URL", &url)
        .args([
            "sample",
            "--tables",
            &table,
            "--min-rows",
            "1",
            "--allow-text",
            &format!("{table}.status"),
            "--output",
            "profile.json",
        ])
        .output()
        .unwrap();
    sqlx::query(&format!("DROP TABLE {table}"))
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let profile: Value =
        serde_json::from_slice(&fs::read(dir.path().join("profile.json")).unwrap()).unwrap();
    let cols = &profile[0]["column_distributions"];
    assert_eq!(cols["quantity"]["Numeric"]["min"], -3.0);
    assert_eq!(cols["quantity"]["Numeric"]["max"], 7.0);
    assert_eq!(cols["price"]["Numeric"]["mean"], 2.5);
    assert_eq!(cols["price"]["Numeric"]["stddev"], 1.25);
    assert_eq!(
        cols["status"]["Categorical"]["values"][0],
        serde_json::json!(["open", 2.0 / 3.0])
    );
    assert!(cols.get("note").is_none());
}
