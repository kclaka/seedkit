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
    sqlx::raw_sql("CREATE TABLE contacts (id INTEGER PRIMARY KEY, name TEXT NOT NULL, note TEXT NOT NULL, email TEXT, status TEXT NOT NULL);
        INSERT INTO contacts VALUES (1, 'source-name1', 'source-note1', 'source-email', 'in_review'),
        (2, 'source-name2', 'source-note2', 'source-email', 'in_review'),
        (3, 'source-name3', 'source-note3', 'source-email', 'on_hold');").execute(&pool).await.unwrap();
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
