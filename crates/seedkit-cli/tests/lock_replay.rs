use std::fs;
use std::path::Path;
use std::process::Command;

use serde_json::Value;
use sqlx::SqlitePool;

fn generate(dir: &Path, args: &[&str]) -> String {
    let result = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args([
            "generate",
            "--db",
            "sqlite://fixture.db",
            "--format",
            "json",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    String::from_utf8(result.stdout).unwrap()
}

#[tokio::test]
async fn repeated_replay_preserves_data_and_locked_configuration() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("fixture.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE events (id UUID PRIMARY KEY, created_at TIMESTAMP NOT NULL, label TEXT NOT NULL);
         CREATE TABLE audit (id INTEGER PRIMARY KEY);
         CREATE TABLE logs (id INTEGER PRIMARY KEY);",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;

    let config = dir.join("seedkit.toml");
    fs::write(
        &config,
        "[columns.\"events.label\"]\nvalues = [\"first\", \"second\"]\nweights = [0, 1]\n",
    )
    .unwrap();
    let expected = generate(
        dir,
        &[
            "--seed",
            "42",
            "--rows",
            "4",
            "--include",
            "events,audit",
            "--exclude",
            "audit",
        ],
    );
    let data: Value = serde_json::from_str(&expected).unwrap();
    assert_eq!(data.as_object().unwrap().len(), 1);
    let rows = data["events"].as_array().unwrap();
    assert_eq!(rows.len(), 4);
    assert!(rows.iter().all(|row| row["label"] == "second"));

    let lock_path = dir.join("seedkit.lock");
    let mut lock: Value = serde_json::from_slice(&fs::read(&lock_path).unwrap()).unwrap();
    // A lock created by --ai can contain no overrides if the rules classified every column.
    lock["config"]["ai_enabled"] = true.into();
    fs::write(&lock_path, serde_json::to_vec(&lock).unwrap()).unwrap();

    fs::write(
        &config,
        "[columns.\"events.label\"]\nvalues = [\"changed\"]\n",
    )
    .unwrap();
    let first = generate(dir, &["--from-lock"]);
    assert_eq!(first, expected);
    fs::remove_file(config).unwrap();
    let second = generate(dir, &["--from-lock"]);
    assert_eq!(second, expected);
    let rewritten: Value = serde_json::from_slice(&fs::read(lock_path).unwrap()).unwrap();
    assert_eq!(rewritten["config"], lock["config"]);
}

#[tokio::test]
async fn subset_replay_verifies_the_original_profile_before_output() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path().canonicalize().unwrap();
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("fixture.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::query("CREATE TABLE jobs (id INTEGER PRIMARY KEY, status TEXT NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    let profile = dir.join("profiles").join("jobs.json");
    fs::create_dir(profile.parent().unwrap()).unwrap();
    let contents = r#"[{"table_name":"jobs","row_count":20,"column_distributions":{"status":{"Categorical":{"values":[["review_required",1.0]]}}}}]"#;
    fs::write(&profile, contents).unwrap();
    let expected = generate(
        &dir,
        &[
            "--seed",
            "9",
            "--rows",
            "4",
            "--subset",
            profile.to_str().unwrap(),
        ],
    );
    assert!(expected.contains("review_required"));
    let lock: Value = serde_json::from_slice(&fs::read(dir.join("seedkit.lock")).unwrap()).unwrap();
    assert_eq!(
        std::path::Path::new(lock["config"]["subset"]["path"].as_str().unwrap()),
        Path::new("profiles").join("jobs.json")
    );
    assert_eq!(
        lock["config"]["subset"]["sha256"].as_str().unwrap().len(),
        64
    );
    assert!(!lock.to_string().contains("review_required"));
    assert_eq!(generate(&dir, &["--from-lock"]), expected);
    let replay = |verb: &str| {
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(&dir)
            .args([verb, "--db", "sqlite://fixture.db", "--from-lock"])
            .output()
            .unwrap()
    };
    let preview = replay("preview");
    assert!(
        preview.status.success()
            && String::from_utf8_lossy(&preview.stdout).contains("review_required")
    );
    let lock_before = fs::read(dir.join("seedkit.lock")).unwrap();
    fs::write(&profile, contents.replace("review_required", "new_status")).unwrap();
    for verb in ["generate", "preview"] {
        let out = replay(verb);
        assert!(!out.status.success() && out.stdout.is_empty());
        assert!(String::from_utf8_lossy(&out.stderr).contains("differs from seedkit.lock"));
    }
    fs::remove_file(&profile).unwrap();
    assert!(!replay("generate").status.success());
    assert_eq!(fs::read(dir.join("seedkit.lock")).unwrap(), lock_before);
}
