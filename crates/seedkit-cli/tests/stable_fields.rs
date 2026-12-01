use serde_json::Value;
use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::{fs, path::Path, process::Command};

fn generate(dir: &Path, args: &[&str]) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(["generate", "--db", "sqlite://db", "--format", "json"])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    serde_json::from_slice(&output.stdout).unwrap()
}

#[tokio::test]
async fn unrelated_schema_edits_preserve_fields_and_old_locks_use_v1() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path();
    let pool = SqlitePoolOptions::new()
        .connect_with(
            SqliteConnectOptions::new()
                .filename(path.join("db"))
                .create_if_missing(true),
        )
        .await
        .unwrap();
    sqlx::query("CREATE TABLE users(id INTEGER PRIMARY KEY,email TEXT NOT NULL)")
        .execute(&pool)
        .await
        .unwrap();
    let args = ["--rows", "20", "--seed", "42"];
    let original = generate(path, &args);
    assert_eq!(generate(path, &["--from-lock"]), original);
    let lock_path = path.join("seedkit.lock");
    let mut lock: Value = serde_json::from_slice(&fs::read(&lock_path).unwrap()).unwrap();
    assert_eq!(lock["generator_version"], "fields-v2");
    lock.as_object_mut().unwrap().remove("generator_version");
    fs::write(&lock_path, serde_json::to_vec(&lock).unwrap()).unwrap();
    let legacy = generate(path, &["--from-lock"]);
    // Captured from the published SeedKit 1.6.0 binary at seed 42.
    assert_eq!(legacy["users"][0]["email"], "bret.0@example.net");
    assert_eq!(legacy["users"][1]["email"], "delpha.1@example.net");
    assert_eq!(legacy, generate(path, &["--from-lock"]));
    sqlx::raw_sql("ALTER TABLE users ADD COLUMN phone TEXT; CREATE TABLE unrelated(id INTEGER PRIMARY KEY,label TEXT);").execute(&pool).await.unwrap();
    let updated = generate(path, &args);
    for i in 0..20 {
        assert_eq!(original["users"][i]["email"], updated["users"][i]["email"]);
    }
    let other = generate(path, &["--rows", "20", "--seed", "43"]);
    assert_ne!(updated["users"], other["users"]);
}
