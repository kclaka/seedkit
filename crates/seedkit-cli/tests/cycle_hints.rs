use std::fs;
use std::path::Path;
use std::process::Command;

use sqlx::SqlitePool;

fn seedkit(dir: &Path, args: &[&str]) -> String {
    let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(args)
        .args(["--db", "sqlite://fixture.db"])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

async fn cyclic_fixture(dir: &Path) {
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("fixture.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql(
        "CREATE TABLE a (id INTEGER PRIMARY KEY, b_id INTEGER REFERENCES b(id));
         CREATE TABLE b (id INTEGER PRIMARY KEY, a_id INTEGER REFERENCES a(id));",
    )
    .execute(&pool)
    .await
    .unwrap();
    pool.close().await;
}

fn hint(dir: &Path, edge: &str) {
    fs::write(
        dir.join("seedkit.toml"),
        format!("[graph]\nbreak_cycle_at = [\"{edge}\"]\n"),
    )
    .unwrap();
}

#[tokio::test]
async fn graph_defers_the_configured_edge() {
    let temp = tempfile::tempdir().unwrap();
    cyclic_fixture(temp.path()).await;
    // Without a hint, SeedKit breaks the cycle at b.a_id.
    hint(temp.path(), "a.b_id");
    let diagram = seedkit(temp.path(), &["graph"]);
    assert!(diagram.contains("a -.->|b_id (deferred)| b"), "{diagram}");
    assert!(diagram.contains("b -->|a_id| a"), "{diagram}");
}

#[tokio::test]
async fn lock_replay_keeps_the_recorded_cycle_break() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    cyclic_fixture(dir).await;
    hint(dir, "a.b_id");
    let first = seedkit(dir, &["generate", "--rows", "2", "--seed", "9"]);
    assert!(first.contains("UPDATE \"a\" SET \"b_id\""), "{first}");

    hint(dir, "b.a_id");
    let replay = seedkit(dir, &["generate", "--from-lock"]);
    assert_eq!(replay, first);
}
