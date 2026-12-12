use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
use std::{fs, process::Command};

#[tokio::test]
async fn preview_uses_the_configured_or_locked_generation_plan_without_writes() {
    let dir = tempfile::tempdir().unwrap();
    let pool = SqlitePoolOptions::new()
        .connect_with(
            SqliteConnectOptions::new()
                .filename(dir.path().join("db"))
                .create_if_missing(true),
        )
        .await
        .unwrap();
    sqlx::raw_sql("CREATE TABLE orders(id INTEGER PRIMARY KEY, status TEXT NOT NULL); CREATE TABLE logs(id INTEGER PRIMARY KEY);").execute(&pool).await.unwrap();
    let config = dir.path().join("seedkit.toml");
    fs::write(&config,"[generate]\ninclude=['orders']\nrows=3\n[columns.'orders.status']\nvalues=['déjà livré']\n").unwrap();
    let run = |args: &[&str]| {
        let output = Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .arg(args[0])
            .args(["--db", "sqlite://db"])
            .args(&args[1..])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    };
    let preview = run(&["preview", "--limit", "2"]);
    assert_eq!(preview.matches("déjà livré").count(), 2);
    assert!(preview.contains("orders (3 rows)") && !preview.contains("logs"));
    let capped = run(&["preview", "--rows", "1001"]);
    assert!(capped.contains("orders (1001 rows)"));
    assert_eq!(capped.matches("déjà livré").count(), 1000);
    let lock = dir.path().join("seedkit.lock");
    assert!(!lock.exists());
    let generated = run(&["generate", "--format", "json"]);
    assert_eq!(generated.matches("déjà livré").count(), 3);
    let before = fs::read(&lock).unwrap();
    fs::remove_file(config).unwrap();
    assert_eq!(
        run(&["preview", "--from-lock"])
            .matches("déjà livré")
            .count(),
        3
    );
    assert_eq!(fs::read(lock).unwrap(), before);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM orders")
            .fetch_one(&pool)
            .await
            .unwrap(),
        0
    );
}
