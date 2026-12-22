use std::path::Path;
use std::process::{Command, Output};

use sqlx::SqlitePool;

fn reset(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(["reset", "--db", "sqlite://fixture.db"])
        .args(args)
        .output()
        .unwrap()
}

async fn pool(dir: &Path) -> SqlitePool {
    SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("fixture.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap()
}

async fn count(pool: &SqlitePool, sql: &str) -> i64 {
    sqlx::query_scalar(sql).fetch_one(pool).await.unwrap()
}

async fn shop() -> (tempfile::TempDir, SqlitePool) {
    let temp = tempfile::tempdir().unwrap();
    let pool = pool(temp.path()).await;
    sqlx::raw_sql(
        "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL);
         CREATE TABLE orders (id INTEGER PRIMARY KEY, user_id INTEGER NOT NULL REFERENCES users(id));
         CREATE TABLE notes (id INTEGER PRIMARY KEY, body TEXT NOT NULL);
         INSERT INTO users (id, email) VALUES (41, 'old@a.test'), (42, 'old@b.test');
         INSERT INTO orders (id, user_id) VALUES (90, 41);
         INSERT INTO notes (body) VALUES ('keep me');",
    )
    .execute(&pool)
    .await
    .unwrap();
    (temp, pool)
}

#[tokio::test]
async fn reset_replaces_the_generated_tables_and_nothing_else() {
    let (temp, pool) = shop().await;
    let out = reset(temp.path(), &["--rows", "4", "--exclude", "notes", "--yes"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM users").await, 4);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM orders").await, 4);
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM users WHERE email LIKE 'old@%'").await,
        0
    );
    assert_eq!(
        count(&pool, "SELECT MIN(id) FROM users").await,
        1,
        "ids start over"
    );
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM notes WHERE body = 'keep me'").await,
        1
    );
    assert_eq!(
        count(
            &pool,
            "SELECT COUNT(*) FROM orders o JOIN users u ON u.id = o.user_id"
        )
        .await,
        4
    );
    assert!(temp.path().join("seedkit.lock").exists());
}

#[tokio::test]
async fn reset_cannot_replace_an_existing_parent_pool() {
    let (temp, db) = shop().await;
    std::fs::write(
        temp.path().join("seedkit.toml"),
        "[[existing_parents]]\ntable='orders'\ncolumns=['user_id']\n",
    )
    .unwrap();
    let blocked = reset(temp.path(), &["--dry-run"]);
    assert!(!blocked.status.success());
    assert!(String::from_utf8_lossy(&blocked.stdout).contains("uses its existing rows"));
    let plan = reset(
        temp.path(),
        &["--dry-run", "--include", "orders", "--format", "json"],
    );
    assert!(
        plan.status.success(),
        "{}",
        String::from_utf8_lossy(&plan.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&plan.stdout).unwrap();
    assert_eq!(report["tables"][0]["dependencies"][0]["source"], "existing");
    assert_eq!(report["total_delete_rows"], 1);
    let out = reset(temp.path(), &["--rows", "2", "--yes"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("existing_parents"));
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM users WHERE id IN (41,42)").await,
        2
    );
    let out = reset(
        temp.path(),
        &["--include", "orders", "--rows", "2", "--yes"],
    );
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(
        count(&db, "SELECT COUNT(*) FROM orders WHERE user_id IN (41,42)").await,
        2
    );
}

#[tokio::test]
async fn reset_needs_confirmation_when_not_interactive() {
    let (temp, pool) = shop().await;
    let out = reset(temp.path(), &["--rows", "4"]);
    assert!(!out.status.success());
    let message = String::from_utf8_lossy(&out.stderr);
    assert!(
        message.contains("--yes") && message.contains("users"),
        "{message}"
    );
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM users").await,
        2,
        "nothing deleted"
    );
}

#[tokio::test]
async fn a_failed_reseed_leaves_the_old_rows() {
    let (temp, pool) = shop().await;
    sqlx::raw_sql(
        "CREATE TRIGGER no_orders BEFORE INSERT ON orders BEGIN SELECT RAISE(ABORT, 'blocked'); END;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let out = reset(temp.path(), &["--rows", "3", "--exclude", "notes", "--yes"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("blocked"));
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM users WHERE email LIKE 'old@%'").await,
        2
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM orders").await, 1);
}

#[tokio::test]
async fn reset_clears_tables_that_reference_each_other() {
    let temp = tempfile::tempdir().unwrap();
    let pool = pool(temp.path()).await;
    sqlx::raw_sql(
        "PRAGMA foreign_keys = ON;
         CREATE TABLE teams (id INTEGER PRIMARY KEY, captain_id INTEGER REFERENCES players(id));
         CREATE TABLE players (id INTEGER PRIMARY KEY, team_id INTEGER NOT NULL REFERENCES teams(id));
         INSERT INTO teams (id) VALUES (1);
         INSERT INTO players (id, team_id) VALUES (1, 1);
         UPDATE teams SET captain_id = 1;",
    )
    .execute(&pool)
    .await
    .unwrap();
    let out = reset(temp.path(), &["--rows", "3", "--yes"]);
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM players").await, 3);
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM teams").await, 3);
}

#[tokio::test]
async fn reset_refuses_when_an_outside_table_references_the_rows() {
    let (temp, pool) = shop().await;
    sqlx::raw_sql(
        "CREATE TABLE reviews (id INTEGER PRIMARY KEY,
                               user_id INTEGER REFERENCES users(id) ON DELETE CASCADE);
         INSERT INTO reviews (user_id) VALUES (41);",
    )
    .execute(&pool)
    .await
    .unwrap();
    // Deleting users would cascade into reviews, which the reset excludes.
    let out = reset(
        temp.path(),
        &["--rows", "3", "--exclude", "notes,reviews", "--yes"],
    );
    assert!(!out.status.success());
    let message = String::from_utf8_lossy(&out.stderr);
    assert!(
        message.contains("reviews") && message.contains("users"),
        "{message}"
    );
    assert_eq!(count(&pool, "SELECT COUNT(*) FROM reviews").await, 1);
    assert_eq!(
        count(&pool, "SELECT COUNT(*) FROM users WHERE email LIKE 'old@%'").await,
        2
    );
}

fn server_reset(url: &str, args: &[&str]) -> Output {
    let dir = tempfile::tempdir().unwrap();
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir.path())
        .args(["reset", "--db", url, "--yes", "--rows", "1", "--seed", "42"])
        .args(args)
        .output()
        .unwrap()
}

#[tokio::test]
async fn postgres_resets_partitions_through_their_parent() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let ns = format!(
        "sk_{}",
        dir.path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .trim_start_matches('.')
    );
    sqlx::raw_sql(&format!(
        r#"CREATE SCHEMA "{ns}";
        CREATE TABLE "{ns}".events(id INT NOT NULL) PARTITION BY RANGE(id);
        CREATE TABLE "{ns}".events_default PARTITION OF "{ns}".events DEFAULT;
        INSERT INTO "{ns}".events VALUES (654321);"#
    ))
    .execute(&pool)
    .await
    .unwrap();
    let all = server_reset(&url, &["--schema", &ns, "--dry-run", "--format", "json"]);
    let partial = server_reset(
        &url,
        &["--schema", &ns, "--dry-run", "--exclude", "events_default"],
    );
    let out = server_reset(
        &url,
        &[
            "--schema",
            &ns,
            "--include",
            "events",
            "--exclude",
            "events_default",
        ],
    );
    let rows = |filter: &'static str| {
        let (pool, ns) = (pool.clone(), ns.clone());
        async move {
            sqlx::query_scalar::<_, i64>(&format!(
                r#"SELECT COUNT(*) FROM "{ns}".events_default WHERE {filter}"#
            ))
            .fetch_one(&pool)
            .await
            .unwrap()
        }
    };
    let remaining = rows("id = 654321").await;
    // The parent's rows live in its partitions. Resetting it replaces them.
    let reset = server_reset(&url, &["--schema", &ns]);
    let (old, fresh) = (rows("id = 654321").await, rows("id <> 654321").await);
    sqlx::query(&format!(r#"DROP SCHEMA "{ns}" CASCADE"#))
        .execute(&pool)
        .await
        .unwrap();
    assert!(
        all.status.success(),
        "{} {}",
        String::from_utf8_lossy(&all.stdout),
        String::from_utf8_lossy(&all.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&all.stdout).unwrap();
    assert_eq!(
        report["total_delete_rows"], 1,
        "a partition's rows are counted once, through its parent"
    );
    // A partition is part of its parent and cannot be left out on its own.
    for refused in [&partial, &out] {
        let stderr = String::from_utf8_lossy(&refused.stderr);
        assert!(!refused.status.success(), "{stderr}");
        assert!(stderr.contains("events_default"), "{stderr}");
    }
    assert_eq!(remaining, 1);
    assert!(
        reset.status.success(),
        "{}",
        String::from_utf8_lossy(&reset.stderr)
    );
    assert_eq!((old, fresh), (0, 1));
}

#[tokio::test]
async fn mysql_refuses_cross_database_cascades() {
    // Optional second connection with permission to create a sibling database.
    let (Ok(url), Ok(admin)) = (
        std::env::var("TEST_MYSQL_URL"),
        std::env::var("TEST_MYSQL_ADMIN_URL"),
    ) else {
        return;
    };
    let pool = sqlx::MySqlPool::connect(&admin).await.unwrap();
    let dir = tempfile::tempdir().unwrap();
    let name = format!(
        "sk_{}",
        dir.path()
            .file_name()
            .unwrap()
            .to_string_lossy()
            .trim_start_matches('.')
    );
    let app: String = sqlx::query_scalar("SELECT CAST(DATABASE() AS CHAR)")
        .fetch_one(&pool)
        .await
        .unwrap();
    let app = app.replace('`', "``");
    for sql in [
        format!("CREATE DATABASE `{name}`"),
        format!("CREATE TABLE `{name}`(id INT AUTO_INCREMENT PRIMARY KEY)"),
        format!("INSERT INTO `{name}` VALUES (41)"),
        format!("CREATE TABLE `{name}`.audit(user_id INT, FOREIGN KEY(user_id) REFERENCES `{app}`.`{name}`(id) ON DELETE CASCADE)"),
        format!("INSERT INTO `{name}`.audit VALUES (41)"),
    ] { sqlx::query(&sql).execute(&pool).await.unwrap(); }
    // Some MySQL versions restrict the global InnoDB catalog to PROCESS.
    // A restricted account must fail closed even when it cannot see audit.
    let dry = server_reset(
        &admin,
        &["--include", &name, "--dry-run", "--format", "json"],
    );
    let limited = server_reset(&url, &["--include", &name, "--dry-run"]);
    let restricted = server_reset(&url, &["--include", &name]);
    let out = server_reset(&admin, &["--include", &name]);
    let remaining: i64 = sqlx::query_scalar(&format!("SELECT COUNT(*) FROM `{name}`.audit"))
        .fetch_one(&pool)
        .await
        .unwrap();
    sqlx::query(&format!("DROP DATABASE `{name}`"))
        .execute(&pool)
        .await
        .unwrap();
    let unblocked = server_reset(
        &admin,
        &["--include", &name, "--dry-run", "--format", "json"],
    );
    sqlx::query(&format!("DROP TABLE `{name}`"))
        .execute(&pool)
        .await
        .unwrap();
    assert!(!dry.status.success());
    assert!(!limited.status.success());
    let reason = String::from_utf8_lossy(&limited.stdout);
    assert!(
        reason.contains("audit") || reason.contains("INNODB_FOREIGN"),
        "{reason}"
    );
    assert!(String::from_utf8_lossy(&dry.stdout).contains("audit"));
    assert!(
        unblocked.status.success(),
        "{} {}",
        String::from_utf8_lossy(&unblocked.stdout),
        String::from_utf8_lossy(&unblocked.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&unblocked.stdout).unwrap();
    assert_eq!(report["total_delete_rows"], 1);
    let reason = String::from_utf8_lossy(&restricted.stderr);
    assert!(
        !restricted.status.success()
            && (reason.contains("audit") || reason.contains("INNODB_FOREIGN")),
        "{reason}"
    );
    assert!(!out.status.success());
    assert!(
        String::from_utf8_lossy(&out.stderr).contains("audit"),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert_eq!(remaining, 1);
}

#[tokio::test]
async fn dry_run_counts_deletions_and_preserves_data_sequences_and_locks() {
    let (temp, pool) = shop().await;
    sqlx::raw_sql(
        r#"CREATE TABLE "other ""table" (id INTEGER PRIMARY KEY AUTOINCREMENT);
        INSERT INTO "other ""table" VALUES (55);"#,
    )
    .execute(&pool)
    .await
    .unwrap();
    let lock = temp.path().join("seedkit.lock");
    std::fs::write(&lock, b"keep").unwrap();
    let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(temp.path())
        .args([
            "reset",
            "--dry-run",
            "--db",
            "sqlite://fixture.db?mode=ro",
            "--exclude",
            "notes",
            "--table-rows",
            "orders=0",
            "--rows",
            "3",
            "--format",
            "json",
            "--as-of",
            "2025-01-01",
        ])
        .output()
        .unwrap();
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert_eq!(report["preserved_tables"], serde_json::json!(["notes"]));
    assert_eq!(report["total_rows"], 6);
    assert_eq!(report["total_delete_rows"], 4);
    let table = |name: &str| {
        report["tables"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"] == name)
            .unwrap()
    };
    assert_eq!(table("users")["delete_rows"], 2);
    assert_eq!(table("orders")["delete_rows"], 1);
    assert_eq!(table("orders")["rows"], 0);
    assert_eq!(table("other \"table")["delete_rows"], 1);
    assert_eq!(count(&pool, "SELECT seq FROM sqlite_sequence").await, 55);
    assert_eq!(
        count(&pool, "SELECT count(*) FROM users WHERE email LIKE 'old@%'").await,
        2
    );
    assert_eq!(std::fs::read(lock).unwrap(), b"keep");
}

#[tokio::test]
async fn dry_run_displays_scope_even_when_cascades_block_reset() {
    let (temp, pool) = shop().await;
    let out = reset(temp.path(), &["--dry-run", "--include", "users", "--yes"]);
    assert!(!out.status.success());
    let text = String::from_utf8(out.stdout).unwrap();
    assert!(text.contains("orders.user_id references users"), "{text}");
    assert!(text.contains("delete 2"), "{text}");
    assert_eq!(count(&pool, "SELECT count(*) FROM orders").await, 1);
    assert!(!temp.path().join("seedkit.lock").exists());
}

#[tokio::test]
async fn dry_run_and_plan_restore_the_same_lock_without_replacing_it() {
    let (temp, pool) = shop().await;
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(temp.path())
            .args(args)
            .args(["--db", "sqlite://fixture.db"])
            .output()
            .unwrap()
    };
    let out = run(&[
        "generate",
        "--exclude",
        "notes",
        "--seed",
        "9",
        "--rows",
        "3",
        "--as-of",
        "2025-01-01",
    ]);
    assert!(out.status.success());
    let path = temp.path().join("seedkit.lock");
    let lock = std::fs::read(&path).unwrap();
    for args in [
        &["plan", "--from-lock", "--format", "json"][..],
        &["reset", "--from-lock", "--dry-run", "--format", "json"],
    ] {
        let out = run(args);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["total_rows"], 6);
        assert_eq!(report["seed"], 9);
        assert_eq!(report["as_of"], "2025-01-01T00:00:00Z");
        assert_eq!(report["preserved_tables"], serde_json::json!(["notes"]));
        assert_eq!(std::fs::read(&path).unwrap(), lock);
    }
    assert_eq!(count(&pool, "SELECT count(*) FROM users").await, 2);
    let invalid = reset(temp.path(), &["--format", "json", "--yes"]);
    assert!(!invalid.status.success());
    assert_eq!(count(&pool, "SELECT count(*) FROM users").await, 2);
}

#[tokio::test]
async fn dry_run_blocks_configured_keys_into_a_table_reset_would_empty() {
    let (temp, pool) = shop().await;
    std::fs::write(
        temp.path().join("seedkit.toml"),
        "[columns.'orders.user_id']\nvalues=[41,42]",
    )
    .unwrap();
    let out = reset(
        temp.path(),
        &[
            "--dry-run",
            "--format",
            "json",
            "--table-rows",
            "users=0,orders=2",
        ],
    );
    assert!(!out.status.success());
    let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
    assert!(report["errors"][0]
        .as_str()
        .unwrap()
        .contains("users with 0 rows"));
    assert_eq!(count(&pool, "SELECT count(*) FROM users").await, 2);
}

#[tokio::test]
async fn json_reports_preparation_failures_for_plan_and_dry_run() {
    let (temp, pool) = shop().await;
    sqlx::query("CREATE UNIQUE INDEX one_per_user ON orders(user_id)")
        .execute(&pool)
        .await
        .unwrap();
    for (config, options, reason) in [
        (
            "[[existing_parents]]\ntable='orders'\ncolumns=['user_id']",
            ["--include", "orders"],
            "Too few distinct",
        ),
        (
            "[scenarios.bad.rows]\norders=3\n[scenarios.bad.per_parent]\n'orders.user_id'=2",
            ["--scenario", "bad"],
            "Multiple row counts",
        ),
    ] {
        std::fs::write(temp.path().join("seedkit.toml"), config).unwrap();
        for command in [&["plan"][..], &["reset", "--dry-run"]] {
            let out = Command::new(env!("CARGO_BIN_EXE_seedkit"))
                .current_dir(temp.path())
                .args(command)
                .args([
                    "--db",
                    "sqlite://fixture.db",
                    "--format",
                    "json",
                    "--rows",
                    "3",
                ])
                .args(options)
                .output()
                .unwrap();
            assert_eq!(out.status.code(), Some(1));
            let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
            assert!(
                report["errors"][0].as_str().unwrap().contains(reason),
                "{report}"
            );
            assert_eq!(report["tables"], serde_json::json!([]));
        }
    }
}

#[tokio::test]
async fn postgres_dry_run_keeps_visible_counts_and_reports_each_blocker_once() {
    let Ok(url) = std::env::var("TEST_POSTGRES_URL") else {
        return;
    };
    let pool = sqlx::PgPool::connect(&url).await.unwrap();
    // The Docker test user can switch to a role that respects RLS.
    if !sqlx::query_scalar::<_, bool>("SELECT pg_has_role('pg_read_all_data','MEMBER')")
        .fetch_one(&pool)
        .await
        .unwrap()
    {
        return;
    }
    let ns = format!("sk_report_{}", std::process::id());
    sqlx::raw_sql(&format!(
        "CREATE SCHEMA {ns};
        CREATE TABLE {ns}.users(id INT PRIMARY KEY);
        CREATE TABLE {ns}.orders(user_id INT NOT NULL REFERENCES {ns}.users(id));
        INSERT INTO {ns}.users VALUES (1);
        INSERT INTO {ns}.orders VALUES (1);
        ALTER TABLE {ns}.orders ENABLE ROW LEVEL SECURITY;"
    ))
    .execute(&pool)
    .await
    .unwrap();
    let sep = if url.contains('?') { '&' } else { '?' };
    let reader = format!("{url}{sep}options=-c%20role%3Dpg_read_all_data");
    let restricted = server_reset(&reader, &["--schema", &ns, "--dry-run", "--format", "json"]);
    let outside = server_reset(
        &url,
        &[
            "--schema",
            &ns,
            "--include",
            "users",
            "--dry-run",
            "--format",
            "json",
        ],
    );
    sqlx::query(&format!("DROP SCHEMA {ns} CASCADE"))
        .execute(&pool)
        .await
        .unwrap();
    for (out, reason) in [(restricted, "row security"), (outside, "references users")] {
        assert_eq!(out.status.code(), Some(1));
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert_eq!(report["errors"].as_array().unwrap().len(), 1, "{report}");
        assert!(
            report["errors"][0].as_str().unwrap().contains(reason),
            "{report}"
        );
        assert_eq!(report["tables"][0]["delete_rows"], 1);
        if reason == "row security" {
            assert_eq!(report["tables"][1]["name"], "orders");
            assert!(report["tables"][1].get("delete_rows").is_none());
            assert!(report.get("total_delete_rows").is_none());
        }
    }
}
