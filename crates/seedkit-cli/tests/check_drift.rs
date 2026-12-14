use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use sqlx::SqlitePool;

fn seedkit(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(args)
        .args(["--db", "sqlite://fixture.db"])
        .output()
        .unwrap()
}

async fn recreate(dir: &Path, ddl: &str) {
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("fixture.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql(ddl).execute(&pool).await.unwrap();
    pool.close().await;
}

#[tokio::test]
async fn check_fails_whenever_lock_replay_would_refuse() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    recreate(
        dir,
        "CREATE TABLE notes (id INTEGER PRIMARY KEY, title VARCHAR(10) NOT NULL);",
    )
    .await;
    let generated = seedkit(dir, &["generate", "--rows", "2", "--seed", "1"]);
    assert!(generated.status.success());
    let clean = seedkit(dir, &["check"]);
    assert!(clean.status.success(), "unchanged schema has no drift");

    // Same normalized type, wider declared length.
    recreate(
        dir,
        "DROP TABLE notes; CREATE TABLE notes (id INTEGER PRIMARY KEY, title VARCHAR(20) NOT NULL);",
    )
    .await;
    let replay = seedkit(dir, &["generate", "--from-lock"]);
    assert!(
        !replay.status.success(),
        "replay rejects the changed schema"
    );

    assert!(
        String::from_utf8_lossy(&replay.stderr).contains("seedkit generate --from-lock --force")
    );
    let check = seedkit(dir, &["check"]);
    let report = String::from_utf8_lossy(&check.stdout);
    assert_eq!(check.status.code(), Some(1), "{report}");
    assert!(
        report.contains("notes.title: type_changed (VARCHAR(10) → VARCHAR(20))"),
        "{report}"
    );
}

#[tokio::test]
async fn check_reports_changed_check_constraints_even_ones_it_cannot_interpret() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let table = |age: &str, code: &str| {
        format!(
            "CREATE TABLE students (id INTEGER PRIMARY KEY, \
             age INT NOT NULL CHECK ({age}), code TEXT NOT NULL CHECK ({code}));"
        )
    };
    recreate(dir, &table("age BETWEEN 3 AND 6", "lower(code) = code")).await;
    assert!(seedkit(dir, &["generate", "--rows", "2", "--seed", "1"])
        .status
        .success());
    assert!(seedkit(dir, &["check"]).status.success());

    for (age, code, expected) in [
        (
            "age BETWEEN 3 AND 5",
            "lower(code) = code",
            "CHECK (age BETWEEN 3 AND 5)",
        ),
        // SeedKit can't generate for this one, but it still counts as drift.
        (
            "age BETWEEN 3 AND 6",
            "upper(code) = code",
            "CHECK (upper(code) = code)",
        ),
    ] {
        recreate(dir, &format!("DROP TABLE students; {}", table(age, code))).await;
        let check = seedkit(dir, &["check"]);
        let report = String::from_utf8_lossy(&check.stdout);
        assert_eq!(check.status.code(), Some(1), "{report}");
        assert!(report.contains(expected), "{report}");
    }
}

#[tokio::test]
async fn changing_an_expression_invalidates_check_and_replay() {
    let dir = tempfile::tempdir().unwrap();
    let table = |default, factor| {
        format!(
            "CREATE TABLE stock (id INTEGER PRIMARY KEY, qty INT DEFAULT {default},
         total INT GENERATED ALWAYS AS (qty * {factor}) STORED)"
        )
    };
    recreate(dir.path(), &table(1, 2)).await;
    assert!(seedkit(dir.path(), &["generate", "--rows", "1"])
        .status
        .success());
    assert!(seedkit(dir.path(), &["check"]).status.success());
    for (default, factor, expected) in [
        (3, 2, "stock.qty: default_changed"),
        (1, 4, "stock.total: generated_changed"),
    ] {
        recreate(
            dir.path(),
            &format!("DROP TABLE stock; {}", table(default, factor)),
        )
        .await;
        let out = seedkit(dir.path(), &["check"]);
        let report = String::from_utf8_lossy(&out.stdout);
        assert!(
            !out.status.success() && report.contains(expected),
            "{report}"
        );
        assert!(!seedkit(dir.path(), &["generate", "--from-lock"])
            .status
            .success());
    }
}

#[tokio::test]
async fn versioned_locks_compare_missing_fingerprints_and_upgrade_legacy_snapshots() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let path = dir.join("seedkit.lock");
    recreate(
        dir,
        "CREATE TABLE items (id INTEGER PRIMARY KEY, code TEXT DEFAULT 'secret-value');",
    )
    .await;
    assert!(seedkit(dir, &["generate", "--rows", "1"]).status.success());
    let read = || serde_json::from_slice::<serde_json::Value>(&fs::read(&path).unwrap()).unwrap();
    let mut lock = read();
    assert_eq!(lock["lock_version"], 1);
    assert!(!lock.to_string().contains("secret-value"));
    let code = &mut lock["schema_snapshot"]["tables"]["items"]["columns"]["code"];
    code.as_object_mut()
        .unwrap()
        .remove("expression_hash")
        .unwrap();
    fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
    // Even with no fingerprints left, this is a versioned snapshot.
    assert!(!seedkit(dir, &["check"]).status.success());
    assert!(!seedkit(dir, &["generate", "--from-lock"]).status.success());
    lock.as_object_mut().unwrap().remove("lock_version");
    fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
    assert!(seedkit(dir, &["check"]).status.success());
    assert!(seedkit(dir, &["generate", "--from-lock"]).status.success());
    let upgraded = read();
    assert_eq!(upgraded["lock_version"], 1);
    assert_eq!(upgraded["schema_hash"], lock["schema_hash"]);
    assert!(
        upgraded["schema_snapshot"]["tables"]["items"]["columns"]["code"]["expression_hash"]
            .is_string()
    );
}

#[tokio::test]
async fn sqlite_tracks_generated_expressions_despite_unsupported_table_syntax() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let ddl = |factor| {
        format!(
            "CREATE TABLE items (
        id INTEGER PRIMARY KEY, code TEXT UNIQUE ON CONFLICT REPLACE,
        qty INT, label TEXT AS (printf('x, ( %s )', code)),
        total INT GENERATED ALWAYS AS (coalesce(qty, 0) * {factor}) STORED
    )"
        )
    };
    recreate(dir, &ddl(2)).await;
    assert!(seedkit(dir, &["generate", "--rows", "1"]).status.success());
    assert!(seedkit(dir, &["check"]).status.success());
    recreate(dir, &format!("DROP TABLE items; {}", ddl(3))).await;
    let check = seedkit(dir, &["check"]);
    let report = String::from_utf8_lossy(&check.stdout);
    assert!(
        report.contains("items.total: generated_changed"),
        "{report}"
    );
    assert!(!report.contains("items.label"));
    assert!(!seedkit(dir, &["generate", "--from-lock"]).status.success());
}
