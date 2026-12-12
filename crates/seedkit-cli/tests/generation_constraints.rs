//! Exercise the full planner and both export and direct paths on small fixtures.
use std::process::{Command, Output};

struct Fixture {
    dir: tempfile::TempDir,
    db: sqlx::SqlitePool,
}

impl Fixture {
    async fn new(ddl: &str, config: &str) -> Self {
        let dir = tempfile::tempdir().unwrap();
        let db = sqlx::SqlitePool::connect_with(
            sqlx::sqlite::SqliteConnectOptions::new()
                .filename(dir.path().join("fixture.db"))
                .create_if_missing(true),
        )
        .await
        .unwrap();
        sqlx::raw_sql(ddl).execute(&db).await.unwrap();
        std::fs::write(dir.path().join("seedkit.toml"), config).unwrap();
        Self { dir, db }
    }

    fn run(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(self.dir.path())
            .args(["generate", "--db", "sqlite://fixture.db", "--seed", "42"])
            .args(args)
            .output()
            .unwrap()
    }

    fn insert(&self, args: &[&str]) {
        let out = self.run(&[args, &["-o", "direct"]].concat());
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    fn refuses(&self, args: &[&str], reason: &str) {
        let out = self.run(args);
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(!out.status.success() && error.contains(reason), "{error}");
        assert!(out.stdout.is_empty());
        assert!(!self.dir.path().join("seedkit.lock").exists());
    }

    async fn count(&self, sql: &str) -> i64 {
        sqlx::query_scalar(sql).fetch_one(&self.db).await.unwrap()
    }
}

#[tokio::test]
async fn excluded_keys_are_never_invented() {
    let fixture = Fixture::new(
        "CREATE TABLE users(id INTEGER PRIMARY KEY);
         CREATE TABLE orders(user_id INT NOT NULL REFERENCES users(id));
         CREATE TABLE notes(user_id INT REFERENCES users(id));",
        "",
    )
    .await;
    fixture.refuses(&["--exclude", "users"], "existing_parents");
    fixture.insert(&["--include", "notes", "--exclude", "users", "--rows", "3"]);
    assert_eq!(
        fixture
            .count("SELECT COUNT(*) FROM notes WHERE user_id IS NULL")
            .await,
        3
    );
}

#[tokio::test]
async fn mandatory_cycles_stop_before_export_even_when_deferrable() {
    for ddl in [
        "CREATE TABLE a(id INTEGER PRIMARY KEY, b_id INT NOT NULL REFERENCES b(id));
         CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INT NOT NULL REFERENCES a(id));",
        "CREATE TABLE a(id INTEGER PRIMARY KEY, parent INT NOT NULL REFERENCES a(id) DEFERRABLE INITIALLY DEFERRED);",
    ] {
        Fixture::new(ddl, "").await.refuses(&["--rows","2"], "cycle");
    }
}

#[tokio::test]
async fn deferred_foreign_keys_keep_unique_values_and_intentional_nulls() {
    let fixture = Fixture::new(
        "CREATE TABLE nodes(id INTEGER PRIMARY KEY, prev_id INT UNIQUE REFERENCES nodes(id), root_id INT REFERENCES nodes(id));",
        "[columns.'nodes.prev_id']\nnull_rate=0\n[columns.'nodes.root_id']\nnull_rate=1",
    ).await;
    fixture.insert(&["--rows", "10"]);
    assert_eq!(
        fixture
            .count("SELECT COUNT(DISTINCT prev_id) FROM nodes WHERE root_id IS NULL")
            .await,
        10
    );
}

#[tokio::test]
async fn partial_keys_allow_many_closed_sessions_for_one_parent() {
    for existing in [false, true] {
        let mut config = "[columns.'sessions.status']\nvalues=['closed']\n".to_owned();
        if existing {
            config.push_str("[[existing_parents]]\ntable='sessions'\ncolumns=['user_id']");
        }
        let fixture = Fixture::new(
            "CREATE TABLE users(id INTEGER PRIMARY KEY);
             CREATE TABLE sessions(user_id INTEGER NOT NULL REFERENCES users(id), status TEXT NOT NULL);
             CREATE UNIQUE INDEX one_open ON sessions(user_id) WHERE status='open';
             INSERT INTO users VALUES(41);", &config).await;
        fixture.insert(&[
            "--include",
            "sessions",
            "--table-rows",
            "users=1,sessions=3",
        ]);
        assert_eq!(
            fixture
                .count("SELECT COUNT(*) FROM sessions WHERE status='closed'")
                .await,
            3
        );
        assert_eq!(
            fixture
                .count("SELECT COUNT(DISTINCT user_id) FROM sessions")
                .await,
            1
        );
    }
}

#[tokio::test]
async fn partial_index_false_dominates_unknown() {
    let fixture = Fixture::new(
        "CREATE TABLE t(name TEXT NOT NULL, a INT, b INT NOT NULL);
         CREATE UNIQUE INDEX mine ON t(name) WHERE NOT (a=1 AND b=2);",
        "[columns.'t.name']\nvalues=['same']\n[columns.'t.a']\nnull_rate=1\n[columns.'t.b']\nvalues=[3]",
    ).await;
    fixture.refuses(&["--rows", "2"], "unique");
}

#[tokio::test]
async fn integer_storage_and_column_comparisons_are_respected() {
    let fixture = Fixture::new(
        "CREATE TABLE offers(id INTEGER PRIMARY KEY, lower_limit INTEGER NOT NULL, upper_limit INTEGER NOT NULL,
          price INTEGER NOT NULL, status INTEGER NOT NULL, CHECK(lower_limit < upper_limit)) STRICT;", "").await;
    fixture.insert(&["--rows", "100"]);
    assert_eq!(fixture.count("SELECT count(*) FROM offers WHERE lower_limit < upper_limit AND typeof(price)='integer' AND typeof(status)='integer'").await,100);
}

#[tokio::test]
async fn impossible_comparisons_name_the_check_before_output() {
    let fixture = Fixture::new(
        "CREATE TABLE offers(lo INT NOT NULL, hi INT NOT NULL, CHECK(lo < hi));",
        "[columns.'offers.lo']\nvalues=[2]\n[columns.'offers.hi']\nvalues=[1]",
    )
    .await;
    fixture.refuses(&["--rows", "1"], "lo < hi");
}
