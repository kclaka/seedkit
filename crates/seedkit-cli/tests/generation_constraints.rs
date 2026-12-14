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
        self.generate(&[&["--seed", "42"][..], args].concat())
    }

    fn generate(&self, args: &[&str]) -> Output {
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(self.dir.path())
            .args(["generate", "--db", "sqlite://fixture.db"])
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
async fn only_duplicate_inserts_suggest_previewing_a_reset() {
    let fixture = Fixture::new("CREATE TABLE users(email TEXT NOT NULL UNIQUE);", "").await;
    fixture.insert(&["--rows", "2"]);
    let out = fixture.generate(&["--locked", "-o", "direct"]);
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert_eq!(
        error.matches("UNIQUE constraint failed").count(),
        1,
        "{error}"
    );
    assert!(error.contains("seedkit reset --dry-run") && !error.contains("INSERT INTO"));
    assert_eq!(fixture.count("SELECT count(*) FROM users").await, 2);

    sqlx::query("CREATE TRIGGER deny BEFORE INSERT ON users BEGIN SELECT RAISE(ABORT, 'duplicate key'); END")
        .execute(&fixture.db).await.unwrap();
    let out = fixture.run(&["-o", "direct", "--rows", "1"]);
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(
        !out.status.success() && error.contains("duplicate key"),
        "{error}"
    );
    assert!(!error.contains("seedkit reset"));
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
            .count(
                "SELECT COUNT(DISTINCT prev_id) FROM nodes WHERE root_id IS NULL AND prev_id <> id"
            )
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

#[tokio::test]
async fn unique_references_pair_in_order_for_supported_and_unsupported_predicates() {
    for (predicate, count) in [("length(note)>0", 20), ("user_id IS NOT NULL", 200)] {
        let fixture = Fixture::new(
            &format!("CREATE TABLE users(id INTEGER PRIMARY KEY);
             CREATE TABLE profiles(user_id INTEGER NOT NULL REFERENCES users(id), note TEXT NOT NULL);
             CREATE UNIQUE INDEX once_per_user ON profiles(user_id) WHERE {predicate};"),
            "",
        ).await;
        fixture.insert(&["--rows", &count.to_string()]);
        assert_eq!(
            fixture
                .count("SELECT count(*) FROM profiles WHERE user_id=rowid")
                .await,
            count
        );
    }
}

#[tokio::test]
async fn unsupported_predicates_require_distinct_generated_and_existing_parents() {
    for existing in [false, true] {
        let fixture = Fixture::new(
            "CREATE TABLE users(id INTEGER PRIMARY KEY);
             CREATE TABLE profiles(user_id INTEGER NOT NULL REFERENCES users(id), note TEXT NOT NULL);
             CREATE UNIQUE INDEX one ON profiles(user_id) WHERE length(note)>0;
             INSERT INTO users VALUES(1);",
            if existing { "[[existing_parents]]\ntable='profiles'\ncolumns=['user_id']" } else { "" }
        ).await;
        fixture.refuses(
            &[
                "--include",
                "profiles",
                "--table-rows",
                "users=1,profiles=2",
            ],
            "distinct",
        );
    }
}

#[tokio::test]
async fn explicit_parent_ids_survive_exclusion() {
    let fixture = Fixture::new(
        "CREATE TABLE users(id INTEGER PRIMARY KEY);
         CREATE TABLE orders(user_id INTEGER NOT NULL REFERENCES users(id));
         INSERT INTO users VALUES(1),(2);",
        "[columns.'orders.user_id']\nvalues=[1,2]",
    )
    .await;
    fixture.insert(&["--exclude", "users", "--rows", "20"]);
    assert_eq!(
        fixture
            .count("SELECT count(*) FROM orders WHERE user_id IN (1,2)")
            .await,
        20
    );
    assert_eq!(
        fixture
            .count("SELECT count(DISTINCT user_id) FROM orders")
            .await,
        2
    );
}

#[tokio::test]
async fn deferred_overrides_stop_before_writing_an_invalid_insert() {
    for setting in ["values=[3]", "pattern='{row}'", "range=[1,3]"] {
        let fixture = Fixture::new(
            "CREATE TABLE categories(id INTEGER PRIMARY KEY, parent_id INT REFERENCES categories(id));",
            &format!("[columns.'categories.parent_id']\n{setting}"),
        ).await;
        fixture.refuses(
            &["--format", "sql", "--rows", "3"],
            "deferred foreign key categories.parent_id",
        );
    }
}

#[tokio::test]
async fn required_cycle_hint_names_the_invalid_column() {
    let fixture = Fixture::new(
        "CREATE TABLE a(id INTEGER PRIMARY KEY, b_id INT NOT NULL REFERENCES b(id));
         CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INT REFERENCES a(id));",
        "[graph]\nbreak_cycle_at=['a.b_id']",
    )
    .await;
    fixture.refuses(&["--rows", "2"], "break_cycle_at cannot defer a.b_id");
}

#[tokio::test]
async fn deferred_collisions_retry_then_leave_only_the_exhausted_key_null() {
    for parents in [1, 5] {
        let fixture = Fixture::new(
            "CREATE TABLE a(id INTEGER PRIMARY KEY, b_id INT REFERENCES b(id), bucket INT NOT NULL,
                other INT REFERENCES a(id), UNIQUE(b_id, bucket));
             CREATE TABLE b(id INTEGER PRIMARY KEY, a_id INT NOT NULL REFERENCES a(id));",
            "[graph]\nbreak_cycle_at=['a.b_id']\n[columns.'a.b_id']\nnull_rate=0\n[columns.'a.other']\nnull_rate=0\n[columns.'a.bucket']\nvalues=[1]",
        ).await;
        fixture.insert(&["--table-rows", &format!("a=5,b={parents}")]);
        assert_eq!(
            fixture.count("SELECT count(DISTINCT b_id) FROM a").await,
            parents
        );
        assert_eq!(fixture.count("SELECT count(other) FROM a").await, 5);
    }
}

#[tokio::test]
async fn string_comparisons_follow_database_collation() {
    let fixture = Fixture::new(
        "CREATE TABLE words(lo TEXT COLLATE NOCASE NOT NULL, hi TEXT NOT NULL, CHECK(lo < hi));",
        "[columns.'words.lo']\nvalues=['a']\n[columns.'words.hi']\nvalues=['B']",
    )
    .await;
    fixture.insert(&["--rows", "1"]);
    assert_eq!(
        fixture
            .count("SELECT count(*) FROM words WHERE lo < hi")
            .await,
        1
    );
}

#[tokio::test]
async fn old_locks_keep_null_draws_numeric_providers_and_deferred_order() {
    let fixture = Fixture::new(
        "CREATE TABLE nodes(id INTEGER PRIMARY KEY, parent_id INT REFERENCES nodes(id), next_id INT REFERENCES nodes(id),
         status INTEGER NOT NULL, role INTEGER NOT NULL, price INTEGER NOT NULL, score REAL NOT NULL);",
        "[columns.'nodes.parent_id']\nnull_rate=1\n[columns.'nodes.next_id']\nnull_rate=0.4",
    ).await;
    let fresh = fixture.run(&["--rows", "3", "--format", "sql"]);
    assert!(
        fresh.status.success(),
        "{}",
        String::from_utf8_lossy(&fresh.stderr)
    );
    let path = fixture.dir.path().join("seedkit.lock");
    let mut lock: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(lock["generator_version"], "constraints-v4");
    let replay = || {
        let out = fixture.generate(&["--from-lock", "--format", "sql"]);
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8(out.stdout).unwrap()
    };
    assert_eq!(replay().as_bytes(), fresh.stdout);
    // Captured from SeedKit 2.1.2 with seed 42. V1 predates generator_version.
    for (version, first_row, ids) in [
        (
            Some("fields-v2"),
            "'active', 'moderator', 342.06, 4.2",
            [1, 1, 3, 2, 2, 2],
        ),
        (
            None,
            "'suspended', 'editor', 405.9, 1.1",
            [3, 1, 2, 1, 1, 2],
        ),
    ] {
        if let Some(version) = version {
            lock["generator_version"] = version.into();
        } else {
            lock.as_object_mut().unwrap().remove("generator_version");
        }
        std::fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
        let output = replay();
        assert!(output.contains(first_row), "{output}");
        let updates: Vec<_> = output
            .lines()
            .filter(|line| line.starts_with("UPDATE"))
            .collect();
        assert_eq!(updates.len(), ids.len());
        for (i, id) in ids.iter().enumerate() {
            let key = if i < 3 { "parent_id" } else { "next_id" };
            assert_eq!(
                updates[i],
                format!(
                    r#"UPDATE "nodes" SET "{key}" = {id} WHERE "id" = {};"#,
                    i % 3 + 1
                )
            );
        }
        assert_eq!(replay(), output);
    }
}

#[tokio::test]
async fn unique_text_keys_scale_and_old_locks_keep_their_classifications() {
    let fixture = Fixture::new(
        "CREATE TABLE entries(id TEXT PRIMARY KEY NOT NULL, start_time TIME NOT NULL,
         profile JSON NOT NULL, due_date TEXT NOT NULL, work_email TEXT NOT NULL, score REAL NOT NULL);
         CREATE TABLE projects(name TEXT NOT NULL);", ""
    ).await;
    let fresh = fixture.run(&["--rows", "1", "--as-of", "2025-01-01", "--format", "json"]);
    assert!(fresh.status.success());
    let path = fixture.dir.path().join("seedkit.lock");
    let mut lock: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&path).unwrap()).unwrap();
    assert_eq!(lock["generator_version"], "semantics-v5");
    let replay = || {
        fixture
            .generate(&["--from-lock", "--format", "json"])
            .stdout
    };
    assert_eq!(replay(), fresh.stdout);

    // Captured with the 2.2.0 binary, including the old incompatible name rules.
    lock["generator_version"] = "constraints-v4".into();
    std::fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
    let legacy: serde_json::Value = serde_json::from_slice(&replay()).unwrap();
    assert_eq!(
        legacy,
        serde_json::json!({
            "entries": [{"id":"nihil", "start_time":"2025-02-22", "profile":"https://api.dicebear.com/7.x/avataaars/svg?seed=0",
                         "due_date":"non", "work_email":"ipsum", "score":4.8}],
            "projects": [{"name":"libero"}]
        })
    );
    fixture.insert(&["--rows", "500"]);
    assert_eq!(fixture.count("SELECT count(DISTINCT id) FROM entries WHERE json_valid(profile) AND time(start_time) = start_time").await, 500);
}

#[tokio::test]
async fn text_keys_honor_minimum_lengths_and_vary_across_seeds() {
    let fixture = Fixture::new(
        "CREATE TABLE keys(code TEXT PRIMARY KEY CHECK(length(code)>8),
        handle_key TEXT NOT NULL UNIQUE CHECK(length(handle_key)>20));",
        "",
    )
    .await;
    fixture.insert(&["--rows", "200"]);
    let again = fixture.generate(&["--seed", "43", "--rows", "200", "-o", "direct"]);
    assert!(
        again.status.success(),
        "{}",
        String::from_utf8_lossy(&again.stderr)
    );
    assert_eq!(
        fixture
            .count("SELECT count(*) FROM keys WHERE length(code)>8 AND length(handle_key)>20")
            .await,
        400
    );
}

#[tokio::test]
async fn composite_uniques_do_not_require_each_component_to_be_distinct() {
    let fixture = Fixture::new(
        "CREATE TABLE pairs(a TEXT NOT NULL, b TEXT NOT NULL, UNIQUE(a,b));",
        "",
    )
    .await;
    fixture.insert(&["--rows", "300"]);
    assert!(fixture.count("SELECT count(DISTINCT a) FROM pairs").await < 300);
}

#[tokio::test]
async fn timestamp_storage_keeps_expiration_and_birth_date_ranges() {
    let fixture = Fixture::new(
        "CREATE TABLE people(expires_at TIMESTAMP NOT NULL, birth_date TIMESTAMP NOT NULL);",
        "",
    )
    .await;
    fixture.insert(&["--rows", "200", "--as-of", "2025-01-01"]);
    assert_eq!(
        fixture
            .count(
                "SELECT count(*) FROM people WHERE date(expires_at) > '2025-01-01'
        AND date(birth_date) BETWEEN '1933-01-01' AND '2007-01-01'"
            )
            .await,
        200
    );
}

#[tokio::test]
async fn dates_clocks_timestamps_and_integer_flags_have_valid_values() {
    let fixture = Fixture::new(
        "CREATE TABLE events(due_date TEXT NOT NULL CHECK (date(due_date) IS NOT NULL),
        start_time TIME NOT NULL, end_time TIME NOT NULL, starts_at DATETIME NOT NULL,
        ends_at DATETIME NOT NULL, enabled INTEGER NOT NULL, deleted INTEGER NOT NULL,
        email_verified INTEGER NOT NULL, last_login_at TEXT NOT NULL);",
        "",
    )
    .await;
    fixture.insert(&["--rows", "200", "--as-of", "2025-01-01"]);
    assert_eq!(
        fixture
            .count(
                "SELECT count(*) FROM events WHERE date(due_date) = due_date
        AND time(start_time) = start_time AND time(end_time) = end_time AND start_time < end_time
        AND datetime(starts_at) < datetime(ends_at) AND length(starts_at) > 10
        AND datetime(last_login_at) IS NOT NULL AND enabled IN (0,1)
        AND deleted IN (0,1) AND email_verified IN (0,1)"
            )
            .await,
        200
    );
}

#[tokio::test]
async fn scoped_contacts_and_addresses_use_separate_streams() {
    let fixture = Fixture::new(
        "CREATE TABLE orders(customer_name TEXT NOT NULL, customer_email TEXT NOT NULL,
        author_name TEXT NOT NULL, author_email TEXT NOT NULL,
        shipping_city TEXT NOT NULL, shipping_zip TEXT NOT NULL,
        billing_city TEXT NOT NULL, billing_zip TEXT NOT NULL, state TEXT NOT NULL,
        payment_status TEXT NOT NULL CHECK(payment_status IN ('captured', 'pending')));",
        "",
    )
    .await;
    fixture.insert(&["--rows", "100"]);
    assert_eq!(
        fixture
            .count(
                "SELECT count(*) FROM orders WHERE
        instr(customer_email,lower(replace(customer_name,' ','.'))) = 1 AND
        instr(author_email,lower(replace(author_name,' ','.'))) = 1 AND
        length(shipping_zip) = 5 AND length(billing_zip) = 5 AND
        payment_status IN ('captured','pending')"
            )
            .await,
        100
    );
    assert!(
        fixture
            .count(
                "SELECT count(*) FROM orders WHERE shipping_city <> billing_city
        AND shipping_zip <> billing_zip AND customer_email <> author_email"
            )
            .await
            > 80
    );
}

#[tokio::test]
async fn tracker_labels_scale_and_keep_overrides_and_checks() {
    let fixture = Fixture::new(
        "CREATE TABLE projects(name TEXT NOT NULL UNIQUE);
         CREATE TABLE teams(display_name TEXT NOT NULL);
         CREATE TABLE user_roles(name TEXT NOT NULL UNIQUE);
         CREATE TABLE workspaces(name TEXT NOT NULL);
         CREATE TABLE tasks(title TEXT NOT NULL, status TEXT NOT NULL CHECK (status IN ('todo', 'done')));
         CREATE TABLE orders(state TEXT NOT NULL, payment_status TEXT NOT NULL);",
        "[columns.'workspaces.name']\npattern = 'Workspace {row}'"
    ).await;
    fixture.insert(&["--rows", "1000"]);
    assert_eq!(
        fixture
            .count("SELECT COUNT(DISTINCT name) FROM projects WHERE name GLOB '* * * [0-9]*'")
            .await,
        1000
    );
    assert_eq!(
        fixture
            .count("SELECT COUNT(DISTINCT name) FROM user_roles")
            .await,
        1000
    );
    assert_eq!(
        fixture
            .count(
                "SELECT COUNT(*) FROM tasks WHERE title LIKE '% %' AND status IN ('todo','done')"
            )
            .await,
        1000
    );
    assert_eq!(fixture.count("SELECT COUNT(*) FROM orders WHERE state IN ('pending','confirmed','shipped','delivered','cancelled') AND payment_status IN ('pending','paid','failed','refunded')").await,1000);
    assert_eq!(
        fixture
            .count("SELECT COUNT(*) FROM workspaces WHERE name LIKE 'Workspace %'")
            .await,
        1000
    );
    assert_eq!(
        fixture
            .count("SELECT COUNT(*) FROM teams WHERE display_name LIKE '% %'")
            .await,
        1000
    );
}

#[tokio::test]
async fn sqlite_integer_audit_times_use_ordered_unix_seconds() {
    let fixture = Fixture::new(
        "CREATE TABLE entries(created_at INTEGER NOT NULL, updated_at INTEGER NOT NULL, deleted_at INTEGER NOT NULL) STRICT;", ""
    ).await;
    fixture.insert(&["--rows", "100", "--as-of", "2025-01-01"]);
    assert_eq!(fixture.count("SELECT count(*) FROM entries WHERE created_at >= unixepoch('2024-01-01') AND created_at < updated_at AND updated_at < deleted_at").await,100);
}

#[tokio::test]
async fn email_uses_the_main_identity_unless_its_own_name_is_present() {
    let fixture = Fixture::new(
        "CREATE TABLE contacts(
        work_email TEXT NOT NULL, author_email TEXT NOT NULL, first_name TEXT NOT NULL,
        primary_email TEXT NOT NULL, email TEXT NOT NULL,
        last_name TEXT NOT NULL, author_name TEXT NOT NULL);",
        "",
    )
    .await;
    fixture.insert(&["--rows", "100"]);
    assert_eq!(
        fixture
            .count(
                "SELECT count(*) FROM contacts WHERE
        work_email <> primary_email AND email NOT IN (work_email, primary_email) AND
        instr(primary_email, lower(first_name || '.' || last_name))=1 AND
        instr(work_email, lower(first_name || '.' || last_name))=1 AND
        instr(author_email, lower(replace(author_name, ' ', '.')))=1"
            )
            .await,
        100
    );
}

#[tokio::test]
async fn middle_names_and_secondary_address_lines_are_independent() {
    let fixture = Fixture::new(
        "CREATE TABLE contacts(first_name TEXT NOT NULL, middle_name TEXT NOT NULL,
         last_name TEXT NOT NULL, line1 TEXT NOT NULL, line2 TEXT NOT NULL, street_address_2 TEXT NOT NULL);
         CREATE TABLE Addresses(line1 TEXT NOT NULL, line2 TEXT NOT NULL);
         CREATE TABLE user_addresses(line1 TEXT NOT NULL, line2 TEXT NOT NULL);
         CREATE TABLE orders(shipping_address_line_1 TEXT NOT NULL, shipping_address_line_2 TEXT NOT NULL);", ""
    ).await;
    fixture.insert(&["--rows", "200"]);
    assert!(
        fixture
            .count("SELECT count(*) FROM contacts WHERE middle_name <> first_name")
            .await
            > 180
    );
    assert_eq!(
        fixture
            .count("SELECT count(*) FROM contacts WHERE street_address_2 = line1")
            .await,
        0
    );
    for table in ["Addresses", "user_addresses", "contacts"] {
        assert_eq!(
            fixture
                .count(&format!(
                    "SELECT count(*) FROM {table} WHERE line2 <> line1
            AND (line2 LIKE 'Suite %' OR line2 LIKE 'Unit %' OR line2 LIKE 'Apt %')"
                ))
                .await,
            200
        );
    }
    assert_eq!(fixture.count("SELECT count(*) FROM orders WHERE shipping_address_line_1 = shipping_address_line_2").await,0);
}

#[tokio::test]
async fn unique_numeric_domains_match_the_storage_type() {
    let fixture=Fixture::new("CREATE TABLE items (quantity INTEGER NOT NULL UNIQUE CHECK(quantity >= 2.5), CONSTRAINT upper_q CHECK(quantity <= 5.5));","").await;
    fixture.insert(&["--rows", "3"]);
    assert_eq!(
        fixture
            .count("SELECT count(*) FROM items WHERE quantity IN (3,4,5)")
            .await,
        3
    );
    let small = Fixture::new(
        "CREATE TABLE coupons(code REAL NOT NULL UNIQUE);",
        "[columns.'coupons.code']\nvalues=[1.0e-12,2.0e-12]",
    )
    .await;
    small.insert(&["--rows", "2"]);
    assert_eq!(
        small
            .count("SELECT COUNT(DISTINCT code) FROM coupons")
            .await,
        2
    );
}
