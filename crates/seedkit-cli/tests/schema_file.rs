use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use seedkit_core::{generate::random::GeneratorVersion, lock};
use sqlx::SqlitePool;

const SCHEMA: &str = "CREATE TABLE users (id INTEGER PRIMARY KEY, email TEXT NOT NULL UNIQUE);
CREATE TABLE orders (
    id INTEGER PRIMARY KEY,
    user_id INTEGER NOT NULL REFERENCES users(id),
    status TEXT NOT NULL CHECK (status IN ('new', 'paid'))
);
";

/// Runs with no database configured anywhere.
fn seedkit(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(args)
        .env_remove("DATABASE_URL")
        .output()
        .unwrap()
}

fn ok(out: Output) -> String {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

const FILE: [&str; 4] = ["--schema-file", "schema.sql", "--dialect", "sqlite"];

#[cfg(unix)]
#[test]
fn exports_follow_umask_and_preserve_existing_modes() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"), SCHEMA).unwrap();
    let export = |mask: &str, path: &str| {
        // Change only the child process's mask, never the test runner's.
        ok(Command::new("sh")
            .current_dir(dir.path())
            .env_remove("DATABASE_URL")
            .args(["-c", r#"umask "$1" && shift && exec "$@""#, "sh", mask])
            .arg(env!("CARGO_BIN_EXE_seedkit"))
            .arg("generate")
            .args(FILE)
            .args(["--rows", "2", "--output", path])
            .output()
            .unwrap());
        fs::metadata(dir.path().join(path))
            .unwrap()
            .permissions()
            .mode()
            & 0o777
    };
    assert_eq!(export("022", "seed.sql"), 0o644);
    assert_eq!(export("027", "team.csv"), 0o640);
    assert_eq!(export("077", "private.json"), 0o600);
    assert_eq!(export("022", "private.json"), 0o600);
    assert_eq!(export("077", "team.csv"), 0o640);
}

#[test]
fn the_first_explicit_sequence_default_is_drift_even_if_the_hash_is_unchanged() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let path = dir.join("schema.sql");
    fs::write(
        &path,
        "CREATE TABLE users (id SERIAL PRIMARY KEY, username text);",
    )
    .unwrap();
    let file = ["--schema-file", "schema.sql", "--dialect", "postgres"];
    ok(seedkit(
        dir,
        &[&["generate", "--rows", "1"][..], &file].concat(),
    ));
    let before = fs::read_to_string(dir.join("seedkit.lock")).unwrap();
    assert!(!before.contains("expression_hash"));
    fs::write(&path, "CREATE TABLE users (id INTEGER NOT NULL DEFAULT nextval('other_seq') PRIMARY KEY, username text);").unwrap();
    let result = seedkit(dir, &[&["check"][..], &file].concat());
    assert!(!result.status.success());
    assert!(String::from_utf8_lossy(&result.stdout).contains("users.id: default_changed"));
    let replay = seedkit(dir, &[&["generate", "--from-lock"][..], &file].concat());
    assert!(!replay.status.success());
    assert!(String::from_utf8_lossy(&replay.stderr).contains("users.id: default_changed"));
}

#[test]
fn pg_dump_selects_the_schema_resolves_external_enums_and_omits_sequence_columns() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::write(
        dir.join("dump.sql"),
        r#"
        CREATE TYPE public.kind AS ENUM ('external');
        CREATE TYPE app.kind AS ENUM ('local');
        CREATE TYPE "Other"."Kind" AS ENUM ('quoted');
        CREATE TABLE app.t (
            id bigint NOT NULL, seq integer DEFAULT nextval('s'::regclass),
            local_kind kind NOT NULL, public_kind public.kind NOT NULL,
            quoted "Other"."Kind" NOT NULL, label text DEFAULT 'nextval('
        );
        ALTER TABLE app.t ALTER COLUMN id ADD GENERATED ALWAYS AS IDENTITY (
            SEQUENCE NAME app.t_id_seq
            START WITH 1 INCREMENT BY 1 NO MINVALUE NO MAXVALUE CACHE 1
        );
        ALTER TABLE ONLY app.t ADD CONSTRAINT t_pkey PRIMARY KEY (id);
        CREATE TABLE logs.ignored(id integer);
    "#,
    )
    .unwrap();
    let file = [
        "generate",
        "--schema-file",
        "dump.sql",
        "--dialect",
        "postgres",
    ];
    let missing = seedkit(dir, &file);
    let error = String::from_utf8_lossy(&missing.stderr);
    assert!(!missing.status.success());
    assert!(
        error.contains("app, logs") && error.contains("--schema app"),
        "{error}"
    );
    // Seed 38 used to draw NULL for seq, suppressing its PostgreSQL default.
    let args = [
        &file[..],
        &["--schema", "app", "--rows", "1", "--seed", "38"],
    ]
    .concat();
    let sql = ok(seedkit(dir, &args));
    assert!(
        sql.contains(r#"INSERT INTO "app"."t" ("local_kind", "public_kind", "quoted", "label")"#),
        "{sql}"
    );
    assert!(sql.contains("'local', 'external', 'quoted'"), "{sql}");

    let path = dir.join("seedkit.lock");
    let mut lock = lock::read_lock_file(&path).unwrap();
    assert_eq!(lock.generator_version, GeneratorVersion::SemanticsV5);
    lock.generator_version = GeneratorVersion::FieldsV2;
    lock::write_lock_file(&lock, &path).unwrap();
    let replay = ok(seedkit(
        dir,
        &[&file[..], &["--schema", "app", "--from-lock"]].concat(),
    ));
    assert!(
        replay.contains("(NULL, 'local', 'external', 'quoted', 'adipisci')"),
        "{replay}"
    );
}

#[tokio::test]
async fn generates_from_a_schema_file_without_a_database() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::write(dir.join("schema.sql"), SCHEMA).unwrap();

    let mut args = vec![
        "generate", "--rows", "6", "--seed", "3", "--output", "seed.sql",
    ];
    args.extend(FILE);
    ok(seedkit(dir, &args));

    // The export loads into a database created from the same file.
    let pool = SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(dir.join("fresh.db"))
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql(SCHEMA).execute(&pool).await.unwrap();
    sqlx::raw_sql(&fs::read_to_string(dir.join("seed.sql")).unwrap())
        .execute(&pool)
        .await
        .unwrap();
    let joined: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM orders o JOIN users u ON u.id = o.user_id WHERE o.status IN ('new', 'paid')",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(joined, 6);

    // Lock replay and drift checks work against the file too.
    let first = fs::read_to_string(dir.join("seed.sql")).unwrap();
    let mut replay = vec!["generate", "--from-lock", "--output", "again.sql"];
    replay.extend(FILE);
    ok(seedkit(dir, &replay));
    assert_eq!(fs::read_to_string(dir.join("again.sql")).unwrap(), first);
    let mut check = vec!["check"];
    check.extend(FILE);
    ok(seedkit(dir, &check));
    fs::write(
        dir.join("schema.sql"),
        SCHEMA.replace("email TEXT", "email TEXT, name TEXT"),
    )
    .unwrap();
    let drift = seedkit(dir, &check);
    assert_eq!(drift.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&drift.stdout).contains("users.name"));
}

#[tokio::test]
async fn introspect_and_graph_read_schema_files() {
    let temp = tempfile::tempdir().unwrap();
    fs::write(temp.path().join("schema.sql"), SCHEMA).unwrap();
    let mut introspect = vec!["introspect"];
    introspect.extend(FILE);
    let table = ok(seedkit(temp.path(), &introspect));
    assert!(
        table.contains("orders") && table.contains("→ users"),
        "{table}"
    );
    let mut graph = vec!["graph"];
    graph.extend(FILE);
    assert!(ok(seedkit(temp.path(), &graph)).contains("orders -->|user_id| users"));
}

#[tokio::test]
async fn commands_that_need_a_database_say_so() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    fs::write(dir.join("schema.sql"), SCHEMA).unwrap();
    for command in [
        vec!["generate", "--output", "direct"],
        vec!["reset", "--yes"],
    ] {
        let mut args = command.clone();
        args.extend(FILE);
        let out = seedkit(dir, &args);
        assert!(!out.status.success(), "{command:?}");
        let message = String::from_utf8_lossy(&out.stderr);
        assert!(
            message.contains("--schema-file") && message.contains("database"),
            "{message}"
        );
    }
    let out = seedkit(dir, &["generate", "--schema-file", "schema.sql"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("--dialect"));
}

#[test]
fn unchanged_native_roles_keep_simple_locks_and_introspection_can_show_replay() {
    let temp = tempfile::tempdir().unwrap();
    let dir = temp.path();
    let path = dir.join("schema.sql");
    let lock = dir.join("seedkit.lock");
    let generate = || {
        ok(seedkit(
            dir,
            &[&["generate", "--rows", "4", "--seed", "42"][..], &FILE].concat(),
        ))
    };
    fs::write(&path, "CREATE TABLE users(email TEXT, created_at TIMESTAMP, id UUID PRIMARY KEY, event_date DATE, metadata JSON);").unwrap();
    generate();
    let read = || serde_json::from_slice::<serde_json::Value>(&fs::read(&lock).unwrap()).unwrap();
    assert_eq!(read()["generator_version"], "fields-v2");

    fs::write(&path, "CREATE TABLE users(profile JSON, detail TEXT);").unwrap();
    fs::write(
        dir.join("seedkit.toml"),
        "[columns.'users.detail']\nsemantic='Phone'",
    )
    .unwrap();
    generate();
    let mut old = read();
    assert_eq!(old["generator_version"], "semantics-v5");
    old["generator_version"] = "fields-v2".into();
    fs::write(&lock, serde_json::to_vec(&old).unwrap()).unwrap();
    let inspect = |opts: &[&str]| ok(seedkit(dir, &[&["introspect"][..], &FILE, opts].concat()));
    assert!(inspect(&[]).contains("JsonData"));
    let replay = inspect(&["--from-lock"]);
    assert!(
        replay.contains("AvatarUrl") && replay.contains("Phone"),
        "{replay}"
    );
    assert_eq!(read(), old);
}
