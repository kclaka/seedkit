use serde_json::Value;
use std::{fs, process::Command};

#[test]
fn reference_time_is_utc_reproducible_and_replayed() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("schema.sql"),
        "CREATE TABLE events(id INTEGER PRIMARY KEY, name TEXT NOT NULL,
            created_at TIMESTAMP NOT NULL, updated_at TIMESTAMP NOT NULL);",
    )
    .unwrap();
    let run = |command, args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .arg(command)
            .args(["--schema-file", "schema.sql", "--dialect", "sqlite"])
            .args(args)
            .output()
            .unwrap()
    };
    let fresh = |time: &str| {
        let out = run(
            "generate",
            &[
                "--seed", "42", "--rows", "5", "--as-of", time, "--format", "json",
            ],
        );
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        out.stdout
    };
    let original = fresh("2024-02-29");
    assert_eq!(original, fresh("2024-02-28T19:00:00-05:00"));
    let lock = dir.path().join("seedkit.lock");
    let metadata: Value = serde_json::from_slice(&fs::read(&lock).unwrap()).unwrap();
    assert_eq!(metadata["base_time"], "2024-02-29T00:00:00");
    let config = dir.path().join("seedkit.toml");
    fs::write(
        &config,
        "[generate]\nrows=5\nseed=42\nas_of='2024-02-28T19:00:00-05:00'\n",
    )
    .unwrap();
    let before = fs::read(&lock).unwrap();
    let same = run("generate", &["--format", "json"]);
    assert_eq!(original, same.stdout);
    assert_eq!(fs::read(&lock).unwrap(), before);
    assert!(!String::from_utf8_lossy(&same.stderr).contains("Lock file written"));
    let next = fresh("2024-03-01T06:07:08.123Z");
    assert_ne!(original, next);
    let data = |bytes: &[u8]| serde_json::from_slice::<Value>(bytes).unwrap();
    assert_eq!(
        data(&original)["events"][0]["name"],
        data(&next)["events"][0]["name"]
    );
    let saved = fs::read(&lock).unwrap();
    assert_eq!(data(&saved)["base_time"], "2024-03-01T06:07:08.123");
    let preview = run(
        "preview",
        &["--as-of", "2024-02-29", "--seed", "42", "--limit", "1"],
    );
    assert!(preview.status.success());
    assert_eq!(saved, fs::read(&lock).unwrap());
    assert_eq!(
        run("generate", &["--from-lock", "--format", "json"]).stdout,
        next
    );
    fs::write(&config, "[generate]\nas_of='2023-02-29'").unwrap();
    let invalid = run("plan", &[]);
    assert!(!invalid.status.success());
    assert!(String::from_utf8_lossy(&invalid.stderr).contains("as_of"));
    for args in [
        &["--as-of", "2023-02-29"][..],
        &["--as-of", "0000-01-01"],
        &["--as-of", "+10000-1-1"],
        &["--as-of", "9999-12-31T23:59:59-01:00"],
        &["--as-of", "0001-01-01T00:00:00+02:00"],
        &["--as-of", "2024-02-29T13:45:00"],
        &["--as-of", "2024-02-29", "--from-lock"],
    ] {
        let out = run("generate", args);
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("--as-of"));
    }
}

#[test]
fn mysql_timestamp_bounds_apply_only_to_selected_generated_columns() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("schema.sql"),
        "CREATE TABLE events(created_at TIMESTAMP(6) NOT NULL);
         CREATE TABLE calendar(created_at DATETIME NOT NULL);
         CREATE TABLE people(birth_date TIMESTAMP(6) NOT NULL);
         CREATE TABLE birthdays(birth_date DATETIME NOT NULL);",
    )
    .unwrap();
    let run = |cmd: &str, table: &str, time: &str| {
        Command::new(env!("CARGO_BIN_EXE_seedkit"))
            .current_dir(dir.path())
            .arg(cmd)
            .args([
                "--schema-file",
                "schema.sql",
                "--dialect",
                "mysql",
                "--format",
                "json",
                "--seed",
                "42",
                "--rows",
                "1",
                "--include",
                table,
                "--as-of",
                time,
            ])
            .output()
            .unwrap()
    };
    for (time, ok) in [
        ("1970-01-01T00:00:00Z", false),
        ("1970-01-01T00:00:01Z", true),
        ("2038-01-19T04:14:07+01:00", true),
        ("2038-01-19T03:14:08Z", false),
        ("2040-01-01", false),
    ] {
        let out = run("plan", "events", time);
        assert_eq!(
            out.status.success(),
            ok,
            "{time}: {}",
            String::from_utf8_lossy(&out.stdout)
        );
        if !ok {
            let report: Value = serde_json::from_slice(&out.stdout).unwrap();
            assert!(report["errors"][0]
                .as_str()
                .unwrap()
                .contains("events.created_at"));
        }
    }
    // A valid reference time can still produce a date before the epoch.
    let out = run("generate", "events", "1970-01-01T00:00:01Z");
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("MySQL TIMESTAMP"));
    assert!(run("generate", "calendar", "2040-01-01").status.success());

    // Only one full day fits an adult birthday at this boundary.
    let out = run("generate", "people", "1988-01-02");
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    assert!(String::from_utf8_lossy(&out.stdout).contains("1970-01-02"));
    let out = run("generate", "people", "1988-01-01");
    assert!(String::from_utf8_lossy(&out.stderr).contains("No adult birth date"));
    assert!(run("generate", "birthdays", "1988-01-01").status.success());
}
