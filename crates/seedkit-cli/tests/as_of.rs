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
    for args in [
        &["--as-of", "2023-02-29"][..],
        &["--as-of", "2024-02-29T13:45:00"],
        &["--as-of", "2024-02-29", "--from-lock"],
    ] {
        let out = run("generate", args);
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("--as-of"));
    }
}
