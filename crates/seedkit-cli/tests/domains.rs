use serde_json::Value;
use sha2::{Digest, Sha256};
use std::{
    fs,
    process::{Command, Output},
};

fn run(dir: &tempfile::TempDir, dialect: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir.path())
        .env_remove("DATABASE_URL")
        .args(args)
        .args(["--schema-file", "schema.sql", "--dialect", dialect])
        .output()
        .unwrap()
}
fn ok(out: Output) -> Vec<u8> {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    out.stdout
}

#[test]
fn replay_byte_fixtures() {
    // V1–V5 captured with the v2.6.0 release. Hash the exported bytes, not
    // the lock itself, whose creation timestamp varies across runs.
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"),"CREATE TABLE users (id SERIAL PRIMARY KEY, first_name TEXT NOT NULL, last_name TEXT NOT NULL, email TEXT UNIQUE NOT NULL, created_at TIMESTAMP, quantity INTEGER NOT NULL, category TEXT, manager_id INTEGER REFERENCES users(id));").unwrap();
    fs::write(
        dir.path().join("seedkit.toml"),
        "[columns.\"users.category\"]\nvalues=[\"a\",\"b\",\"c\"]\nweights=[1,2,4]",
    )
    .unwrap();
    ok(run(
        &dir,
        "postgres",
        &[
            "generate",
            "--rows",
            "12",
            "--seed",
            "42",
            "--as-of",
            "2026-01-01",
        ],
    ));
    let path = dir.path().join("seedkit.lock");
    let mut lock: Value = serde_json::from_slice(&fs::read(&path).unwrap()).unwrap();
    let fields = (
        "0c3aaf16502ba064ee7a1c479cf004b7a44fee040a424e75ed4c8df08eb6ccd9",
        "fbb8a8b5e656f70a771f749d469cf71f7d1ac0f10ea3a91c178bb191031032ed",
    );
    let constraints = (
        "0f6651ff681fbbab7571a75aec708d198c12830b22d457ebaab07bfb6c8f9132",
        "65384c214e34a870abbe805bbdd9deeb5caadd9da30162a73f22e62553fcabbf",
    );
    for (version, (sql, json)) in [
        (
            "sequential-v1",
            (
                "67eaa6b277eb0a97ff68ebcb3869151baf87af5aa89a68ce3c65260dc67c4587",
                "7fe27884eeb30a627337519c1cd740adf03251c427ce0f3a5de4700a560f787e",
            ),
        ),
        ("fields-v2", fields),
        ("ratios-v3", fields),
        ("constraints-v4", constraints),
        ("semantics-v5", constraints),
        (
            "domains-v6",
            (
                "08d4f322df967dc8849a88692ca9ca78e3094f6ef035962862edadbaa5ccda3b",
                "cc9ec38852acab65db3b73ec7ef4dcfd4ec069635e28b68ed58da408570c2703",
            ),
        ),
    ] {
        lock["generator_version"] = version.into();
        fs::write(&path, serde_json::to_vec(&lock).unwrap()).unwrap();
        for (fmt, hash) in [("sql", sql), ("json", json)] {
            let bytes = ok(run(
                &dir,
                "postgres",
                &["generate", "--from-lock", "--format", fmt],
            ));
            assert_eq!(hex::encode(Sha256::digest(bytes)), hash, "{version} {fmt}");
        }
    }
}

#[test]
fn large_integer_keys_and_sampled_retries_remain_typed() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("schema.sql"),
        "CREATE TABLE coupons(code INTEGER NOT NULL UNIQUE);",
    )
    .unwrap();
    for dialect in ["postgres", "mysql"] {
        let bytes = ok(run(
            &dir,
            dialect,
            &[
                "generate", "--rows", "20000", "--seed", "42", "--format", "json",
            ],
        ));
        let data: Value = serde_json::from_slice(&bytes).unwrap();
        let keys: std::collections::HashSet<_> = data["coupons"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| r["code"].as_i64().unwrap())
            .collect();
        assert_eq!(keys.len(), 20000);
        assert_eq!(
            bytes,
            ok(run(
                &dir,
                dialect,
                &["generate", "--from-lock", "--format", "json"]
            ))
        );
    }
    fs::write(dir.path().join("data.json"),r#"[{"table_name":"coupons","row_count":100,"column_distributions":{"code":{"Numeric":{"min":1,"max":100,"mean":50,"stddev":15}}}}]"#).unwrap();
    let data: Value = serde_json::from_slice(&ok(run(
        &dir,
        "postgres",
        &[
            "generate",
            "--rows",
            "30",
            "--seed",
            "42",
            "--subset",
            "data.json",
            "--format",
            "json",
        ],
    )))
    .unwrap();
    assert!(data["coupons"]
        .as_array()
        .unwrap()
        .iter()
        .all(|r| (1..=100).contains(&r["code"].as_i64().unwrap())));
}

#[test]
fn inferred_numeric_roles_do_not_limit_unique_integer_keys() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"),
        "CREATE TABLE coupons(quantity INTEGER NOT NULL UNIQUE, rating INTEGER NOT NULL UNIQUE, age INTEGER NOT NULL UNIQUE, code MEDIUMINT NOT NULL UNIQUE);"
    ).unwrap();
    for count in [4, 20001] {
        let out = ok(run(
            &dir,
            "mysql",
            &[
                "generate",
                "--rows",
                &count.to_string(),
                "--seed",
                "42",
                "--format",
                "json",
            ],
        ));
        let json: Value = serde_json::from_slice(&out).unwrap();
        for column in ["quantity", "age", "rating", "code"] {
            let values = json["coupons"]
                .as_array()
                .unwrap()
                .iter()
                .map(|r| r[column].as_i64().unwrap())
                .collect::<std::collections::HashSet<_>>();
            assert_eq!(values.len(), count);
            if column == "code" {
                assert!(values.iter().all(|n| (-8_388_608..=8_388_607).contains(n)));
            }
            if column == "rating" && count <= 5 {
                assert!(values.iter().all(|n| (1..=5).contains(n)));
            }
        }
    }
}

#[test]
fn reject_empty_ranges_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    for (ty, range) in [("INTEGER", "1.2,1.8"), ("NUMERIC(5,2)", "1.001,1.004")] {
        fs::write(
            dir.path().join("schema.sql"),
            format!("CREATE TABLE items(qty {ty} NOT NULL);"),
        )
        .unwrap();
        fs::write(
            dir.path().join("seedkit.toml"),
            format!("[columns.'items.qty']\nrange=[{range}]"),
        )
        .unwrap();
        for cmd in ["plan", "generate"] {
            let result = run(&dir, "postgres", &[cmd, "--rows", "1"]);
            assert!(!result.status.success());
            assert!(
                String::from_utf8_lossy(&[result.stdout, result.stderr].concat())
                    .contains("items.qty")
            );
        }
    }
}

#[test]
fn v6_unique_sequences_are_keyed_by_column_and_stable_on_replay() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("schema.sql"),
        "CREATE TABLE tokens (
        first_code INTEGER NOT NULL UNIQUE, second_code INTEGER NOT NULL UNIQUE,
        first_label ENUM('a','b','c','d','e','f','g') NOT NULL UNIQUE,
        second_label ENUM('a','b','c','d','e','f','g') NOT NULL UNIQUE);",
    )
    .unwrap();
    fs::write(
        dir.path().join("seedkit.toml"),
        r#"
[columns."tokens.first_code"]
range = [1, 1000]
[columns."tokens.second_code"]
range = [1, 1000]
"#,
    )
    .unwrap();
    let bytes = ok(run(
        &dir,
        "mysql",
        &[
            "generate", "--rows", "7", "--seed", "42", "--format", "json",
        ],
    ));
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        json["tokens"][0],
        serde_json::json!({
            "first_code":168, "second_code":280, "first_label":"d", "second_label":"g"
        })
    );
    assert_eq!(
        bytes,
        ok(run(
            &dir,
            "mysql",
            &["generate", "--from-lock", "--format", "json"]
        ))
    );
}

#[test]
fn enum_collisions_stay_within_declared_labels() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(
        dir.path().join("schema.sql"),
        "CREATE TABLE codes(code ENUM('aa','bb','cc','dd','ee') NOT NULL UNIQUE);",
    )
    .unwrap();
    let data: Value = serde_json::from_slice(&ok(run(
        &dir,
        "mysql",
        &["generate", "--rows", "5", "--seed", "5", "--format", "json"],
    )))
    .unwrap();
    let mut labels: Vec<_> = data["codes"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["code"].as_str().unwrap())
        .collect();
    labels.sort();
    assert_eq!(labels, ["aa", "bb", "cc", "dd", "ee"]);
}

#[test]
fn cycles_without_primary_keys_need_an_export_that_preserves_the_relationship() {
    let dir = tempfile::tempdir().unwrap();
    fs::write(dir.path().join("schema.sql"),"CREATE TABLE cats(code INTEGER UNIQUE NOT NULL, parent_code INTEGER REFERENCES cats(code));").unwrap();
    for copy in [false, true] {
        let mut args = vec!["generate", "--rows", "20", "--seed", "42"];
        if copy {
            args.push("--copy");
        }
        let out = run(&dir, "postgres", &args);
        assert!(!out.status.success());
        assert!(
            String::from_utf8_lossy(&out.stderr).contains("primary key"),
            "{out:?}"
        );
    }
    let csv = String::from_utf8(ok(run(
        &dir,
        "postgres",
        &[
            "generate", "--rows", "20", "--seed", "42", "--format", "csv",
        ],
    )))
    .unwrap();
    let rows = csv
        .lines()
        .skip(2)
        .filter_map(|l| l.split_once(','))
        .collect::<Vec<_>>();
    assert!(rows.iter().any(|(_, parent)| !parent.is_empty()), "{csv}");
    assert!(
        rows.iter()
            .all(|(_, parent)| parent.is_empty() || rows.iter().any(|(id, _)| id == parent)),
        "{csv}"
    );
}

#[test]
fn mysql_unsigned_key_capacity_and_drift_respect_legacy_snapshots() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("schema.sql");
    fs::write(
        &path,
        "CREATE TABLE keys_t(code TINYINT UNSIGNED NOT NULL UNIQUE);",
    )
    .unwrap();
    let bytes = ok(run(
        &dir,
        "mysql",
        &[
            "generate", "--seed", "42", "--rows", "256", "--format", "json",
        ],
    ));
    let data: Value = serde_json::from_slice(&bytes).unwrap();
    let keys = data["keys_t"]
        .as_array()
        .unwrap()
        .iter()
        .map(|r| r["code"].as_i64().unwrap())
        .collect::<std::collections::BTreeSet<_>>();
    assert!(keys.into_iter().eq(0..=255));
    assert!(!run(&dir, "mysql", &["plan", "--rows", "257"])
        .status
        .success());
    fs::write(&path, "CREATE TABLE keys_t(code TINYINT NOT NULL UNIQUE);").unwrap();
    assert!(!run(&dir, "mysql", &["generate", "--from-lock"])
        .status
        .success());
    let lock = dir.path().join("seedkit.lock");
    let mut snapshot: Value = serde_json::from_slice(&fs::read(&lock).unwrap()).unwrap();
    snapshot["schema_snapshot"]["tables"]["keys_t"]["columns"]["code"]
        .as_object_mut()
        .unwrap()
        .remove("mysql_unsigned");
    fs::write(&lock, serde_json::to_vec(&snapshot).unwrap()).unwrap();
    ok(run(&dir, "mysql", &["check"]));
}
