use serde_json::Value;
use sqlx::Connection;
use std::{
    collections::BTreeMap,
    fs,
    path::Path,
    process::{Command, Output},
};

const CONFIG: &str = r#"
[scenarios.workspace.rows]
workspaces=2
[scenarios.workspace.per_parent]
"members.workspace_id"=3
"projects.workspace_id"=2
"tasks.project_id"=5
[scenarios.workspace.scope."tasks.assignee_id"]
via="project_id"
parent_scope="workspace_id"
target_scope="workspace_id"
[scenarios.empty.rows]
workspaces=0
[scenarios.empty.per_parent]
"projects.workspace_id"=4
"#;

fn run(path: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(path)
        .arg(args[0])
        .args(["--db", "sqlite://db"])
        .args(&args[1..])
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
async fn setup(path: &Path) -> sqlx::SqliteConnection {
    let url = format!("sqlite://{}?mode=rwc", path.join("db").display());
    let mut db = sqlx::SqliteConnection::connect(&url).await.unwrap();
    sqlx::raw_sql("CREATE TABLE workspaces(id INTEGER PRIMARY KEY);
        CREATE TABLE members(id INTEGER PRIMARY KEY,workspace_id INTEGER NOT NULL REFERENCES workspaces(id));
        CREATE TABLE projects(id INTEGER PRIMARY KEY,workspace_id INTEGER NOT NULL REFERENCES workspaces(id));
        CREATE TABLE tasks(id INTEGER PRIMARY KEY,project_id INTEGER NOT NULL REFERENCES projects(id),assignee_id INTEGER NOT NULL REFERENCES members(id));").execute(&mut db).await.unwrap();
    fs::write(path.join("seedkit.toml"), CONFIG).unwrap();
    db
}
fn groups(data: &Value, table: &str, key: &str) -> BTreeMap<i64, usize> {
    let mut counts = BTreeMap::new();
    for row in data[table].as_array().unwrap() {
        *counts.entry(row[key].as_i64().unwrap()).or_default() += 1;
    }
    counts
}

#[tokio::test]
async fn nested_counts_scoped_assignments_and_lock_replay_work_on_append() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path();
    let mut db = setup(p).await;
    sqlx::raw_sql("INSERT INTO workspaces VALUES(100); INSERT INTO members VALUES(20,100); INSERT INTO projects VALUES(90,100);").execute(&mut db).await.unwrap();
    let preview = ok(run(
        p,
        &[
            "preview",
            "--scenario",
            "workspace",
            "--seed",
            "2",
            "--limit",
            "1",
        ],
    ));
    assert!(preview.contains("tasks (20 rows)"));
    assert!(!p.join("seedkit.lock").exists());
    let out = ok(run(
        p,
        &[
            "generate",
            "--scenario",
            "workspace",
            "--seed",
            "2",
            "--format",
            "json",
        ],
    ));
    let data: Value = serde_json::from_str(&out).unwrap();
    assert_eq!(
        groups(&data, "members", "workspace_id"),
        BTreeMap::from([(1, 3), (2, 3)])
    );
    assert_eq!(
        groups(&data, "projects", "workspace_id"),
        BTreeMap::from([(1, 2), (2, 2)])
    );
    assert_eq!(
        groups(&data, "tasks", "project_id"),
        BTreeMap::from([(1, 5), (2, 5), (3, 5), (4, 5)])
    );
    fs::remove_file(p.join("seedkit.toml")).unwrap();
    assert_eq!(
        ok(run(p, &["generate", "--from-lock", "--format", "json"])),
        out
    );
    ok(run(p, &["generate", "--from-lock", "--output", "direct"]));
    let linked:i64=sqlx::query_scalar("SELECT COUNT(*) FROM tasks t JOIN projects p ON p.id=t.project_id JOIN members m ON m.id=t.assignee_id WHERE p.workspace_id=m.workspace_id AND p.workspace_id>100").fetch_one(&mut db).await.unwrap();
    assert_eq!(linked, 20);
}

#[tokio::test]
async fn scenario_scopes_can_use_existing_workspaces() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path();
    let mut db = setup(p).await;
    sqlx::query("INSERT INTO workspaces VALUES(501),(900)")
        .execute(&mut db)
        .await
        .unwrap();
    let cfg = r#"
[[existing_parents]]
table = "members"
columns = ["workspace_id"]
[[existing_parents]]
table = "projects"
columns = ["workspace_id"]
[scenarios.existing.rows]
members = 4
projects = 6
[scenarios.existing.per_parent]
"tasks.project_id" = 3
[scenarios.existing.scope."tasks.assignee_id"]
via = "project_id"
parent_scope = "workspace_id"
target_scope = "workspace_id"
"#;
    fs::write(p.join("seedkit.toml"), cfg).unwrap();
    ok(run(
        p,
        &[
            "generate",
            "--scenario",
            "existing",
            "--include",
            "tasks",
            "--seed",
            "11",
            "--output",
            "direct",
        ],
    ));
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM workspaces")
            .fetch_one(&mut db)
            .await
            .unwrap(),
        2
    );
    assert_eq!(sqlx::query_scalar::<_,i64>("SELECT COUNT(*) FROM tasks t JOIN projects p ON p.id=t.project_id JOIN members m ON m.id=t.assignee_id WHERE p.workspace_id=m.workspace_id AND m.workspace_id IN (501,900)").fetch_one(&mut db).await.unwrap(),18);
}

#[tokio::test]
async fn empty_and_invalid_scenarios_are_checked_before_output() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path();
    let mut db = setup(p).await;
    let empty = ok(run(
        p,
        &[
            "generate",
            "--scenario",
            "empty",
            "--include",
            "projects",
            "--format",
            "json",
        ],
    ));
    let json: Value = serde_json::from_str(&empty).unwrap();
    assert_eq!(json["projects"].as_array().unwrap().len(), 0);
    let lock = fs::read(p.join("seedkit.lock")).unwrap();
    for (cfg, name, expected) in [
        (CONFIG.to_string(), "missing", "Unknown scenario"),
        (
            CONFIG.replace("\"members.workspace_id\"=3", "\"members.workspace_id\"=0"),
            "workspace",
            "No same-scope parent",
        ),
        (
            CONFIG.replace(
                "target_scope=\"workspace_id\"",
                "target_scope=\"unrelated\"",
            ),
            "workspace",
            "single-column foreign key",
        ),
    ] {
        fs::write(p.join("seedkit.toml"), cfg).unwrap();
        let out = run(p, &["generate", "--scenario", name, "--output", "direct"]);
        assert!(
            !out.status.success() && String::from_utf8_lossy(&out.stderr).contains(expected),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert_eq!(fs::read(p.join("seedkit.lock")).unwrap(), lock);
    }
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM workspaces")
            .fetch_one(&mut db)
            .await
            .unwrap(),
        0
    );
}
