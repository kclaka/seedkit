use sqlx::{AnyConnection, Connection};
use std::{
    fs,
    path::Path,
    process::{Command, Output},
};

fn run(dir: &Path, url: &str, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .arg(args[0])
        .args(["--db", url])
        .args(&args[1..])
        .output()
        .unwrap()
}
fn success(out: Output) -> String {
    assert!(
        out.status.success(),
        "{}",
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8(out.stdout).unwrap()
}

async fn mixed_sources(url: &str, id_type: &str) {
    let dir = tempfile::tempdir().unwrap();
    sqlx::any::install_default_drivers();
    let mut conn = AnyConnection::connect(url).await.unwrap();
    for sql in [
        format!("CREATE TABLE ep_roles(id {id_type})"),
        "CREATE TABLE ep_users(old_role INTEGER NOT NULL, new_role INTEGER NOT NULL, FOREIGN KEY(old_role) REFERENCES ep_roles(id), FOREIGN KEY(new_role) REFERENCES ep_roles(id))".into(),
        "INSERT INTO ep_roles(id) VALUES (1),(2)".into(),
    ] { sqlx::query(&sql).execute(&mut conn).await.unwrap(); }
    fs::write(
        dir.path().join("seedkit.toml"),
        "[[existing_parents]]\ntable='ep_users'\ncolumns=['old_role']\n",
    )
    .unwrap();
    // Advance the serial sequence on PostgreSQL as inserting explicit keys does not.
    if url.starts_with("postgres") {
        sqlx::query("SELECT setval(pg_get_serial_sequence('ep_roles','id'), 2)")
            .execute(&mut conn)
            .await
            .unwrap();
    }
    success(run(
        dir.path(),
        url,
        &[
            "generate",
            "--include",
            "ep_users",
            "--rows",
            "4",
            "--output",
            "direct",
        ],
    ));
    let valid =
        sqlx::query("SELECT old_role FROM ep_users WHERE old_role IN (1,2) AND new_role > 2")
            .fetch_all(&mut conn)
            .await
            .unwrap()
            .len();
    sqlx::query("DROP TABLE ep_users")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("DROP TABLE ep_roles")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(valid, 4);
}

async fn existing_composite(url: &str) {
    let dir = tempfile::tempdir().unwrap();
    sqlx::any::install_default_drivers();
    let mut conn = AnyConnection::connect(url).await.unwrap();
    for ddl in [
        "CREATE TABLE ep_tags(region VARCHAR(30) NOT NULL, code VARCHAR(30) NOT NULL, UNIQUE(region,code))",
        "CREATE TABLE ep_links(region VARCHAR(30) NOT NULL, tag VARCHAR(30) NOT NULL, FOREIGN KEY(region,tag) REFERENCES ep_tags(region,code))",
    ] { sqlx::query(ddl).execute(&mut conn).await.unwrap(); }
    let insert = if url.starts_with("postgres") {
        "INSERT INTO ep_tags VALUES($1,$2)"
    } else {
        "INSERT INTO ep_tags VALUES(?,?)"
    };
    for (region, code) in [("north", "editor's choice"), ("south", r"team\lead")] {
        sqlx::query(insert)
            .bind(region)
            .bind(code)
            .execute(&mut conn)
            .await
            .unwrap();
    }
    fs::write(
        dir.path().join("seedkit.toml"),
        "[[existing_parents]]\ntable='ep_links'\ncolumns=['region','tag']\n",
    )
    .unwrap();
    success(run(
        dir.path(),
        url,
        &[
            "generate",
            "--include",
            "ep_links",
            "--rows",
            "4",
            "--output",
            "direct",
        ],
    ));
    let linked = sqlx::query("SELECT ep_links.tag FROM ep_links JOIN ep_tags ON ep_links.region=ep_tags.region AND ep_links.tag=ep_tags.code").fetch_all(&mut conn).await.unwrap();
    sqlx::query("DROP TABLE ep_links")
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("DROP TABLE ep_tags")
        .execute(&mut conn)
        .await
        .unwrap();
    assert_eq!(linked.len(), 4);
}

#[tokio::test]
async fn existing_ids_and_generated_ids_stay_separate_per_relationship() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("db").display());
    mixed_sources(&url, "INTEGER PRIMARY KEY").await;
}

#[tokio::test]
async fn postgres_existing_and_generated_parents() {
    if let Ok(url) = std::env::var("TEST_POSTGRES_URL") {
        mixed_sources(&url, "SERIAL PRIMARY KEY").await;
        existing_composite(&url).await;
    }
}

#[tokio::test]
async fn mysql_existing_and_generated_parents() {
    if let Ok(url) = std::env::var("TEST_MYSQL_URL") {
        mixed_sources(&url, "INTEGER AUTO_INCREMENT PRIMARY KEY").await;
        existing_composite(&url).await;
    }
}

#[tokio::test]
async fn composite_lookup_replays_and_checks_drift_before_writing() {
    let dir = tempfile::tempdir().unwrap();
    let p = dir.path();
    let url = format!("sqlite://{}?mode=rwc", p.join("db").display());
    let mut db = sqlx::SqliteConnection::connect(&url).await.unwrap();
    sqlx::raw_sql("CREATE TABLE roles(id INTEGER PRIMARY KEY, region TEXT, code TEXT, UNIQUE(region,code)); CREATE TABLE users(id INTEGER PRIMARY KEY, region TEXT NOT NULL, role TEXT NOT NULL, FOREIGN KEY(region,role) REFERENCES roles(region,code)); INSERT INTO roles VALUES (501,'north','editor'),(900,'south','viewer'),(901,NULL,'ignored')").execute(&mut db).await.unwrap();
    let config = p.join("seedkit.toml");
    fs::write(
        &config,
        "[[existing_parents]]\ntable='users'\ncolumns=['region','role']\n",
    )
    .unwrap();
    let args = [
        "generate",
        "--include",
        "users",
        "--rows",
        "6",
        "--seed",
        "4",
        "--format",
        "json",
    ];
    let json = success(run(p, &url, &args));
    let data: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert!(data.get("roles").is_none());
    for row in data["users"].as_array().unwrap() {
        assert!(matches!(
            (row["region"].as_str(), row["role"].as_str()),
            (Some("north"), Some("editor")) | (Some("south"), Some("viewer"))
        ));
    }
    let lock = p.join("seedkit.lock");
    assert!(!fs::read_to_string(&lock).unwrap().contains("editor"));
    fs::remove_file(config).unwrap();
    assert_eq!(
        success(run(
            p,
            &url,
            &["generate", "--from-lock", "--format", "json"]
        )),
        json
    );
    assert!(success(run(p, &url, &["preview", "--from-lock"])).contains("users (6 rows)"));
    success(run(
        p,
        &url,
        &["generate", "--from-lock", "--output", "direct"],
    ));
    let before = fs::read(&lock).unwrap();
    sqlx::query("INSERT INTO roles VALUES(101,'extra','role')")
        .execute(&mut db)
        .await
        .unwrap();
    let out = run(p, &url, &["generate", "--from-lock", "--output", "direct"]);
    assert!(
        !out.status.success() && String::from_utf8_lossy(&out.stderr).contains("keys have changed")
    );
    assert_eq!(fs::read(&lock).unwrap(), before);
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM users")
            .fetch_one(&mut db)
            .await
            .unwrap(),
        6
    );
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM roles")
            .fetch_one(&mut db)
            .await
            .unwrap(),
        4
    );
    sqlx::raw_sql("DELETE FROM users; DELETE FROM roles")
        .execute(&mut db)
        .await
        .unwrap();
    let fail = run(
        p,
        &url,
        &[
            "generate",
            "--from-lock",
            "--force",
            "--output",
            "result.sql",
        ],
    );
    assert!(
        !fail.status.success()
            && String::from_utf8_lossy(&fail.stderr).contains("No existing parent keys")
    );
    assert!(!p.join("result.sql").exists());
}
