use std::fs;
use std::path::Path;
use std::process::{Command, Output};

use serde_json::Value;

fn run(dir: &Path, args: &[&str]) -> Output {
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

fn project() -> Option<tempfile::TempDir> {
    let dir = tempfile::tempdir_in(std::env::var_os("TEST_DRIZZLE_DIR")?).unwrap();
    for (name, text) in [
        (
            "package.json",
            include_str!("../../../examples/drizzle/package.json"),
        ),
        (
            "drizzle.config.ts",
            include_str!("../../../examples/drizzle/drizzle.config.ts"),
        ),
        (
            "schema.ts",
            include_str!("../../../examples/drizzle/schema.ts"),
        ),
    ] {
        fs::write(dir.path().join(name), text).unwrap();
    }
    Some(dir)
}

// Create the test database with Drizzle Kit's CLI, independent of SeedKit's adapter.
fn export(dir: &Path) -> String {
    let output = ok(Command::new("node")
        .arg("../node_modules/drizzle-kit/bin.cjs")
        .arg("export")
        .current_dir(dir)
        .output()
        .unwrap());
    // Drizzle Kit reports the schema filenames before the SQL on MySQL.
    output[output.find("CREATE TABLE").expect("Drizzle DDL")..].to_owned()
}

#[test]
fn rejects_conflicting_project_sources() {
    let tmp = tempfile::tempdir().unwrap();
    for args in [
        [
            "introspect",
            "--from",
            "drizzle",
            "--prisma-schema",
            "schema.prisma",
        ],
        [
            "introspect",
            "--from",
            "prisma",
            "--drizzle-config",
            "db.ts",
        ],
    ] {
        let out = run(tmp.path(), &args);
        assert!(!out.status.success());
        assert!(String::from_utf8_lossy(&out.stderr).contains("requires --from"));
    }
}

#[tokio::test]
async fn drizzle_starter_seed_and_replay_protect_application_links() {
    let Some(tmp) = project() else { return };
    let dir = tmp.path();
    let config = dir.join("seedkit.toml");
    let pkg = dir.join("package.json");
    let original = fs::read(&pkg).unwrap();
    let preview = ok(run(dir, &["init", "--dry-run"]));
    assert!(preview.contains("articles.comments") && preview.contains("comments · 18 rows"));
    assert_eq!(fs::read(&pkg).unwrap(), original);
    assert!(!config.exists());
    ok(run(dir, &["init", "--yes"]));
    assert!(ok(run(dir, &["init", "--yes"])).contains("No changes needed"));
    let package: Value = serde_json::from_slice(&fs::read(&pkg).unwrap()).unwrap();
    assert_eq!(package["scripts"]["db:seed"], "seedkit seed");
    let mut toml = fs::read_to_string(&config).unwrap();
    toml.push_str("\n[fixtures.demo.pin]\nemail = 'owner@example.com'\nrole = 'owner'\n");
    fs::write(config, toml).unwrap();
    let plan: Value = serde_json::from_str(&ok(run(dir, &["plan", "--format", "json"]))).unwrap();
    assert_eq!(plan["total_rows"], 30);
    assert_eq!(
        plan["tables"][1]["dependencies"][0]["columns"][0],
        "author_id"
    );
    assert!(ok(run(dir, &["introspect"])).contains("--root users --rows 2 --with articles=3"));
    ok(run(dir, &["preview"]));
    let db = dir.join("local.db");
    let lock = dir.join("seedkit.lock");
    assert!(!db.exists() && !lock.exists());
    let live = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&db)
            .create_if_missing(true),
    )
    .await
    .unwrap();
    let ddl = export(dir);
    sqlx::raw_sql(&format!("{ddl}\nCREATE TABLE __drizzle_migrations(id INTEGER PRIMARY KEY); INSERT INTO __drizzle_migrations VALUES (71);")).execute(&live).await.unwrap();
    ok(run(dir, &["seed"]));
    let original = fs::read(&lock).unwrap();
    ok(run(dir, &["check"]));
    ok(run(dir, &["generate", "--output", "named.sql"]));
    assert_eq!(fs::read(&lock).unwrap(), original);
    ok(run(
        dir,
        &["generate", "--locked", "--output", "replay.sql"],
    ));
    assert_eq!(
        fs::read(dir.join("named.sql")).unwrap(),
        fs::read(dir.join("replay.sql")).unwrap()
    );
    let dry: Value = serde_json::from_str(&ok(run(
        dir,
        &["reset", "--locked", "--dry-run", "--format", "json"],
    )))
    .unwrap();
    assert_eq!(dry["total_delete_rows"], 30);
    assert_eq!(dry["preserved_tables"][0], "__drizzle_migrations");
    ok(run(dir, &["reset", "--locked", "--yes"]));
    let blocked = run(dir, &["reset", "--root", "users", "--yes"]);
    assert!(
        !blocked.status.success() && String::from_utf8_lossy(&blocked.stderr).contains("articles")
    );
    let counts:(i64,i64,i64) = sqlx::query_as("SELECT
      (SELECT COUNT(*) FROM comments c JOIN articles a ON c.post_id=a.id JOIN accounts u ON a.author_id=u.id),
      (SELECT COUNT(*) FROM accounts WHERE login='owner@example.com' AND role='owner'),
      (SELECT id FROM __drizzle_migrations)").fetch_one(&live).await.unwrap();
    assert_eq!(counts, (18, 1, 71));
    sqlx::query("ALTER TABLE articles RENAME COLUMN title TO headline")
        .execute(&live)
        .await
        .unwrap();
    let mismatch = run(dir, &["reset", "--yes"]);
    assert!(
        !mismatch.status.success()
            && String::from_utf8_lossy(&mismatch.stderr).contains("Missing column 'title'")
    );
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM comments")
        .fetch_one(&live)
        .await
        .unwrap();
    assert_eq!(remaining, 18);
    let schema = dir.join("schema.ts");
    let text = fs::read_to_string(&schema).unwrap();
    fs::write(
        &schema,
        text.replace("title: text()", "title: text(\"headline\")"),
    )
    .unwrap();
    assert!(!run(dir, &["check"]).status.success());
    assert!(!run(dir, &["seed", "--locked"]).status.success());
    assert_eq!(fs::read(lock).unwrap(), original);
}

#[test]
fn drizzle_config_globs_casing_named_paths_and_private_errors() {
    let Some(tmp) = project() else { return };
    let dir = tmp.path();
    let pkg = dir.join("package.json");
    let before = r#"{"scripts":{"db:seed":"custom-seeder"}}"#;
    fs::write(&pkg, before).unwrap();
    fs::write(dir.join("schema.prisma"), "").unwrap();
    assert!(!run(dir, &["init", "--yes"]).status.success());
    let path = dir.join("custom.ts");
    fs::write(
        &path,
        r#"export default {schema:["./models/*.ts"], dialect:"sqlite", casing:"snake_case"}"#,
    )
    .unwrap();
    fs::create_dir(dir.join("models")).unwrap();
    fs::write(dir.join("models/users.ts"),r#"import {sqliteTable,integer,text} from "drizzle-orm/sqlite-core";
export const users = sqliteTable("people",{id:integer().primaryKey(),status:text({enum:["open","closed"]}).unique().notNull()});"#).unwrap();
    fs::write(dir.join("models/posts.ts"),r#"import {sqliteTable,integer} from "drizzle-orm/sqlite-core";
import {relations} from "drizzle-orm";
import {users} from "./users";
export const posts = sqliteTable("articles", {id:integer().primaryKey(),authorId:integer().notNull(),editorId:integer().notNull()});
export const links = relations(posts,({one})=>({
  author:one(users,{fields:[posts.authorId],references:[users.id],relationName:"writing"}),
  editor:one(users,{fields:[posts.editorId],references:[users.id],relationName:"editing"})
}));
export const inverse = relations(users,({many})=>({edited:many(posts,{relationName:"editing"})}));"#).unwrap();
    let posts = dir.join("models/posts.ts");
    let text = fs::read_to_string(&posts).unwrap();
    fs::write(
        &posts,
        text.replace("many(posts,{relationName:\"editing\"})", "many(posts)"),
    )
    .unwrap();
    let ambiguous = run(dir, &["init", "--drizzle-config", "custom.ts", "--yes"]);
    assert!(
        !ambiguous.status.success()
            && String::from_utf8_lossy(&ambiguous.stderr).contains("users.edited")
    );
    assert!(!dir.join("seedkit.toml").exists());
    fs::write(&posts, text).unwrap();
    let plan = run(
        dir,
        &[
            "plan",
            "--from",
            "drizzle",
            "--drizzle-config",
            "custom.ts",
            "--root",
            "users",
            "--rows",
            "20",
            "--format",
            "json",
        ],
    );
    let report: Value = serde_json::from_slice(&plan.stdout).unwrap();
    assert!(
        !plan.status.success() && report["errors"].to_string().contains("status"),
        "{report}"
    );
    let options = [
        "generate",
        "--from",
        "drizzle",
        "--drizzle-config",
        "custom.ts",
        "--root",
        "users",
        "--rows",
        "2",
        "--with",
        "edited=3",
        "--output",
        "demo.sql",
    ];
    ok(run(dir, &options));
    let lock = fs::read_to_string(dir.join("seedkit.lock")).unwrap();
    assert!(lock.contains("articles.editor_id") && lock.contains("author_id"));
    fs::write(
        dir.join("models/users.ts"),
        fs::read_to_string(dir.join("models/users.ts"))
            .unwrap()
            .replace(".unique()", ""),
    )
    .unwrap();
    assert!(ok(run(
        dir,
        &["init", "--drizzle-config", "custom.ts", "--yes"]
    ))
    .contains("Kept your existing"));
    assert_eq!(fs::read_to_string(pkg).unwrap(), before);
    assert!(ok(run(dir, &["plan"])).contains("editor_id"));
    fs::write(path, "console.log('secret'); throw Error('secret')").unwrap();
    let failed = run(dir, &["plan", "--format", "json"]);
    assert!(!failed.status.success());
    assert!(!String::from_utf8_lossy(&failed.stdout).contains("secret"));
    assert!(!String::from_utf8_lossy(&failed.stderr).contains("secret"));
}

#[tokio::test]
async fn migrated_drizzle_server_tables_accept_related_rows_and_reset() {
    for (dialect, env) in [
        ("postgresql", "TEST_POSTGRES_URL"),
        ("mysql", "TEST_MYSQL_ADMIN_URL"),
    ] {
        let (Some(tmp), Ok(url)) = (project(), std::env::var(env)) else {
            continue;
        };
        let dir = tmp.path();
        let prefix = format!(
            "sk_{}",
            dir.file_name()
                .unwrap()
                .to_string_lossy()
                .trim_start_matches('.')
                .to_ascii_lowercase()
        );
        let (module, id, number) = if dialect == "mysql" {
            ("mysql", "int().primaryKey().autoincrement()", "int")
        } else {
            ("pg", "serial().primaryKey()", "integer")
        };
        fs::write(
            dir.join("drizzle.config.ts"),
            format!(
                r#"export default {{
            dialect:"{dialect}",schema:"schema.ts",dbCredentials:{{url:"invalid://test-secret"}}
        }}"#
            ),
        )
        .unwrap();
        fs::write(
            dir.join("schema.ts"),
            format!(
                r#"
            import {{ {module}Table, {number}, varchar {extra} }} from "drizzle-orm/{module}-core";
            export const people = {module}Table("{prefix}_people",{{
              id:{id}, email:varchar("login",{{length:120}}).notNull().unique()
            }});
            export const notes = {module}Table("{prefix}_notes",{{
              id:{id}, owner:{number}("owner_id").notNull().references(()=>people.id)
            }});"#,
                extra = if dialect == "mysql" { "" } else { ", serial" }
            ),
        )
        .unwrap();
        let ddl = export(dir);
        let count = format!("SELECT COUNT(*) FROM {prefix}_notes n JOIN {prefix}_people u ON n.owner_id=u.id WHERE u.login='owner@example.com'");
        let cleanup = format!("DROP TABLE {prefix}_notes; DROP TABLE {prefix}_people;");
        let seed = || {
            ok(run(
                dir,
                &[
                    "seed",
                    "--from",
                    "drizzle",
                    "--root",
                    "people",
                    "--rows",
                    "3",
                    "--with",
                    "notes=4",
                    "--pin",
                    "email=owner@example.com",
                    "--db",
                    &url,
                ],
            ));
            let locked = fs::read_to_string(dir.join("seedkit.lock")).unwrap();
            assert!(!locked.contains("test-secret") && !locked.contains(&url));
            ok(run(
                dir,
                &[
                    "reset", "--from", "drizzle", "--db", &url, "--locked", "--yes",
                ],
            ));
        };
        let rows: i64 = if dialect == "mysql" {
            let pool = sqlx::MySqlPool::connect(&url).await.unwrap();
            sqlx::raw_sql(&ddl).execute(&pool).await.unwrap();
            seed();
            let rows = sqlx::query_scalar(&count).fetch_one(&pool).await.unwrap();
            sqlx::raw_sql(&cleanup).execute(&pool).await.unwrap();
            rows
        } else {
            let pool = sqlx::PgPool::connect(&url).await.unwrap();
            sqlx::raw_sql(&ddl).execute(&pool).await.unwrap();
            seed();
            let rows = sqlx::query_scalar(&count).fetch_one(&pool).await.unwrap();
            sqlx::raw_sql(&cleanup).execute(&pool).await.unwrap();
            rows
        };
        assert_eq!(rows, 4, "{dialect} children for the pinned owner");
    }
}

#[test]
fn drizzle_suggests_one_child_for_a_unique_foreign_key() {
    let Some(tmp) = project() else { return };
    let dir = tmp.path();
    fs::write(
        dir.join("schema.ts"),
        r#"import { sqliteTable,integer } from "drizzle-orm/sqlite-core";
export const users = sqliteTable("users",{id:integer().primaryKey()});
export const profiles = sqliteTable("profiles",{
  id:integer().primaryKey(), userId:integer().notNull().unique().references(()=>users.id)
});"#,
    )
    .unwrap();
    let dry = ok(run(dir, &["init", "--dry-run"]));
    assert!(
        dry.contains("profiles = 1") && dry.contains("profiles · 3 rows"),
        "{dry}"
    );
}
