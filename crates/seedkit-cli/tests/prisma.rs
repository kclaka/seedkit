use std::fs;
use std::path::Path;
use std::process::{Command, Output};

fn run(dir: &Path, args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_seedkit"))
        .current_dir(dir)
        .args(args)
        .env("DATABASE_URL", "postgres://example.invalid/never-connect")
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

#[test]
fn rejects_mixed_sources_and_incomplete_fixtures_before_running_prisma() {
    let tmp = tempfile::tempdir().unwrap();
    for args in [
        &["seed", "--schema-file", "test.sql", "--dialect", "sqlite"][..],
        &[
            "plan",
            "--from",
            "prisma",
            "--schema-file",
            "s.sql",
            "--dialect",
            "mysql",
        ],
        &[
            "generate",
            "--from",
            "prisma",
            "--root",
            "User",
            "--from-lock",
        ],
        &[
            "generate",
            "--from",
            "prisma",
            "--root",
            "User",
            "--scenario",
            "other",
        ],
        &["generate", "--root", "User"],
        &["preview", "--from", "prisma", "--with", "posts=3"],
        &["generate", "--pin", "name=Lee"],
        &["check", "--prisma-schema", "schema.prisma"],
    ] {
        let out = run(tmp.path(), args);
        let error = String::from_utf8_lossy(&out.stderr);
        assert!(
            !out.status.success() && !error.contains("No Prisma schema") && error.contains("--"),
            "{args:?}: {error}"
        );
    }
    assert!(tmp.path().read_dir().unwrap().next().is_none());
}

// CI installs Prisma in a temporary directory. Rust-only builds need no Node runtime.
#[tokio::test]
async fn prisma_models_to_related_rows_and_replay() {
    let Some(project) = std::env::var_os("TEST_PRISMA_DIR") else {
        return;
    };
    let temp = tempfile::tempdir_in(&project).unwrap();
    let dir = temp.path();
    let path = dir.join("prisma/schema.prisma");
    fs::create_dir(dir.join("prisma")).unwrap();
    let example = include_str!("../../../examples/prisma/schema.prisma");
    let schema = format!("{example}\ngenerator app {{\n provider = \"does-not-exist\"\n}}\nmodel Unrelated {{\n id Int @id\n}}\n");
    fs::write(&path, &schema).unwrap();
    fs::write(
        dir.join("prisma.config.ts"),
        "throw Error('project config must not run')",
    )
    .unwrap();
    fs::write(
        dir.join("seedkit.toml"),
        include_str!("../../../examples/prisma/seedkit.toml"),
    )
    .unwrap();
    let named = ok(run(
        dir,
        &["plan", "--fixture", "small", "--format", "json"],
    ));
    let small: serde_json::Value = serde_json::from_str(&named).unwrap();
    assert_eq!(small["total_rows"], 2);
    let filtered = run(
        dir,
        &[
            "plan",
            "--include",
            "users",
            "--exclude",
            "posts",
            "--table-rows",
            "users=7",
            "--format",
            "json",
            "--db",
            "postgres://example.invalid/secret",
        ],
    );
    let warnings = String::from_utf8_lossy(&filtered.stderr);
    assert!(warnings.contains("--db is ignored") && !warnings.contains("secret"));
    let report: serde_json::Value = serde_json::from_str(&ok(filtered)).unwrap();
    assert_eq!(report["total_rows"], 7);
    assert!(
        !run(dir, &["plan", "--fixture", "small", "--include", "users"])
            .status
            .success()
    );
    let implicit = run(
        dir,
        &[
            "plan",
            "--table-rows",
            "users=1",
            "--rows",
            "1",
            "--format",
            "json",
        ],
    );
    assert!(!String::from_utf8_lossy(&implicit.stderr).contains("--db is ignored"));
    let report: serde_json::Value = serde_json::from_str(&ok(implicit)).unwrap();
    assert_eq!(report["total_rows"], 4);
    let missing = run(dir, &["plan", "--fixture", "typo", "--format", "json"]);
    assert!(!missing.status.success());
    assert!(String::from_utf8_lossy(&missing.stdout).contains("Unknown fixture"));
    let fixture = [
        "--from",
        "prisma",
        "--root",
        "User",
        "--rows",
        "3",
        "--with",
        "posts.comments=2,posts=4",
        "--pin",
        "email=owner@example.com",
        "--pin",
        "role=OWNER",
        "--pin",
        "active=true",
    ];
    let plan = ok(run(
        dir,
        &[&["plan", "--format", "json"][..], &fixture].concat(),
    ));
    let report: serde_json::Value = serde_json::from_str(&plan).unwrap();
    assert_eq!(report["total_rows"], 39);
    assert_eq!(report["preserved_tables"][0], "Unrelated");
    assert!(!dir.join("seedkit.lock").exists());
    let sql = ok(run(
        dir,
        &[
            &["generate", "--seed", "42", "--as-of", "2025-01-01"][..],
            &fixture,
        ]
        .concat(),
    ));
    assert_eq!(
        sql,
        ok(run(dir, &["generate", "--from", "prisma", "--from-lock"]))
    );
    let lock = dir.join("seedkit.lock");
    let saved = fs::read(&lock).unwrap();
    assert_eq!(sql, ok(run(dir, &["generate"])));
    assert_eq!(fs::read(&lock).unwrap(), saved);
    assert_ne!(sql, ok(run(dir, &["generate", "--fixture", "small"])));
    assert_ne!(fs::read(&lock).unwrap(), saved);
    assert_eq!(sql, ok(run(dir, &["generate"])));
    fs::write(
        dir.join("seedkit.toml"),
        "[source]\nfrom='prisma'\n[generate]\nfixture='small'\n",
    )
    .unwrap();
    assert_eq!(sql, ok(run(dir, &["generate", "--from-lock"])));
    assert!(!sql.contains("Unrelated"));
    assert!(!fs::read_to_string(dir.join("seedkit.lock"))
        .unwrap()
        .contains("example.invalid"));

    // Import into a database made from Prisma's own SQL, enforcing every FK.
    fs::write(
        dir.join("prisma.config.ts"),
        "export default { datasource: { url: 'file:unused.db' } }",
    )
    .unwrap();
    let ddl = ok(Command::new("node")
        .arg(
            Path::new(&project)
                .canonicalize()
                .unwrap()
                .join("node_modules/prisma/build/index.js"),
        )
        .current_dir(dir)
        .args([
            "migrate",
            "diff",
            "--from-empty",
            "--to-schema",
            "prisma/schema.prisma",
            "--script",
        ])
        .output()
        .unwrap());
    let db = sqlx::sqlite::SqlitePoolOptions::new()
        .max_connections(1)
        .connect("sqlite::memory:")
        .await
        .unwrap();
    sqlx::raw_sql(&format!("PRAGMA foreign_keys=ON;\n{ddl}\n{sql}"))
        .execute(&db)
        .await
        .unwrap();
    let result:(i64,i64,i64) = sqlx::query_as("SELECT
        (SELECT count(*) FROM users WHERE login='owner@example.com' AND role='owner' AND active AND length(id)=25),
        (SELECT count(*) FROM (SELECT author_id FROM posts GROUP BY author_id HAVING count(*)=4)),
        (SELECT count(*) FROM (SELECT post_id FROM comments GROUP BY post_id HAVING count(*)=2))")
        .fetch_one(&db).await.unwrap();
    assert_eq!(result, (1, 3, 12));
    let owners: i64 = sqlx::query_scalar("SELECT count(*) FROM users WHERE role='owner'")
        .fetch_one(&db)
        .await
        .unwrap();
    assert_eq!(owners, 1);
    let file = dir.join("unused.db");
    let live = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new()
            .filename(&file)
            .create_if_missing(true),
    )
    .await
    .unwrap();
    sqlx::raw_sql(&format!("{ddl}\nCREATE TABLE _prisma_migrations (id INTEGER PRIMARY KEY); INSERT INTO _prisma_migrations VALUES(77);")).execute(&live).await.unwrap();
    let locked = fs::read(dir.join("seedkit.lock")).unwrap();
    let proxy = run(
        dir,
        &[
            "seed",
            "--locked",
            "--db",
            "prisma+postgres://localhost/?api_key=private-token",
        ],
    );
    let error = String::from_utf8_lossy(&proxy.stderr);
    assert!(
        !proxy.status.success()
            && error.contains("direct PostgreSQL URL")
            && error.contains("--db")
    );
    assert!(!error.contains("private-token"));
    ok(run(dir, &["seed", "--locked"]));
    assert!(!run(dir, &["seed", "--locked"]).status.success());
    let dry = ok(run(
        dir,
        &["reset", "--locked", "--dry-run", "--format", "json"],
    ));
    let report: serde_json::Value = serde_json::from_str(&dry).unwrap();
    assert_eq!(report["total_delete_rows"], 39);
    assert!(report["preserved_tables"]
        .as_array()
        .unwrap()
        .iter()
        .any(|n| n == "_prisma_migrations"));
    ok(run(dir, &["reset", "--locked", "--yes"]));
    assert_eq!(fs::read(dir.join("seedkit.lock")).unwrap(), locked);
    let untouched: i64 = sqlx::query_scalar("SELECT id FROM _prisma_migrations")
        .fetch_one(&live)
        .await
        .unwrap();
    assert_eq!(untouched, 77);
    sqlx::raw_sql("CREATE TABLE audit (actor TEXT REFERENCES users(id) ON DELETE CASCADE)")
        .execute(&live)
        .await
        .unwrap();
    let blocked = run(dir, &["reset", "--locked", "--yes"]);
    assert!(
        !blocked.status.success() && String::from_utf8_lossy(&blocked.stderr).contains("audit")
    );
    sqlx::raw_sql("ALTER TABLE users RENAME COLUMN login TO username")
        .execute(&live)
        .await
        .unwrap();
    let mismatch = run(dir, &["seed", "--locked"]);
    assert!(
        !mismatch.status.success()
            && String::from_utf8_lossy(&mismatch.stderr).contains("Missing column 'login'")
    );
    let remaining: i64 = sqlx::query_scalar("SELECT count(*) FROM users")
        .fetch_one(&live)
        .await
        .unwrap();
    assert_eq!(remaining, 3);
    assert_eq!(fs::read_to_string(&path).unwrap(), schema);
    fs::write(&path, schema.replace("cuid()", "uuid()")).unwrap();
    let drift = run(dir, &["check", "--from", "prisma", "--format", "json"]);
    assert!(!drift.status.success());
    assert!(String::from_utf8_lossy(&drift.stdout).contains("default_changed"));
}

#[test]
fn emulated_relations_multifile_and_errors() {
    let Some(project) = std::env::var_os("TEST_PRISMA_DIR") else {
        return;
    };
    let temp = tempfile::tempdir_in(project).unwrap();
    let dir = temp.path();
    let path = dir.join("models here");
    fs::create_dir(&path).unwrap();
    fs::write(
        path.join("db.prisma"),
        "datasource db {\n provider = \"postgresql\"\n relationMode = \"prisma\"\n}\n",
    )
    .unwrap();
    fs::write(
        path.join("app.prisma"),
        r#"
model Author {
  id String @id @default(cuid(2))
  articles Article[]
  @@map("writers")
}
model Article {
  id String @id @default(uuid(7))
  author Author @relation(fields: [authorId], references: [id])
  authorId String @map("writer_id")
  tags Tag[]
}
model Tag {
  id String @id @default(ulid())
  articles Article[]
}
"#,
    )
    .unwrap();
    let source = ["--from", "prisma", "--prisma-schema", "models here"];
    let json = ok(run(
        dir,
        &[&["introspect", "--format", "json"][..], &source].concat(),
    ));
    let schema: seedkit_core::schema::types::DatabaseSchema = serde_json::from_str(&json).unwrap();
    let article = &schema.tables["Article"];
    assert_eq!(article.foreign_keys.len(), 1);
    assert_eq!(article.foreign_keys[0].source_columns, ["writer_id"]);
    assert_eq!(article.foreign_keys[0].referenced_table, "writers");
    assert_eq!(schema.tables["_ArticleToTag"].foreign_keys.len(), 2);
    for (extra, msg) in [
        (&["--with", "articles=1000001"][..], "above the limit"),
        (&["--with", "articles=2,articles=3"], "twice"),
        (&["--with", "unknown=2"], "Unknown Prisma relation"),
        (&["--pin", "missing=bad"], "Unknown field"),
    ] {
        let out = run(
            dir,
            &[
                &[
                    "plan", "--root", "Author", "--rows", "1", "--format", "json",
                ][..],
                &source,
                extra,
            ]
            .concat(),
        );
        assert!(!out.status.success());
        let report: serde_json::Value = serde_json::from_slice(&out.stdout).unwrap();
        assert!(report["errors"].to_string().contains(msg), "{report}");
    }
    let plan = run(
        dir,
        &[
            &[
                "plan",
                "--root",
                "Author",
                "--with",
                "articles.missing=3",
                "--format",
                "json",
            ][..],
            &source,
        ]
        .concat(),
    );
    assert!(!plan.status.success());
    assert!(String::from_utf8_lossy(&plan.stdout).contains("--with articles=COUNT"));
    assert!(!dir.join("seedkit.lock").exists());
}

#[test]
fn legacy_direct_url_wins_and_never_falls_back_to_the_pool() {
    for name in ["TEST_PRISMA5_DIR", "TEST_PRISMA6_DIR"] {
        let Some(project) = std::env::var_os(name) else {
            continue;
        };
        let dir = tempfile::tempdir_in(project).unwrap();
        let schema = dir.path().join("prisma");
        fs::create_dir(&schema).unwrap();
        fs::write(
            schema.join("schema.prisma"),
            r#"datasource db {
  provider = "postgresql"
  url = env("DATABASE_URL")
  directUrl = env("SEEDKIT_TEST_DIRECT_URL")
}
model Item {
  id Int @id
}
"#,
        )
        .unwrap();
        let seed = || {
            Command::new(env!("CARGO_BIN_EXE_seedkit"))
                .current_dir(dir.path())
                .env("DATABASE_URL", "file:./never-use.db")
                .env_remove("SEEDKIT_TEST_DIRECT_URL")
                .args(["seed", "--from", "prisma"])
                .output()
                .unwrap()
        };
        let missing = seed();
        assert!(!missing.status.success());
        let reason = String::from_utf8_lossy(&missing.stderr);
        assert!(reason.contains("Set SEEDKIT_TEST_DIRECT_URL"), "{reason}");
        fs::write(
            schema.join(".env"),
            "SEEDKIT_TEST_DIRECT_URL=prisma+postgres://localhost/?api_key=private-token\n",
        )
        .unwrap();
        let indirect = seed();
        let message = String::from_utf8_lossy(&indirect.stderr);
        assert!(
            !indirect.status.success() && message.contains("direct PostgreSQL URL"),
            "{message}"
        );
        assert!(!message.contains("private-token"));
        assert!(!dir.path().join("seedkit.lock").exists());
    }
}

#[test]
fn init_requires_a_project_and_preserves_existing_config() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    assert!(!run(dir, &["init", "--yes"]).status.success());
    fs::write(dir.join("package.json"), "{}").unwrap();
    let path = dir.join("seedkit.toml");
    let original = "[generate]\nrows = 10\n";
    fs::write(&path, original).unwrap();
    let out = run(dir, &["init", "--yes"]);
    assert!(!out.status.success());
    assert!(String::from_utf8_lossy(&out.stderr).contains("Kept existing seedkit.toml"));
    assert_eq!(fs::read_to_string(path).unwrap(), original);
    assert_eq!(fs::read_to_string(dir.join("package.json")).unwrap(), "{}");
}

#[test]
fn init_previews_and_connects_the_existing_prisma_project_once() {
    let Some(project) = std::env::var_os("TEST_PRISMA_DIR") else {
        return;
    };
    let tmp = tempfile::tempdir_in(project).unwrap();
    let dir = tmp.path();
    let config = dir.join("prisma.config.ts");
    let package = dir.join("package.json");
    let toml = dir.join("seedkit.toml");
    fs::create_dir(dir.join("db")).unwrap();
    fs::write(
        dir.join("db/app.prisma"),
        include_str!("../../../examples/prisma/schema.prisma"),
    )
    .unwrap();
    let original = r#"export default {
  schema: "db/app.prisma",
  migrations: { path: "db/migrations" },
  datasource: { url: "file:./app.db" },
};"#;
    let pkg = r#"{"scripts":{"test":"echo ok"}}"#;
    fs::write(&config, original).unwrap();
    fs::write(&package, pkg).unwrap();
    let dry = ok(run(dir, &["init", "--dry-run"]));
    assert!(dry.contains("posts.comments") && dry.contains("comments · 18 rows"));
    assert!(dry.contains("db:refresh") && dry.contains("seedkit seed"));
    assert!(!toml.exists());
    assert_eq!(fs::read_to_string(&config).unwrap(), original);
    assert_eq!(fs::read_to_string(&package).unwrap(), pkg);

    ok(run(dir, &["init", "--yes"]));
    let saved = fs::read_to_string(&toml).unwrap();
    assert!(saved.contains("db/app.prisma") && saved.contains("root = \"User\""));
    let after = fs::read_to_string(&config).unwrap();
    assert!(after.contains("db/migrations") && after.contains("npx --no-install seedkit seed"));
    let manifest = fs::read_to_string(&package).unwrap();
    let json: serde_json::Value = serde_json::from_str(&manifest).unwrap();
    assert_eq!(json["scripts"]["test"], "echo ok");
    assert_eq!(
        json["scripts"]["db:refresh"],
        "prisma migrate reset && prisma db seed"
    );
    assert!(ok(run(dir, &["init", "--yes"])).contains("No changes needed"));
    assert_eq!(fs::read_to_string(&config).unwrap(), after);
    assert_eq!(fs::read_to_string(&package).unwrap(), manifest);
    assert_eq!(fs::read_to_string(&toml).unwrap(), saved);

    let custom = after.replace("npx --no-install seedkit seed", "tsx db/seed.ts");
    fs::write(&config, &custom).unwrap();
    fs::write(&package, pkg).unwrap();
    let out = ok(run(dir, &["init", "--yes"]));
    assert!(out.contains("Kept your existing Prisma seed"));
    assert_eq!(fs::read_to_string(&config).unwrap(), custom);
    assert_eq!(fs::read_to_string(&package).unwrap(), pkg);
    assert!(!dir.join("app.db").exists());
    let lock = dir.join("seedkit.lock");
    assert!(!lock.exists());

    let starter = ok(run(dir, &["generate"]));
    let bytes = fs::read(&lock).unwrap();
    let data: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    let settings: toml::Value = toml::from_str(&saved).unwrap();
    let date = settings["generate"]["as_of"].as_str().unwrap();
    assert_eq!(data["base_time"], format!("{date}T00:00:00"));
    assert_eq!(starter, ok(run(dir, &["generate"])));
    assert_eq!(bytes, fs::read(&lock).unwrap());
    fs::write(&toml, saved.replace("rows = 3", "rows = 2")).unwrap();
    assert_ne!(starter, ok(run(dir, &["generate"])));
    assert_ne!(bytes, fs::read(&lock).unwrap());
}

#[test]
fn legacy_prisma_uses_package_settings_and_seeds_once_on_refresh() {
    for key in ["TEST_PRISMA5_DIR", "TEST_PRISMA6_DIR"] {
        let Some(project) = std::env::var_os(key) else {
            continue;
        };
        let tmp = tempfile::tempdir_in(project).unwrap();
        let dir = tmp.path();
        let package = dir.join("package.json");
        fs::write(
            &package,
            r#"{"prisma":{"schema":"custom.prisma"},"scripts":{"test":"echo test"}}"#,
        )
        .unwrap();
        fs::write(
            dir.join("custom.prisma"),
            r#"datasource db {
  provider = "sqlite"
  url = "file:./demo.db"
}
model Item {
  id Int @id @default(autoincrement())
  title String
}
"#,
        )
        .unwrap();
        ok(run(dir, &["init", "--yes"]));
        let pkg: serde_json::Value = serde_json::from_slice(&fs::read(package).unwrap()).unwrap();
        assert_eq!(pkg["prisma"]["schema"], "custom.prisma");
        assert_eq!(pkg["prisma"]["seed"], "npx --no-install seedkit seed");
        assert_eq!(pkg["scripts"]["db:refresh"], "prisma migrate reset");
        assert!(!dir.join("prisma.config.ts").exists());
        assert!(!dir.join("demo.db").exists());
        assert!(ok(run(dir, &["init", "--yes"])).contains("No changes needed"));
    }
}

#[test]
fn prisma8_reports_the_installed_version_even_if_the_toolchain_cannot_load() {
    let tmp = tempfile::tempdir().unwrap();
    let cli = tmp.path().join("node_modules/prisma");
    fs::create_dir_all(&cli).unwrap();
    fs::write(cli.join("package.json"), r#"{"version":"8.0.0-rc.99"}"#).unwrap();
    let out = run(tmp.path(), &["plan", "--from", "prisma"]);
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(!out.status.success());
    assert!(
        error.contains("tested with 8.0.0-rc.43, found 8.0.0-rc.99"),
        "{error}"
    );
}

// Load real v8 contracts and create the SQLite database with Prisma's own CLI.
#[tokio::test]
async fn prisma8_reads_source_without_emit_and_keeps_the_contract_signature() {
    let Some(project) = std::env::var_os("TEST_PRISMA8_DIR") else {
        return;
    };
    let tmp = tempfile::tempdir_in(project).unwrap();
    let dir = tmp.path();
    let pkg = dir.join("package.json");
    let config = dir.join("prisma.config.ts");
    let schema = dir.join("contract.prisma");
    fs::write(&pkg, r#"{"type":"module","scripts":{"test":"test-app"}}"#).unwrap();
    fs::write(
        &config,
        r#"import {definePrismaConfig} from 'prisma/config';
export default definePrismaConfig({skills:{agents:[]}});"#,
    )
    .unwrap();
    let missing = run(dir, &["init", "--dry-run"]);
    let error = String::from_utf8_lossy(&missing.stderr);
    assert!(
        !missing.status.success() && error.contains("npx prisma orm init"),
        "{error}"
    );
    let source = r#"import {definePrismaConfig} from 'prisma/config';
import {defineConfig} from '@prisma/orm-sqlite/config';
export default definePrismaConfig({orm:defineConfig({
  contract:"./contract.prisma", db:{connection:"./dev.db"}
})});"#;
    fs::write(&config, source).unwrap();
    let blog = r#"// use prisma-8
model User {
  id Int @id @default(autoincrement())
  email String @unique @map("login")
  posts Post[]
  @@map("users")
}
model Post {
  id Int @id @default(autoincrement())
  authorId Int @map("author_id")
  author User @relation(fields: [authorId], references: [id])
  createdAt DateTime @default(now()) @onCreate(now())
  updatedAt temporal.UpdatedAt
  @@map("posts")
}
"#;
    fs::write(&schema, blog).unwrap();
    let dry = ok(run(dir, &["init", "--dry-run"]));
    assert!(
        dry.contains("Prisma 8") && dry.contains("posts · 9 rows") && dry.contains("db:seed"),
        "{dry}"
    );
    assert_eq!(dir.read_dir().unwrap().count(), 3);
    ok(run(dir, &["init", "--yes"]));
    assert!(ok(run(dir, &["init", "--yes"])).contains("No changes needed"));
    let manifest: serde_json::Value = serde_json::from_slice(&fs::read(&pkg).unwrap()).unwrap();
    assert_eq!(manifest["scripts"]["db:seed"], "seedkit seed");
    assert_eq!(manifest["scripts"]["test"], "test-app");
    assert!(manifest["scripts"]["db:refresh"].is_null());
    assert_eq!(fs::read_to_string(&config).unwrap(), source);
    assert!(!dir.join("dev.db").exists() && !dir.join("contract.json").exists());
    let prisma = |args: &[&str]| {
        ok(Command::new("node")
            .current_dir(dir)
            .arg("../node_modules/prisma/dist/prisma.js")
            .args(args)
            .env("DO_NOT_TRACK", "1")
            .env_remove("DATABASE_URL")
            .output()
            .unwrap())
    };
    prisma(&["contract", "emit"]);
    prisma(&["db", "init", "--no-advance-ref"]);
    ok(run(
        dir,
        &[
            "seed",
            "--root",
            "User",
            "--rows",
            "2",
            "--with",
            "posts=4",
            "--pin",
            "email=owner@example.com",
        ],
    ));
    let lock = fs::read(dir.join("seedkit.lock")).unwrap();
    let dry = ok(run(dir, &["reset", "--locked", "--dry-run"]));
    assert!(dry.contains("prisma_ledger") && dry.contains("prisma_signatures"));
    ok(run(dir, &["reset", "--locked", "--yes"]));
    prisma(&["db", "verify"]);
    let db = sqlx::SqlitePool::connect_with(
        sqlx::sqlite::SqliteConnectOptions::new().filename(dir.join("dev.db")),
    )
    .await
    .unwrap();
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM users u JOIN posts p ON p.author_id=u.id WHERE login='owner@example.com'",
    )
    .fetch_one(&db)
    .await
    .unwrap();
    assert_eq!(count, 4);
    fs::write(&schema, blog.replace("users", "prisma_ledger")).unwrap();
    let blocked = run(dir, &["reset", "--locked", "--dry-run"]);
    assert!(!blocked.status.success());
    assert!(String::from_utf8_lossy(&blocked.stderr).contains("control tables"));
    // Leave the emitted artifact stale. Replay must still see the edited source.
    fs::write(&schema, blog.replace("login", "user_email")).unwrap();
    assert!(!run(dir, &["check"]).status.success());
    let drift = run(dir, &["seed", "--locked"]);
    let error = String::from_utf8_lossy(&drift.stderr);
    assert!(
        !drift.status.success() && error.contains("seedkit seed --locked --force"),
        "{error}"
    );
    assert!(!error.contains("seedkit generate"));
    assert_eq!(fs::read(dir.join("seedkit.lock")).unwrap(), lock);
    fs::write(
        &config,
        "console.log('private-token'); throw Error('private-token')",
    )
    .unwrap();
    let out = run(dir, &["plan", "--format", "json"]);
    assert!(!out.status.success());
    assert!(!String::from_utf8_lossy(&out.stdout).contains("private-token"));
    let error = String::from_utf8_lossy(&out.stderr);
    assert!(!error.contains("private-token") && !error.contains("prisma orm init"));
    assert!(
        error.contains("tested with 8.0.0-rc.43, found 8."),
        "{error}"
    );
}

#[test]
fn prisma8_postgres_from_prisma7_and_mysql_typescript_contracts() {
    let Some(project) = std::env::var_os("TEST_PRISMA8_DIR") else {
        return;
    };
    let tmp = tempfile::tempdir_in(project).unwrap();
    let dir = tmp.path();
    let pkg = r#"{"type":"module","scripts":{"db:seed":"my-seeder"}}"#;
    fs::write(dir.join("package.json"), pkg).unwrap();
    fs::write(
        dir.join("schema.prisma"),
        include_str!("../../../examples/prisma/schema.prisma").replace("sqlite", "postgresql"),
    )
    .unwrap();
    let config = dir.join("prisma.config.ts");
    fs::write(
        &config,
        r#"import {definePrismaConfig} from "prisma/config";
import {defineConfig, postgres16, postgresDriver, prisma7Schema} from "@prisma/orm-postgres/config";
export default definePrismaConfig({orm:defineConfig({
  contract:prisma7Schema("schema.prisma",{requiredCapabilities:[...postgres16,...postgresDriver]}),
  output:"src/prisma", db:{connection:process.env.DATABASE_URL}
})});"#,
    )
    .unwrap();
    let out = ok(run(dir, &["init", "--yes"]));
    assert!(
        out.contains("Kept your existing db:seed") && out.contains("comments · 18 rows"),
        "{out}"
    );
    assert_eq!(fs::read_to_string(dir.join("package.json")).unwrap(), pkg);
    ok(run(
        dir,
        &[
            "generate",
            "--from",
            "prisma",
            "--prisma-schema",
            "schema.prisma",
            "--root",
            "User",
            "--pin",
            "role=owner",
            "--rows",
            "2",
            "--with",
            "posts=3",
            "-o",
            "seed.sql",
        ],
    ));
    let lock = fs::read_to_string(dir.join("seedkit.lock")).unwrap();
    assert!(lock.contains("posts.author_id") && !lock.contains("example.invalid"));
    let sql = fs::read_to_string(dir.join("seed.sql")).unwrap();
    assert!(sql.contains("owner") && sql.contains("login"));
    fs::write(
        &config,
        r#"import {definePrismaConfig} from "prisma/config";
import {defineConfig} from "@prisma/orm-mysql/config";
export default definePrismaConfig({orm:defineConfig({contract:"./contract.ts"})});"#,
    )
    .unwrap();
    fs::write(
        dir.join("contract.ts"),
        r#"import {defineContract} from "@prisma/orm-mysql/contract-builder";
export const contract = defineContract({}, ({model,field,type}) => ({
  models:{Account:model("Account",{fields:{id:field.column(type.Int()).id(),email:field.column(type.String()).unique()}})}
}));"#,
    )
    .unwrap();
    let report = ok(run(dir, &["plan", "--root", "Account", "--rows", "3"]));
    assert!(
        report.contains("Account") && report.contains("3 rows"),
        "{report}"
    );
}
