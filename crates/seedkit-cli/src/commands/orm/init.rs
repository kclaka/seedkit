//! Set up ORM projects without opening a database or replacing existing hooks.
use std::collections::BTreeMap;
use std::fs;
use std::io::{self, IsTerminal, Write};
use std::path::{Path, PathBuf};
use std::process::Command;

use anyhow::{ensure, Context, Result};
use seedkit_core::config::{
    read_config, SeedKitConfig, SourceConfig, SourceKind, CONFIG_FILE_NAME,
};
use serde::Deserialize;

use crate::args::{GenerationOptions, InitArgs};
use crate::commands::{database::Resolved, generate};

#[derive(Deserialize)]
struct Setup {
    schema: PathBuf,
    major: Option<u8>,
    changes: Vec<Edit>,
    notes: Vec<String>,
    integrated: bool,
}

#[derive(Deserialize)]
struct Edit {
    file: PathBuf,
    before: Option<String>,
    text: String,
}

impl Edit {
    fn validate(&self) -> Result<()> {
        ensure!(
            self.file.components().count() == 1
                && self.file.is_relative()
                && !self.file.is_symlink(),
            "Refusing to edit a symlink or a file outside this project: {}",
            self.file.display()
        );
        let unchanged = match &self.before {
            Some(old) => fs::read_to_string(&self.file)? == *old,
            None => !self.file.try_exists()?,
        };
        ensure!(
            unchanged,
            "{} changed during setup. Run init again.",
            self.file.display()
        );
        Ok(())
    }

    fn apply(self) -> Result<()> {
        self.validate()?;
        let mut staged = tempfile::NamedTempFile::new_in(".")?;
        staged.write_all(self.text.as_bytes())?;
        if self.before.is_some() {
            staged
                .as_file()
                .set_permissions(fs::metadata(&self.file)?.permissions())?;
            staged.persist(&self.file)?;
        } else {
            staged.persist_noclobber(&self.file)?;
        }
        Ok(())
    }
}

/// Whether the project keeps a Prisma schema or configuration where Prisma
/// looks for one.
fn prisma_project() -> Result<bool> {
    let pkg: serde_json::Value = serde_json::from_slice(&fs::read("package.json")?)?;
    Ok([
        "prisma/schema.prisma",
        "schema.prisma",
        "prisma.config.ts",
        "prisma.config.js",
        "prisma.config.mts",
        "prisma.config.mjs",
        "prisma.config.cts",
        "prisma.config.cjs",
        ".config/prisma.ts",
    ]
    .iter()
    .any(|p| Path::new(p).is_file())
        || pkg.get("prisma").is_some())
}

/// Ask before writing, unless the run is a preview or was told to go ahead.
/// Returns whether to write.
fn confirmed(args: &InitArgs) -> Result<bool> {
    if args.dry_run {
        println!("Dry run. No files written.");
        return Ok(false);
    }
    if !args.yes {
        ensure!(
            io::stdin().is_terminal(),
            "Run init --yes to apply changes non-interactively or --dry-run to preview them."
        );
        eprint!("Apply these changes? [y/N] ");
        io::stderr().flush()?;
        let mut answer = String::new();
        io::stdin().read_line(&mut answer)?;
        if !matches!(answer.trim().to_ascii_lowercase().as_str(), "y" | "yes") {
            println!("No files written.");
            return Ok(false);
        }
    }
    Ok(true)
}

/// A starter seedkit.toml for a project without Prisma or Drizzle, from the
/// tables of the database DATABASE_URL names. The URL stays where it is.
async fn database_starter(args: &InitArgs) -> Result<()> {
    let db_url = crate::commands::database::resolve_db_url(None, None).map_err(|_| {
        anyhow::anyhow!(
            "No Prisma or Drizzle project found here, and no database to read.\n\
             Set DATABASE_URL in the environment or a .env file and run init again,\n\
             or choose --from prisma or --from drizzle."
        )
    })?;
    let schema = crate::commands::database::live(db_url, "public")
        .await?
        .schema;
    println!("{} · {} tables", schema.database_type, schema.tables.len());
    ensure!(
        !schema.tables.is_empty(),
        "The database has no tables yet. Run your migrations, then run init again."
    );
    const ROWS: usize = 100;
    let mut text = format!(
        "#:schema https://seedkit.org/seedkit.schema.json\n\n\
         # SeedKit reads the connection from DATABASE_URL, in the environment or .env.\n\n\
         [generate]\nrows = {ROWS}\nseed = 42\n\n\
         # Give a table its own row count by uncommenting its section.\n"
    );
    for name in schema.tables.keys() {
        println!("  {name} · {ROWS} rows");
        let section = toml::to_string(&BTreeMap::from([(
            "tables",
            BTreeMap::from([(name, BTreeMap::from([("rows", ROWS)]))]),
        )]))?;
        for line in section.lines() {
            text.push_str(&format!("# {line}\n"));
        }
    }
    toml::from_str::<SeedKitConfig>(&text)?.validate()?;
    if args.dry_run {
        println!("\n{text}");
    }
    let edit = Edit {
        file: CONFIG_FILE_NAME.into(),
        before: None,
        text,
    };
    edit.validate()?;
    println!("Create {}", edit.file.display());
    if !confirmed(args)? {
        return Ok(());
    }
    edit.apply()?;
    println!("Preview rows with seedkit preview and check the order with seedkit plan. Insert them with seedkit seed.");
    Ok(())
}

pub async fn run(args: &InitArgs) -> Result<()> {
    let existing = read_config(Path::new("."))?;
    if let Some(config) = &existing {
        ensure!(config.source.is_some() && config.generate.fixture.is_some(),
            "Kept existing seedkit.toml. Configure [source] and [generate] fixture before connecting a seed command.");
        ensure!(
            args.root.is_none() && args.prisma_schema.is_none() && args.drizzle_config.is_none(),
            "Edit the existing seedkit.toml to change the schema or starter model."
        );
    }
    let asks_for_orm = args.from.is_some()
        || args.prisma_schema.is_some()
        || args.drizzle_config.is_some()
        || args.root.is_some();
    let package = Path::new("package.json").is_file();
    if existing.is_none()
        && !asks_for_orm
        && !(package && (super::drizzle_config().is_some() || prisma_project()?))
    {
        return database_starter(args).await;
    }
    ensure!(
        package,
        "Run npx seedkit init in your project directory containing package.json."
    );
    let configured = existing
        .as_ref()
        .and_then(|c| c.source.as_ref())
        .map(|s| s.from);
    let kind = if let Some(kind) = args.from.or(configured) {
        ensure!(
            configured.is_none_or(|from| from == kind),
            "Kept existing seedkit.toml. Its [source] conflicts with --from."
        );
        kind
    } else if args.prisma_schema.is_some() {
        SourceKind::Prisma
    } else if args.drizzle_config.is_some() {
        SourceKind::Drizzle
    } else if super::drizzle_config().is_some() {
        ensure!(
            !prisma_project()?,
            "Found Prisma and Drizzle. Choose --from prisma or --from drizzle."
        );
        SourceKind::Drizzle
    } else {
        SourceKind::Prisma
    };
    let path = super::source_path(
        kind,
        args.prisma_schema.as_deref(),
        args.drizzle_config.as_deref(),
        existing.as_ref(),
    )?;
    let path = match kind {
        SourceKind::Drizzle => {
            path.context("No Drizzle configuration found. Pass --drizzle-config PATH.")?
        }
        SourceKind::Prisma => path.unwrap_or(Path::new("")),
    };
    let out = Command::new("node")
        .args(["-e", include_str!("init.cjs"), "--"])
        .arg(path)
        .arg(kind.to_string())
        .output()
        .context("Project setup requires Node.js on PATH")?;
    ensure!(out.status.success(),"Could not load this project. Check package.json, the local {kind} installation and configuration.");
    let mut setup: Setup = serde_json::from_str(
        std::str::from_utf8(&out.stdout)?
            .lines()
            .last()
            .unwrap_or_default(),
    )?;
    let namespace = existing
        .as_ref()
        .and_then(|c| c.database.schema.as_deref())
        .unwrap_or("public");
    let (schema, models) = super::load(kind, Some(&setup.schema), namespace)?;
    println!(
        "{kind}{} · {} · {} models",
        setup.major.map(|m| format!(" {m}")).unwrap_or_default(),
        schema.database_type,
        models.models.len()
    );
    let starter = existing.is_none();
    let config = if let Some(config) = existing {
        config
    } else {
        let fixture = models.starter(args.root.as_deref())?;
        let source = SourceConfig {
            from: kind,
            schema: Some(setup.schema),
        };
        let fixtures = BTreeMap::from([("fixtures", BTreeMap::from([("demo", fixture)]))]);
        let text = format!(
            "#:schema https://seedkit.org/seedkit.schema.json\n\n[source]\n{}\n[generate]\nfixture = \"demo\"\nseed = 42\nas_of = \"{}\"\n\n{}",
            toml::to_string(&source)?,
            chrono::Utc::now().date_naive(),
            toml::to_string(&fixtures)?,
        );
        let config: SeedKitConfig = toml::from_str(&text)?;
        config.validate()?;
        if args.dry_run {
            println!("\n{text}");
        }
        setup.changes.insert(
            0,
            Edit {
                file: CONFIG_FILE_NAME.into(),
                before: None,
                text,
            },
        );
        config
    };

    let input = Resolved {
        db_url: String::new(),
        schema,
        orm: Some(models),
    };
    let options = GenerationOptions::default();
    let selection = super::selection(&options, Some(&config))?;
    let prepared =
        generate::prepare_resolved(&options, false, Some(config), input, selection).await?;
    if starter {
        // The bounded starter should actually generate on the first run.
        seedkit_core::generate::engine::execute_plan(&prepared.plan, &prepared.schema, None)
            .context("Could not generate a starter fixture. Choose another model with --root")?;
    }
    for table in &prepared.plan.table_plans {
        println!("  {} · {} rows", table.table_name, table.row_count);
    }
    for note in &setup.notes {
        println!("{note}");
    }
    for edit in &setup.changes {
        edit.validate()?;
        let action = if edit.before.is_some() {
            "Update"
        } else {
            "Create"
        };
        println!("{action} {}", edit.file.display());
    }
    if setup.changes.is_empty() {
        println!("No changes needed.");
    } else if !confirmed(args)? {
        return Ok(());
    } else {
        for edit in setup.changes {
            edit.apply()?;
        }
    }
    let command = if setup.integrated && (kind == SourceKind::Drizzle || setup.major == Some(8)) {
        "npm run db:seed"
    } else if setup.integrated {
        "npx prisma db seed"
    } else {
        "npx seedkit seed"
    };
    println!("Preview with npx seedkit preview. After migrating your development database, run {command}.");
    Ok(())
}
