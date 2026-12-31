use std::collections::BTreeMap;
use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use anyhow::{bail, Context, Result};
use indicatif::{ProgressBar, ProgressStyle};

use seedkit_core::check::compute_schema_hash;
use seedkit_core::classify::rules::classify_schema_for_version;
use seedkit_core::classify::semantic::SemanticType;
use seedkit_core::config::ColumnConfig;
use seedkit_core::generate::engine;
use seedkit_core::generate::plan::{
    filter_insertion_order, time_range_error, GenerationPlan, GenerationStrategy, PlanInputs,
};
use seedkit_core::graph::cycle::break_cycles;
use seedkit_core::graph::dag::DependencyGraph;
use seedkit_core::graph::topo::topological_sort;
use seedkit_core::llm;
use seedkit_core::llm::classify::ClassificationTarget;
use seedkit_core::lock;
use seedkit_core::lock::types::{LockConfig, LockFile};
use seedkit_core::output;
use seedkit_core::schema::types::{DatabaseSchema, DatabaseType};

use crate::args::{GenerateArgs, GenerationOptions, OutputFormat};

pub(super) struct Prepared {
    pub plan: GenerationPlan,
    pub skipped_ai: bool,
    pub schema: DatabaseSchema,
    db_url: String,
    orm: Option<super::orm::Models>,
    target: Option<DatabaseSchema>,
    original_schema: Option<DatabaseSchema>,
    parent_locks: Vec<seedkit_core::generate::existing::LockedParent>,
    lock_config: Option<LockConfig>,
    scenario: Option<seedkit_core::generate::scenario::NamedScenario>,
}

impl Prepared {
    pub(super) fn target_schema(&self) -> &DatabaseSchema {
        self.target.as_ref().unwrap_or(&self.schema)
    }
    pub(super) fn db_url(&self) -> &str {
        &self.db_url
    }

    /// Keep live catalog details out of the lock, which describes the model input.
    pub(super) async fn connect(&mut self, args: &GenerationOptions) -> Result<()> {
        if let Some(models) = &self.orm {
            let (url, live) = models
                .target(args.db.as_deref(), &self.schema, &self.plan)
                .await?;
            self.db_url = url;
            self.target = Some(live);
        }
        Ok(())
    }

    /// The schema as introspected, before `[[existing_parents]]` detached
    /// any relationships.
    pub(super) fn introspected(&self) -> &DatabaseSchema {
        self.target
            .as_ref()
            .or(self.original_schema.as_ref())
            .unwrap_or(&self.schema)
    }

    /// Write `seedkit.lock` so teammates can reproduce this run.
    pub(super) fn write_lock(self) -> Result<()> {
        let Some(config) = self.lock_config else {
            return Ok(());
        };
        let lock_schema = self.original_schema.unwrap_or(self.schema);
        let mut lock_file = LockFile::new(
            compute_schema_hash(&lock_schema),
            self.plan.seed,
            self.plan.base_time,
            config,
            lock_schema,
        );
        lock_file.generator_version = self.plan.generator_version;
        lock_file.existing_parents = self.parent_locks;
        lock_file.scenario = self.scenario;
        let path = Path::new(lock::LOCK_FILE_NAME);
        // Repeated fresh runs with a pinned reference time can be identical.
        // Compare the full document so new settings and lock upgrades still persist.
        if let Some(mut previous) = std::fs::read(path)
            .ok()
            .and_then(|bytes| serde_json::from_slice::<serde_json::Value>(&bytes).ok())
            .filter(|old| old["base_time"] == lock_file.base_time && old["created_at"].is_string())
        {
            previous["created_at"] = lock_file.created_at.clone().into();
            if previous == serde_json::to_value(&lock_file)? {
                return Ok(());
            }
        }
        lock::write_lock_file(&lock_file, path)?;
        eprintln!("Lock file written to {}", lock::LOCK_FILE_NAME);
        Ok(())
    }
}

pub(super) async fn prepare(args: &GenerationOptions) -> Result<Prepared> {
    prepare_inner(args, true).await
}

/// Planning reads the same inputs but never invokes a provider or writes an AI cache.
pub(super) async fn prepare_report(args: &GenerationOptions) -> Result<Prepared> {
    prepare_inner(args, false).await
}

async fn prepare_inner(args: &GenerationOptions, allow_ai: bool) -> Result<Prepared> {
    // Load optional seedkit.toml config
    let config = seedkit_core::config::read_config(Path::new("."))?;

    let selection = super::orm::selection(args, config.as_ref())?;

    // Phase 1: Introspect
    let pb = ProgressBar::new_spinner();
    pb.set_style(
        ProgressStyle::default_spinner()
            .template("{spinner:.cyan} [{prefix}] {msg}")
            .unwrap(),
    );
    pb.set_prefix("1/4");
    pb.set_message("Introspecting schema...");
    pb.enable_steady_tick(std::time::Duration::from_millis(100));

    let resolved = super::database::introspect(
        args.db.as_deref(),
        args.schema.as_deref(),
        config.as_ref(),
        &args.source,
    )
    .await?;
    let schema = &resolved.schema;

    pb.finish_with_message(format!(
        "Introspecting schema... ✓ {} tables, {} foreign keys",
        schema.table_count(),
        schema.foreign_key_count()
    ));

    prepare_resolved(args, allow_ai, config, resolved, selection).await
}

pub(super) async fn prepare_resolved(
    args: &GenerationOptions,
    allow_ai: bool,
    config: Option<seedkit_core::config::SeedKitConfig>,
    resolved: super::database::Resolved,
    selection: Option<seedkit_core::config::ModelFixture>,
) -> Result<Prepared> {
    let super::database::Resolved {
        db_url,
        mut schema,
        orm,
    } = resolved;

    // A mistyped table would silently produce an empty or unchanged dataset.
    let flag_tables = [
        ("--include", args.include.iter().collect::<Vec<_>>()),
        ("--exclude", args.exclude.iter().collect()),
        (
            "--table-rows",
            args.table_rows.iter().map(|(t, _)| t).collect(),
        ),
    ];
    for (flag, names) in flag_tables {
        if let Some(unknown) = names.into_iter().find(|t| !schema.tables.contains_key(*t)) {
            bail!(
                "Unknown table '{unknown}' in {flag}. Tables in this schema: {}",
                table_list(&schema)
            );
        }
    }
    if let (Some(cfg), false) = (&config, args.from_lock) {
        for warning in config_warnings(cfg, &schema) {
            eprintln!("Warning: {warning}");
        }
    }

    let restored_lock = args
        .from_lock
        .then(|| read_verified_lock(&schema, args.force))
        .transpose()?;

    // Phase 2: Analyze dependencies
    let pb2 = ProgressBar::new_spinner();
    pb2.set_style(
        ProgressStyle::default_spinner()
            .template("{spinner:.cyan} [{prefix}] {msg}")
            .unwrap(),
    );
    pb2.set_prefix("2/4");
    pb2.set_message("Analyzing dependencies...");
    pb2.enable_steady_tick(std::time::Duration::from_millis(100));

    let relationships = match &restored_lock {
        Some(lf) => lf
            .existing_parents
            .iter()
            .map(|p| p.relationship.clone())
            .collect(),
        None => config
            .as_ref()
            .map(|c| c.existing_parents.clone())
            .unwrap_or_default(),
    };
    let original_schema = (!relationships.is_empty()).then(|| schema.clone());
    if db_url.is_empty() && !relationships.is_empty() {
        return Err(super::database::needs_database(
            "[[existing_parents]] reads parent keys from the database and",
        ));
    }
    let external = seedkit_core::generate::existing::detach(&mut schema, &relationships)?;
    let mut dep_graph = DependencyGraph::from_schema(&schema);
    let cycle_break_hints: Vec<String> = match restored_lock
        .as_ref()
        .and_then(|lf| lf.config.break_cycle_at.clone())
    {
        Some(recorded) => recorded,
        None => config
            .as_ref()
            .map(|c| c.graph.break_cycle_at.clone())
            .unwrap_or_default(),
    };
    let deferred = break_cycles(&mut dep_graph, &cycle_break_hints)?;
    let insertion_order = topological_sort(&dep_graph)?;

    pb2.finish_with_message(format!(
        "Analyzing dependencies... ✓ {} circular dependencies resolved",
        deferred.len()
    ));

    // Classify columns (rule-based)
    let introspected = original_schema.as_ref().unwrap_or(&schema);
    let locked_version = restored_lock.as_ref().map(|lf| lf.generator_version);
    let rule_classifications =
        classify_schema_for_version(introspected, locked_version.unwrap_or_default());

    // Optionally enhance with LLM classification (--ai flag)
    let requested_ai = args.ai
        || (restored_lock.is_none()
            && config.as_ref().and_then(|c| c.generate.ai).unwrap_or(false));
    let use_ai = requested_ai && allow_ai;
    let (classifications, ai_cache) = if use_ai {
        enhance_with_llm(&rule_classifications, introspected, args.model.as_deref()).await?
    } else if let Some(ref lf) = restored_lock {
        // Restore cached AI classifications from lock file
        restore_ai_from_lock(&rule_classifications, lf)
    } else {
        (rule_classifications, None)
    };

    // Build generation plan — use lock file values when restoring
    let as_of = args.as_of.or_else(|| config.as_ref()?.generate.as_of);
    let (seed, row_count, table_row_overrides, base_time) = if let Some(ref lf) = restored_lock {
        let overrides = lf.config.table_row_overrides.clone();
        let bt = lf
            .parse_base_time()
            .context("Invalid base_time in seedkit.lock")?;
        (lf.seed, lf.config.default_row_count, overrides, Some(bt))
    } else {
        let seed = args.seed.unwrap_or_else(|| {
            // Check seedkit.toml for a fixed seed
            if let Some(ref cfg) = config {
                if let Some(s) = cfg.generate.seed {
                    return s;
                }
            }
            use std::time::{SystemTime, UNIX_EPOCH};
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_secs()
        });

        // Merge table row overrides: seedkit.toml as base, CLI --table-rows on top
        let mut overrides = config
            .as_ref()
            .map(|c| c.table_row_overrides())
            .unwrap_or_default();
        // CLI flags override config file
        for (k, v) in args.parse_table_rows() {
            overrides.insert(k, v);
        }

        // Row count: CLI --rows takes priority, then seedkit.toml, then default (100)
        let rows = args
            .rows
            .or_else(|| selection.as_ref().and_then(|f| f.rows))
            .or_else(|| config.as_ref().and_then(|c| c.generate.rows))
            .unwrap_or(100);

        (seed, rows, overrides, as_of)
    };

    // Apply --include / --exclude table filtering.
    // When restoring from lock, use the lock's include/exclude lists.
    let (include, exclude) = if let Some(ref lf) = restored_lock {
        (
            lf.config.include_tables.clone(),
            lf.config.exclude_tables.clone(),
        )
    } else {
        (
            if args.include.is_empty() {
                config
                    .as_ref()
                    .and_then(|c| c.generate.include.clone())
                    .unwrap_or_default()
            } else {
                args.include.clone()
            },
            if args.exclude.is_empty() {
                config
                    .as_ref()
                    .and_then(|c| c.generate.exclude.clone())
                    .unwrap_or_default()
            } else {
                args.exclude.clone()
            },
        )
    };
    let fixture = match (&selection, &orm) {
        (Some(fixture), Some(models)) => Some(models.fixture(fixture, &schema, row_count)?),
        _ => None,
    };
    let (include, exclude) = if let Some((tables, _)) = &fixture {
        (tables.clone(), Vec::new())
    } else {
        (include, exclude)
    };
    let filtered_order =
        filter_insertion_order(&insertion_order.tables, &schema, &include, &exclude);

    let mut column_overrides = match &restored_lock {
        Some(lf) => lf
            .config
            .column_overrides
            .iter()
            .flatten()
            .map(|(name, saved)| (name.clone(), ColumnConfig::from(saved)))
            .collect(),
        None => config
            .as_ref()
            .map(|c| c.columns.clone())
            .unwrap_or_default(),
    };

    if let (Some(models), None) = (&orm, &restored_lock) {
        models.apply_defaults(&schema, &mut column_overrides);
    }
    let scenario = if let Some(lf) = &restored_lock {
        lf.scenario.clone()
    } else if let Some((_, scenario)) = fixture {
        Some(scenario)
    } else if let Some(name) = &args.scenario {
        let definition = config
            .as_ref()
            .and_then(|c| c.scenarios.get(name))
            .with_context(|| format!("Unknown scenario '{name}' in seedkit.toml"))?;
        Some(seedkit_core::generate::scenario::NamedScenario {
            name: name.clone(),
            definition: definition.clone(),
        })
    } else {
        None
    };

    let locked_subset = restored_lock
        .as_ref()
        .and_then(|lf| lf.config.subset.as_ref());
    if restored_lock.is_some() && args.subset.is_some() && locked_subset.is_none() {
        bail!("Cannot add --subset to a lock created without a profile. Generate without --from-lock to use a new profile.");
    }
    let subset_path = args
        .subset
        .as_deref()
        .map(Path::new)
        .or_else(|| locked_subset.map(|source| source.path.as_path()));
    let (dist_profiles, subset) = if let Some(path) = subset_path {
        let (profiles, sha256) = seedkit_core::sample::load_profiles_with_hash(path)
            .with_context(|| format!("Loading distribution profile {}", path.display()))?;
        if locked_subset.is_some_and(|source| source.sha256 != sha256) {
            bail!("Distribution profile {} differs from seedkit.lock. Restore the recorded file or generate a new lock with --subset.", path.display());
        }
        eprintln!(
            "Loaded {} distribution profiles from {}",
            profiles.len(),
            path.display()
        );
        let source = seedkit_core::sample::ProfileSource {
            path: profile_lock_path(path)?,
            sha256,
        };
        (Some(profiles), Some(source))
    } else {
        (None, None)
    };

    let mut plan = GenerationPlan::compile(PlanInputs {
        schema: &schema,
        classifications: &classifications,
        insertion_order: &filtered_order,
        deferred_edges: deferred,
        default_row_count: row_count,
        table_row_overrides: &table_row_overrides,
        seed,
        base_time,
        column_overrides: &column_overrides,
        distribution_profiles: dist_profiles.as_deref(),
        locked_version,
    });
    plan.locale = match &restored_lock {
        Some(lf) => lf.config.locale.unwrap_or_default(),
        None => args
            .locale
            .or_else(|| config.as_ref().and_then(|c| c.generate.locale))
            .unwrap_or_default(),
    };

    if let Some(selected) = &scenario {
        selected
            .definition
            .apply(&mut plan, introspected)
            .with_context(|| format!("Invalid scenario '{}'", selected.name))?;
    }
    // A short relation path can multiply into millions of rows. Validate the
    // resolved counts before the engine allocates any child pools.
    if orm.is_some() {
        if let Some(table) = plan
            .table_plans
            .iter()
            .find(|t| t.row_count > 1_000_000 && plan.scenario.contains_key(&t.table_name))
        {
            bail!(
                "The fixture would generate {} rows for {}, above the limit of 1000000. Reduce the parent or relation count.",
                table.row_count, table.table_name
            );
        }
    }
    let parent_locks =
        seedkit_core::generate::existing::load(&mut plan, introspected, &external, &db_url).await?;
    if let Some(time) = as_of.filter(|_| restored_lock.is_none()) {
        for table in plan.table_plans.iter().filter(|t| t.row_count > 0) {
            let columns = &schema.tables[&table.table_name].columns;
            for field in &table.column_plans {
                if field.null_probability == 1.0
                    || !matches!(
                        field.strategy,
                        GenerationStrategy::SemanticProvider
                            | GenerationStrategy::Correlated { .. }
                    )
                {
                    continue;
                }
                if let Some(reason) =
                    time_range_error(schema.database_type, &columns[&field.column_name], time)
                {
                    bail!(
                        "Invalid --as-of for {}.{}. {reason}.",
                        table.table_name,
                        field.column_name
                    );
                }
            }
        }
    }
    if let Some(lf) = &restored_lock {
        if parent_locks != lf.existing_parents && !args.force {
            bail!("Existing parent keys have changed since seedkit.lock was written. Run with --force to use the current keys.");
        }
    }

    // Preserve current snapshots on replay, but upgrade unversioned locks
    // so later runs can detect changes to defaults and generated expressions.
    let save_lock = args.force || restored_lock.as_ref().is_none_or(|lf| lf.lock_version == 0);
    let lock_config = save_lock.then(|| LockConfig {
        subset,
        default_row_count: row_count,
        table_row_overrides,
        ai_enabled: use_ai
            || restored_lock
                .as_ref()
                .is_some_and(|lf| lf.config.ai_enabled),
        include_tables: include,
        exclude_tables: exclude,
        break_cycle_at: Some(cycle_break_hints),
        locale: (plan.locale != Default::default()).then_some(plan.locale),
        ai_classifications: ai_cache,
        column_overrides: if column_overrides.is_empty() {
            None
        } else {
            Some(
                column_overrides
                    .iter()
                    .filter_map(|(k, cfg)| {
                        seedkit_core::lock::types::ColumnOverrideLock::capture(cfg)
                            .map(|saved| (k.clone(), saved))
                    })
                    .collect(),
            )
        },
    });
    Ok(Prepared {
        plan,
        skipped_ai: requested_ai && !allow_ai,
        schema,
        db_url,
        original_schema,
        orm,
        target: None,
        parent_locks,
        lock_config,
        scenario,
    })
}

fn table_list(schema: &DatabaseSchema) -> String {
    let mut names: Vec<&str> = schema.tables.keys().map(String::as_str).collect();
    names.sort_unstable();
    names.join(", ")
}

/// Config entries that name tables or columns missing from the schema. They
/// may belong to another environment, so they warn instead of failing.
fn config_warnings(
    config: &seedkit_core::config::SeedKitConfig,
    schema: &DatabaseSchema,
) -> Vec<String> {
    let missing = |table: &String| !schema.tables.contains_key(table);
    let generate = &config.generate;
    let listed = [
        ("include", generate.include.iter().flatten()),
        ("exclude", generate.exclude.iter().flatten()),
    ];
    let mut warnings: Vec<String> = listed
        .into_iter()
        .flat_map(|(key, names)| {
            names.filter(|t| missing(t)).map(move |t| {
                format!(
                    "seedkit.toml: [generate] {key} names table '{t}', which is not in this schema"
                )
            })
        })
        .collect();
    warnings.extend(
        config
            .tables
            .keys()
            .filter(|t| missing(t))
            .map(|t| format!("seedkit.toml: [tables.{t}] does not match a table in this schema")),
    );
    warnings.extend(config.validate_against_schema(schema));
    warnings
}

// The lock lives in the working directory. Keep relative inputs portable, including
// an absolute input that shares an ancestor with the project directory.
fn profile_lock_path(path: &Path) -> Result<std::path::PathBuf> {
    if path.is_absolute() {
        let dir = std::env::current_dir()?;
        for (levels, ancestor) in dir.ancestors().enumerate() {
            if let Ok(suffix) = path.strip_prefix(ancestor) {
                let mut relative = std::path::PathBuf::new();
                relative.extend(std::iter::repeat_n("..", levels));
                return Ok(relative.join(suffix));
            }
        }
    }
    Ok(path.to_owned())
}

// Limit reset advice to appending data. A uniqueness violation while
// replacing rows would not be fixed by repeating the reset.
fn insert_error(error: seedkit_core::error::SeedKitError) -> anyhow::Error {
    if let seedkit_core::error::SeedKitError::InsertFailed {
        table,
        source,
        message,
        ..
    } = &error
    {
        if source
            .as_database_error()
            .is_some_and(|db| db.is_unique_violation())
        {
            return anyhow::anyhow!(
                "Insert failed on {table}: {}.\n\
                 To replace existing rows, preview `seedkit reset --dry-run` with the same database and fixture options.\n\
                 `seedkit reset` deletes all rows in the selected tables.",
                message
            );
        }
    }
    error.into()
}

pub async fn run(args: &GenerateArgs) -> Result<()> {
    if args.output.as_deref() == Some("direct") && args.options.source.schema_file.is_some() {
        return Err(super::database::needs_database("--output direct"));
    }
    let csv_dir = args.csv_directory();
    if let Some(dir) = csv_dir {
        if !matches!(args.format, Some(OutputFormat::Csv)) {
            bail!(
                "--output {} is a directory. Add --format csv to write one CSV file per table.",
                dir.display()
            );
        }
    }
    if args.include_keys
        && (args.output.as_deref() == Some("direct")
            || !matches!(args.output_format(), OutputFormat::Json | OutputFormat::Csv))
    {
        bail!(
            "--include-keys applies to JSON and CSV exports. SQL exports and direct inserts leave these keys to the database."
        );
    }
    let mut prepared = prepare(&args.options).await?;
    if args.output.as_deref() == Some("direct") {
        prepared.connect(&args.options).await?;
    }
    let (plan, schema, db_url) = (&prepared.plan, &prepared.schema, prepared.db_url());

    // Phase 3: Generate data
    let total_rows = plan.total_rows();
    let pb3 = ProgressBar::new(total_rows as u64);
    pb3.set_style(
        ProgressStyle::default_bar()
            .template("{spinner:.cyan} [3/4] {msg} {bar:40.cyan/dim} {pos}/{len} ({eta})")
            .unwrap()
            .progress_chars("█▓░"),
    );

    pb3.set_message("Generating data...");
    let is_direct = args.output.as_deref() == Some("direct");
    let use_copy = args.copy
        && schema.database_type == DatabaseType::PostgreSQL
        && matches!(args.output_format(), OutputFormat::Sql);
    if args.copy && !use_copy {
        eprintln!("Warning: --copy applies only to PostgreSQL SQL output; ignoring it");
    }

    if is_direct && engine::can_stream(plan) {
        pb3.set_style(
            ProgressStyle::default_bar()
                .template("{spinner:.cyan} [3–4/4] {msg} {bar:40.cyan/dim} {pos}/{len} ({eta})")?
                .progress_chars("█▓░"),
        );
        pb3.set_message("Generating and inserting data...");
        let progress = |current: usize, _total: usize| pb3.set_position(current as u64);
        let copied = output::direct::insert_plan(plan, schema, db_url, use_copy, Some(&progress))
            .await
            .map_err(insert_error)?;
        if use_copy && !copied {
            eprintln!("Using INSERT to preserve key mapping, defaults or row security.");
        }
        pb3.finish_with_message(format!("Inserted ✓ ({total_rows} rows)"));
        eprintln!(
            "\n✓ Inserted {total_rows} rows across {} tables into {}",
            plan.table_plans.len(),
            schema.database_type
        );
        return prepared.write_lock();
    }
    if !is_direct
        && csv_dir.is_none()
        && (args.output.is_some() || total_rows > 1000)
        && engine::can_stream(plan)
    {
        use output::ExportFormat;
        let format = match args.output_format() {
            OutputFormat::Sql if use_copy => ExportFormat::PostgresCopy,
            OutputFormat::Sql => ExportFormat::Sql,
            OutputFormat::Json => ExportFormat::Json,
            OutputFormat::Csv => ExportFormat::Csv,
        };
        let write = |writer: &mut BufWriter<File>| {
            output::write_plan_with_keys(
                writer,
                plan,
                schema,
                format,
                args.include_keys,
                Some(&|_, count, _| pb3.set_position(count as u64)),
            )?;
            Ok(())
        };
        match args.output.as_deref() {
            Some(path) => publish(Path::new(path), write)?,
            None => {
                // Don't leak half a script to a pipe on a late generation error.
                use std::io::Seek;
                let mut writer = BufWriter::new(tempfile::tempfile()?);
                write(&mut writer)?;
                writer.flush()?;
                let file = writer.get_mut();
                file.rewind()?;
                std::io::copy(file, &mut std::io::stdout().lock())?;
            }
        }
        pb3.finish_with_message(format!("Generating data... ✓ ({total_rows} rows)"));
        if let Some(path) = &args.output {
            eprintln!(
                "\n✓ Generated {total_rows} rows across {} tables → {path}",
                plan.table_plans.len()
            );
        }
        return prepared.write_lock();
    }

    let mut data = engine::execute_plan(
        plan,
        schema,
        Some(&|_table, current, _total| {
            pb3.set_position(current as u64);
        }),
    )?;
    if args.include_keys {
        output::add_assigned_keys_to_data(&mut data, schema, plan.sequence_offset)?;
    }

    pb3.finish_with_message(format!("Generating data... ✓ ({} rows)", total_rows));

    // Phase 4: Output
    if is_direct {
        // Direct database insertion
        let pb4 = ProgressBar::new(total_rows as u64);
        pb4.set_style(
            ProgressStyle::default_bar()
                .template("{spinner:.cyan} [4/4] {msg} {bar:40.cyan/dim} {pos}/{len} ({eta})")
                .unwrap()
                .progress_chars("█▓░"),
        );

        pb4.set_message("Inserting into database...");
        let progress = |current: usize, _total: usize| pb4.set_position(current as u64);
        let copied = use_copy
            && output::direct::try_postgres_copy(&data, schema, db_url, Some(&progress))
                .await
                .map_err(insert_error)?;
        if !copied {
            if use_copy {
                eprintln!("Using INSERT to preserve key mapping, defaults or row security.");
            }
            output::direct::insert_direct_with_offset(
                &data,
                schema,
                db_url,
                plan.sequence_offset,
                Some(&progress),
            )
            .await
            .map_err(insert_error)?;
        }
        pb4.finish_with_message(format!(
            "Inserting into database... ✓ ({} rows)",
            total_rows
        ));
        eprintln!(
            "\n✓ Inserted {} rows across {} tables into {}",
            total_rows,
            data.tables.len(),
            schema.database_type,
        );
    } else {
        let pb4 = ProgressBar::new_spinner();
        pb4.set_style(
            ProgressStyle::default_spinner()
                .template("{spinner:.cyan} [4/4] {msg}")
                .unwrap(),
        );

        match &args.output {
            Some(path) if csv_dir.is_some() => {
                pb4.set_message(format!("Writing to {}...", path));
                let files = output::csv::write_csv_dir(Path::new(path), &data)?;
                pb4.finish_with_message(format!("Writing to {}... ✓", path));
                eprintln!(
                    "\n✓ Generated {} rows across {} tables → {} files in {}",
                    total_rows,
                    data.tables.len(),
                    files.len(),
                    path
                );
            }
            Some(path) => {
                pb4.set_message(format!("Writing to {}...", path));
                publish(Path::new(path), |writer| {
                    write_output(writer, args, &data, schema, plan.sequence_offset)?;
                    Ok(())
                })?;

                pb4.finish_with_message(format!("Writing to {}... ✓", path));
                eprintln!(
                    "\n✓ Generated {} rows across {} tables → {}",
                    total_rows,
                    data.tables.len(),
                    path
                );
            }
            None => {
                // Write to stdout
                pb4.set_message("Writing to stdout...");
                let stdout = std::io::stdout();
                let mut writer = BufWriter::new(stdout.lock());

                write_output(&mut writer, args, &data, schema, plan.sequence_offset)?;

                pb4.finish_with_message("Writing to stdout... ✓");
            }
        }
    }

    prepared.write_lock()
}

/// Enhance rule-based classifications with LLM analysis.
///
/// Sends the schema to the configured LLM provider, caches the response,
/// and merges the results (LLM overrides only for `Unknown` columns).
async fn enhance_with_llm(
    rule_classifications: &BTreeMap<(String, String), SemanticType>,
    schema: &DatabaseSchema,
    model_override: Option<&str>,
) -> Result<(
    BTreeMap<(String, String), SemanticType>,
    Option<BTreeMap<String, BTreeMap<String, SemanticType>>>,
)> {
    let provider = llm::client::LlmProvider::from_env(model_override)
        .context("--ai flag requires an LLM API key")?;

    // Ask only about the columns the rules could not place; the merge keeps
    // rule-based types for every other column.
    let targets: Vec<ClassificationTarget> = rule_classifications
        .iter()
        .filter(|(_, semantic)| **semantic == SemanticType::Unknown)
        .filter_map(|((table, column), _)| {
            let col = schema.tables.get(table)?.columns.get(column)?;
            (!col.is_generated).then(|| ClassificationTarget::new(table, column, &col.raw_type))
        })
        .collect();
    if targets.is_empty() {
        eprintln!("Every column already has a semantic type; skipping LLM classification");
        return Ok((rule_classifications.clone(), None));
    }
    let requested: String = targets
        .iter()
        .map(|t| format!("{}.{}\n", t.table, t.column))
        .collect();
    let cache_key = provider.cache_key(&format!("{}\n{requested}", compute_schema_hash(schema)));

    // Check cache first
    let response = if let Some(cached) = llm::client::load_cached_response(&cache_key) {
        eprintln!("Using cached LLM classification (schema unchanged)");
        cached
    } else {
        eprintln!(
            "Asking {} to classify {} columns...",
            provider.model(),
            targets.len()
        );
        let ddl = llm::prompt::schema_to_compact_ddl(schema);
        let provider = &provider;
        let resp = llm::classify::classify_columns(&ddl, &targets, |prompt| async move {
            provider.classify(&prompt).await
        })
        .await
        .context("LLM classification request failed")?;
        llm::client::save_cached_response(&cache_key, &resp);
        resp
    };

    let merged = llm::parse::merge_classifications(rule_classifications, &response);
    let cache = llm::parse::build_ai_classification_cache(rule_classifications, &merged);
    let ai_cache = if cache.is_empty() { None } else { Some(cache) };

    Ok((merged, ai_cache))
}

/// Let the CLI suggest a retry for the command the user actually ran.
#[derive(Debug)]
pub struct LockDrift(seedkit_core::check::DriftReport);

impl std::fmt::Display for LockDrift {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "Schema has changed since {} was created.\n{}",
            lock::LOCK_FILE_NAME,
            self.0.summary()
        )
    }
}

pub(super) fn read_verified_lock(schema: &DatabaseSchema, force: bool) -> Result<LockFile> {
    let lock_path = Path::new(lock::LOCK_FILE_NAME);
    if !lock_path.exists() {
        bail!(
            "No {} found in current directory. Run `seedkit generate` first to create one.",
            lock::LOCK_FILE_NAME
        );
    }
    let lf = lock::read_lock_file(lock_path)?;

    if !force {
        let report = seedkit_core::check::check_lock(&lf, schema);
        if report.has_drift {
            bail!(LockDrift(report));
        }
    }
    Ok(lf)
}

/// Restore AI classifications from a lock file into the classification map.
#[allow(clippy::type_complexity)]
pub(super) fn restore_ai_from_lock(
    rule_classifications: &BTreeMap<(String, String), SemanticType>,
    lock_file: &LockFile,
) -> (
    BTreeMap<(String, String), SemanticType>,
    Option<BTreeMap<String, BTreeMap<String, SemanticType>>>,
) {
    let mut merged = rule_classifications.clone();

    if let Some(ref ai_cache) = lock_file.config.ai_classifications {
        for (table, columns) in ai_cache {
            for (column, semantic_type) in columns {
                let key = (table.clone(), column.clone());
                // Only apply AI classification if rule engine says Unknown
                if merged.get(&key).copied().unwrap_or(SemanticType::Unknown)
                    == SemanticType::Unknown
                {
                    merged.insert(key, *semantic_type);
                }
            }
        }
    }

    (merged, lock_file.config.ai_classifications.clone())
}

/// Stage regular files in their destination directory. Preserve the behavior
/// of symlinks, pipes and devices rather than replacing them with files.
fn publish(path: &Path, write: impl FnOnce(&mut BufWriter<File>) -> Result<()>) -> Result<()> {
    let metadata = match path.symlink_metadata() {
        Ok(m) if !m.is_file() => {
            let mut writer = BufWriter::new(File::create(path)?);
            write(&mut writer)?;
            return Ok(writer.flush()?);
        }
        Ok(m) => Some(m),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => None,
        Err(e) => return Err(e.into()),
    };
    let parent = path
        .parent()
        .filter(|d| !d.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    let mut builder = tempfile::Builder::new();
    builder.prefix(".seedkit-");
    #[cfg(unix)]
    if metadata.is_none() {
        // Match File::create for new exports. Let the kernel apply the umask.
        // Keep replacements private until we restore the destination mode.
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(std::fs::Permissions::from_mode(0o666));
    }
    let (file, temp) = builder
        .tempfile_in(parent)
        .with_context(|| format!("Failed to create output file: {}", path.display()))?
        .into_parts();
    let mut writer = BufWriter::new(file);
    write(&mut writer)?;
    writer.flush()?;
    if let Some(m) = metadata {
        if m.permissions().readonly() {
            bail!("Output file {} is read-only", path.display());
        }
        writer.get_ref().set_permissions(m.permissions())?;
    }
    drop(writer);
    temp.persist(path)
        .with_context(|| format!("Failed to replace {}", path.display()))?;
    Ok(())
}

fn write_output<W: Write>(
    writer: &mut W,
    args: &GenerateArgs,
    data: &engine::GeneratedData,
    schema: &DatabaseSchema,
    offset: u64,
) -> seedkit_core::error::Result<()> {
    match args.output_format() {
        OutputFormat::Sql if args.copy && schema.database_type == DatabaseType::PostgreSQL => {
            output::sql::write_postgres_copy_with_offset(writer, data, schema, offset)
        }
        OutputFormat::Sql => output::sql::write_sql_with_offset(writer, data, schema, offset),
        OutputFormat::Json => output::json::write_json(writer, data),
        OutputFormat::Csv => output::csv::write_csv(writer, data),
    }?;
    // BufWriter discards errors during drop. Finish before reporting success
    // or replacing the lock for an export that may never reach the reader.
    writer
        .flush()
        .map_err(|source| seedkit_core::error::SeedKitError::Output {
            message: "flushing generated output".into(),
            source,
        })
}

#[cfg(test)]
mod output_tests {
    use super::*;
    use clap::Parser;
    use seedkit_core::generate::value::Value;

    #[test]
    fn final_buffered_write_errors_are_returned() {
        struct Broken;
        impl Write for Broken {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                Err(std::io::ErrorKind::BrokenPipe.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let data = engine::GeneratedData {
            tables: Default::default(),
            deferred_updates: vec![],
        };
        let schema = DatabaseSchema::new(DatabaseType::SQLite, "test".into());
        let args = GenerateArgs::parse_from(["seedkit"]);
        let err = write_output(&mut BufWriter::new(Broken), &args, &data, &schema, 0).unwrap_err();
        assert!(err.to_string().contains("flushing generated output"));
    }

    #[test]
    fn copy_to_stdout_emits_default_inserts_and_copy_blocks() {
        let args = GenerateArgs::parse_from(["seedkit", "--copy"]);
        let data = engine::GeneratedData {
            tables: [
                ("roles".into(), vec![Default::default()]),
                (
                    "members".into(),
                    vec![[("role_id".into(), Value::Int(1))].into_iter().collect()],
                ),
            ]
            .into_iter()
            .collect(),
            deferred_updates: vec![],
        };
        let schema = DatabaseSchema::new(DatabaseType::PostgreSQL, "test".into());
        let mut output = Vec::new();
        write_output(&mut output, &args, &data, &schema, 0).unwrap();
        let sql = String::from_utf8(output).unwrap();
        assert!(sql.contains("INSERT INTO \"roles\" DEFAULT VALUES;"));
        assert!(sql.contains("COPY \"members\" (\"role_id\") FROM stdin;"));
    }
}
