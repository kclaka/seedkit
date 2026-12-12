use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::classify::semantic::SemanticType;
use crate::config::{ColumnConfig, FixtureValue};
use crate::schema::types::DatabaseSchema;

/// The seedkit.lock file structure for deterministic reproducibility.
///
/// When `seedkit generate` runs, it writes this lock file. A teammate
/// can run `seedkit generate --from-lock` to reproduce the exact same
/// dataset. If the schema has changed, SeedKit warns and requires
/// `--force` to regenerate.
///
/// # Merge conflicts
///
/// Treat `seedkit.lock` exactly like `package-lock.json`. If there is a
/// merge conflict, **do not** attempt to resolve it by hand. Instead:
///
/// ```bash
/// git checkout --ours seedkit.lock
/// seedkit generate --force
/// ```
///
/// This regenerates a clean lock file from the current schema.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockFile {
    /// Unversioned locks (0) predate default and generated expression checks.
    #[serde(default)]
    pub lock_version: u32,
    /// SHA256 hash of the introspected schema (serialized JSON).
    pub schema_hash: String,
    /// Random seed used for generation.
    pub seed: u64,
    #[serde(default = "crate::generate::random::GeneratorVersion::legacy")]
    pub generator_version: crate::generate::random::GeneratorVersion,
    /// SeedKit version that generated this lock file.
    pub seedkit_version: String,
    /// Generation configuration.
    pub config: LockConfig,
    /// Selected fixture definition, including counts and relationship scopes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scenario: Option<crate::generate::scenario::NamedScenario>,
    /// Full schema snapshot for detailed drift detection.
    ///
    /// Stored so that `seedkit check` can produce actionable, column-level
    /// drift reports (new tables, removed columns, type changes) instead of
    /// a bare "schema hash changed" boolean.
    pub schema_snapshot: DatabaseSchema,
    /// Pinned base timestamp for deterministic temporal generation.
    /// Stored as ISO 8601 string (e.g., "2025-06-15T12:00:00").
    pub base_time: String,
    /// Only the source relationships and fingerprints are saved, never the key values.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub existing_parents: Vec<crate::generate::existing::LockedParent>,
    /// Timestamp when the lock file was created.
    pub created_at: String,
}

/// Configuration captured in the lock file for reproducible generation.
///
/// Uses `BTreeMap` (not `HashMap`) for `table_row_overrides` to guarantee
/// deterministic alphabetical key ordering in the serialized JSON. This
/// ensures `seedkit.lock` diffs are clean and byte-for-byte reproducible.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LockConfig {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub subset: Option<crate::sample::ProfileSource>,
    /// Default row count per table.
    pub default_row_count: usize,
    /// Per-table row count overrides. BTreeMap for deterministic JSON ordering.
    pub table_row_overrides: BTreeMap<String, usize>,
    /// Whether AI was used.
    pub ai_enabled: bool,
    /// Tables that were included (empty = all).
    pub include_tables: Vec<String>,
    /// Tables that were excluded.
    pub exclude_tables: Vec<String>,
    /// Cached AI classifications from the `--ai` pass.
    ///
    /// When `--ai` is used, the LLM's final merged classification results are
    /// stored here so that `--from-lock` can restore them without re-querying
    /// the API. LLMs are non-deterministic — the same schema could produce
    /// slightly different classifications on a second call, silently breaking
    /// downstream reproducibility.
    ///
    /// Structure: table_name → (column_name → SemanticType).
    /// `None` when AI was not used. BTreeMap for deterministic JSON ordering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ai_classifications: Option<BTreeMap<String, BTreeMap<String, SemanticType>>>,

    /// Custom column value lists captured from seedkit.toml at generation time.
    ///
    /// Stored so that `--from-lock` can reproduce value list configurations
    /// even if seedkit.toml has changed since the lock was created.
    /// BTreeMap for deterministic JSON ordering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub column_overrides: Option<BTreeMap<String, ColumnOverrideLock>>,

    /// `[graph] break_cycle_at` hints that chose the deferred foreign keys.
    ///
    /// Replay uses these instead of the current seedkit.toml. `None` in locks
    /// written before SeedKit recorded them; replay then reads the config.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub break_cycle_at: Option<Vec<String>>,

    /// Locale of the run. `None` means English, the default, which keeps
    /// English locks unchanged.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub locale: Option<crate::generate::locale::Locale>,
}

/// Column override captured in the lock file.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ColumnOverrideLock {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub values: Option<Vec<FixtureValue>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub weights: Option<Vec<f64>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub range: Option<[f64; 2]>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub semantic: Option<SemanticType>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub null_rate: Option<f64>,
}

impl ColumnOverrideLock {
    /// The settings that shape generation, or `None` when nothing is set.
    pub fn capture(config: &ColumnConfig) -> Option<Self> {
        let saved = Self {
            values: config.values.clone(),
            weights: config.weights.clone(),
            pattern: config.pattern.clone(),
            range: config.range,
            semantic: config.semantic,
            null_rate: config.null_rate,
        };
        let any = saved.values.is_some()
            || saved.pattern.is_some()
            || saved.range.is_some()
            || saved.semantic.is_some()
            || saved.null_rate.is_some();
        any.then_some(saved)
    }
}

impl From<&ColumnOverrideLock> for ColumnConfig {
    fn from(saved: &ColumnOverrideLock) -> Self {
        Self {
            values: saved.values.clone(),
            weights: saved.weights.clone(),
            pattern: saved.pattern.clone(),
            range: saved.range,
            semantic: saved.semantic,
            null_rate: saved.null_rate,
            custom: None,
        }
    }
}

impl LockFile {
    pub fn new(
        schema_hash: String,
        seed: u64,
        base_time: chrono::NaiveDateTime,
        config: LockConfig,
        schema: DatabaseSchema,
    ) -> Self {
        Self {
            lock_version: 1,
            schema_hash,
            seed,
            generator_version: Default::default(),
            seedkit_version: env!("CARGO_PKG_VERSION").to_string(),
            config,
            scenario: None,
            schema_snapshot: schema,
            existing_parents: Vec::new(),
            base_time: base_time.format("%Y-%m-%dT%H:%M:%S%.f").to_string(),
            created_at: chrono::Utc::now().to_rfc3339(),
        }
    }

    /// Parse the stored base_time back to NaiveDateTime.
    pub fn parse_base_time(&self) -> Option<chrono::NaiveDateTime> {
        chrono::NaiveDateTime::parse_from_str(&self.base_time, "%Y-%m-%dT%H:%M:%S%.f").ok()
    }
}
