use rand::{RngCore, SeedableRng};
use rand_chacha::ChaCha12Rng;
use rand_xoshiro::Xoshiro256PlusPlus;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Locks pin the random streams and the generation rules that consume them.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum GeneratorVersion {
    SequentialV1,
    FieldsV2,
    /// Scale sampled ratios from each parent's resolved count.
    RatiosV3,
    /// Retain V3 counts and apply constraint-aware generation.
    ConstraintsV4,
    /// Match providers to storage types and use the expanded naming rules.
    SemanticsV5,
    /// Bounded numeric domains, independently keyed portable field streams and
    /// column orders written with `IS NULL` guards.
    DomainsV6,
    /// Apply the checks released generators left to the database: column
    /// orders that allow equal values and minimum lengths written with `>=`.
    ChecksV7,
    /// Product names, real city names for a city column that stands alone,
    /// and PostgreSQL bit strings from a schema file at their declared length.
    NamesV8,
    /// Gender, SSN, IBAN and payment card columns.
    #[default]
    IdentifiersV9,
}

impl GeneratorVersion {
    pub fn uses_constraints(self) -> bool {
        matches!(
            self,
            Self::ConstraintsV4
                | Self::SemanticsV5
                | Self::DomainsV6
                | Self::ChecksV7
                | Self::NamesV8
                | Self::IdentifiersV9
        )
    }

    pub fn uses_semantics_v5(self) -> bool {
        matches!(
            self,
            Self::SemanticsV5
                | Self::DomainsV6
                | Self::ChecksV7
                | Self::NamesV8
                | Self::IdentifiersV9
        )
    }

    /// Bounded numeric domains and independently keyed field streams.
    pub fn uses_domains_v6(self) -> bool {
        matches!(
            self,
            Self::DomainsV6 | Self::ChecksV7 | Self::NamesV8 | Self::IdentifiersV9
        )
    }

    /// Extended CHECK readings and typed bit, time-with-zone and YEAR values.
    pub fn uses_checks_v7(self) -> bool {
        matches!(self, Self::ChecksV7 | Self::NamesV8 | Self::IdentifiersV9)
    }

    /// Product names, lone city columns drawn from the address data, and
    /// schema-file bit strings at their declared length.
    pub fn uses_names_v8(self) -> bool {
        matches!(self, Self::NamesV8 | Self::IdentifiersV9)
    }

    /// Gender, SSN, IBAN and payment card columns get values of their kind.
    pub fn uses_identifiers_v9(self) -> bool {
        self == Self::IdentifiersV9
    }

    /// Whether generation applies a parsed check. Released generators left
    /// NULL-guarded column orders to the database, and compared the stored
    /// values of an order written through a reordering cast. domains-v6
    /// enforces the former and leaves the latter to the database.
    pub fn enforces(self, check: &crate::schema::types::ParsedCheck) -> bool {
        use crate::schema::types::ParsedCheck;
        match check {
            ParsedCheck::ColumnLessThan {
                reordering_cast: true,
                ..
            } => !self.uses_domains_v6(),
            ParsedCheck::ColumnLessThan {
                null_guard: true, ..
            } => self.uses_domains_v6(),
            _ => true,
        }
    }

    /// The reading of a check this generator applies, if it enforces one.
    /// Released generators keep the reading their locks were made with.
    pub fn rule(
        self,
        check: &crate::schema::types::CheckConstraint,
    ) -> Option<&crate::schema::types::ParsedCheck> {
        let reading = match self {
            Self::ChecksV7 | Self::NamesV8 | Self::IdentifiersV9 => {
                check.parsed.as_ref().or(check.extended.as_ref())
            }
            Self::DomainsV6 => check.parsed.as_ref(),
            _ => check.released.as_ref().or(check.parsed.as_ref()),
        };
        reading.filter(|p| self.enforces(p))
    }

    pub(crate) fn legacy() -> Self {
        Self::SequentialV1
    }
}

pub(super) struct RandomStreams {
    version: GeneratorVersion,
    seed: u64,
    legacy: ChaCha12Rng,
    fast: Xoshiro256PlusPlus,
    keys: Vec<u64>,
}

impl RngCore for RandomStreams {
    fn next_u32(&mut self) -> u32 {
        if self.version.uses_domains_v6() {
            self.fast.next_u32()
        } else {
            self.legacy.next_u32()
        }
    }
    fn next_u64(&mut self) -> u64 {
        if self.version.uses_domains_v6() {
            self.fast.next_u64()
        } else {
            self.legacy.next_u64()
        }
    }
    fn fill_bytes(&mut self, dest: &mut [u8]) {
        if self.version.uses_domains_v6() {
            self.fast.fill_bytes(dest)
        } else {
            self.legacy.fill_bytes(dest)
        }
    }
}

impl RandomStreams {
    pub fn new(seed: u64, version: GeneratorVersion) -> Self {
        Self {
            seed,
            version,
            legacy: ChaCha12Rng::seed_from_u64(seed),
            fast: Xoshiro256PlusPlus::seed_from_u64(seed),
            keys: Vec::new(),
        }
    }

    pub(super) fn field_key(&self, table: &str, domain: &str, name: &str) -> u64 {
        let mut hash = Sha256::new();
        hash.update(b"seedkit/domains-v6");
        hash.update(self.seed.to_le_bytes());
        for part in [table, domain, name] {
            hash.update((part.len() as u64).to_le_bytes());
            hash.update(part.as_bytes());
        }
        u64::from_le_bytes(hash.finalize()[..8].try_into().unwrap())
    }

    pub fn prepare(&mut self, table: &super::plan::TableGenerationPlan) {
        if self.version.uses_domains_v6() {
            self.keys = table
                .column_plans
                .iter()
                .map(|c| self.field_key(&table.table_name, "column", &c.column_name))
                .chain(
                    table
                        .correlation_groups
                        .iter()
                        .map(|g| self.field_key(&table.table_name, "group", &g.stream_name)),
                )
                .collect();
        }
    }

    pub fn field(
        &mut self,
        id: usize,
        table: &str,
        row: usize,
        attempt: usize,
        domain: &str,
        name: &str,
    ) -> &mut Self {
        if self.version.uses_domains_v6() {
            return self.keyed(self.keys[id], row, attempt);
        }
        self.stream(table, row, attempt, domain, name)
    }

    fn keyed(&mut self, key: u64, row: usize, attempt: usize) -> &mut Self {
        // SplitMix64 finalizer, with separate domains for row and retry counters.
        fn mix(x: u64) -> u64 {
            let x = (x ^ (x >> 30)).wrapping_mul(0xbf58476d1ce4e5b9);
            let x = (x ^ (x >> 27)).wrapping_mul(0x94d049bb133111eb);
            x ^ (x >> 31)
        }
        self.fast = Xoshiro256PlusPlus::seed_from_u64(mix(key
            ^ mix(row as u64)
            ^ mix((attempt as u64) ^ 0x9e3779b97f4a7c15)));
        self
    }

    /// V1 consumes a single stream in plan order. Later versions start an independent
    /// stream for each field or correlation group and each candidate retry.
    pub fn stream(
        &mut self,
        table: &str,
        row: usize,
        attempt: usize,
        domain: &str,
        name: &str,
    ) -> &mut Self {
        if self.version.uses_domains_v6() {
            return self.keyed(self.field_key(table, domain, name), row, attempt);
        }
        if self.version != GeneratorVersion::SequentialV1 {
            let mut hash = Sha256::new();
            hash.update(b"seedkit/fields-v2");
            hash.update(self.seed.to_le_bytes());
            hash.update((row as u64).to_le_bytes());
            hash.update((attempt as u64).to_le_bytes());
            for part in [table, domain, name] {
                hash.update((part.len() as u64).to_le_bytes());
                hash.update(part.as_bytes());
            }
            self.legacy = ChaCha12Rng::from_seed(hash.finalize().into());
        }
        self
    }
}
