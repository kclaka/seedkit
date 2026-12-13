use rand::{rngs::StdRng, SeedableRng};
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
    #[default]
    SemanticsV5,
}

impl GeneratorVersion {
    pub fn uses_constraints(self) -> bool {
        matches!(self, Self::ConstraintsV4 | Self::SemanticsV5)
    }

    pub fn uses_semantics_v5(self) -> bool {
        self == Self::SemanticsV5
    }

    pub(crate) fn legacy() -> Self {
        Self::SequentialV1
    }
}

pub(super) struct RandomStreams {
    version: GeneratorVersion,
    seed: u64,
    rng: StdRng,
}

impl RandomStreams {
    pub fn new(seed: u64, version: GeneratorVersion) -> Self {
        Self {
            version,
            seed,
            rng: StdRng::seed_from_u64(seed),
        }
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
    ) -> &mut StdRng {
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
            self.rng = StdRng::from_seed(hash.finalize().into());
        }
        &mut self.rng
    }
}
