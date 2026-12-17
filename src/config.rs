//! Config contracts.

use super::Result;

pub(crate) const MAX_CONFIG_BYTES: usize = 4 * 1024 * 1024;

/// Source configuration with a version for reload coordination.
#[derive(Clone, Debug)]
pub struct Settings {
    pub root: std::path::PathBuf,
    pub version: u64,
    pub toml: String,
}

/// Generates and reloads table settings.
pub trait Control {
    /// # Errors
    /// Rejects a descriptor that cannot be represented in the configuration format.
    fn generate(&self) -> Result<Settings>;
    /// # Errors
    /// Rejects malformed or incompatible settings without replacing the active binding.
    fn reload(&self, settings: &Settings) -> Result<()>;
}

/// Per-table admission and scheduling limits.
pub struct Limits {
    pub queue_bytes: usize,
    pub batch_rows: usize,
    pub max_delay: std::time::Duration,
    pub cache_bytes: usize,
    pub scratch_bytes: usize,
    pub compaction_bytes: usize,
}

/// Operational choices independent of the persistent schema.
pub struct Policy {
    pub limits: Limits,
    pub storage: super::storage::Profile,
    pub writers: super::process::Profile,
    pub compaction: super::compaction::Policy,
    pub sync: super::commit::SyncPolicy,
}
