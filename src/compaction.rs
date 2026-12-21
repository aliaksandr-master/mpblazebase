//! Compaction contracts.

pub mod ttl;

use super::{PartitionId, Result};

/// Compaction scheduling policy.
pub enum Policy {
    Automatic,
    Manual,
}

/// Maintenance operations for a partition.
pub trait Control {
    /// # Errors
    /// Reports insufficient reserve, stale input or failed publication.
    fn compact(&self, id: PartitionId, policy: Policy) -> Result<()>;
    /// # Errors
    /// Reports insufficient spare space or a failed move.
    fn defragment(&self, id: PartitionId) -> Result<()>;
    /// # Errors
    /// Reports conflicting owners, failed draining or failed final verification.
    fn seal(&self, id: PartitionId) -> Result<()>;
}
