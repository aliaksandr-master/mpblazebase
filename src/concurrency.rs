//! Snapshot lifetime and visibility contracts.
use super::{CommitSeq, Result};

/// A pinned snapshot guard, with committed visibility and root generation.
pub trait Snapshot {
    fn visible_through(&self) -> CommitSeq;
    fn partition(&self) -> super::PartitionId;
    fn generation(&self) -> u64;
}

/// Creates a snapshot tied to the source lifetime.
pub trait Snapshots {
    type Guard<'a>: Snapshot
    where
        Self: 'a;
    /// # Errors
    /// Reports an invalid generation or failure to pin the partition.
    fn snapshot(&self) -> Result<Self::Guard<'_>>;
}
