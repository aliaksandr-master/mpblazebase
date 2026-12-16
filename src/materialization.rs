//! Materialization contracts.

use super::{CommitSeq, Result};

/// Tracks the materialized prefix of a view.
pub trait Materializer {
    /// # Errors
    /// Reports missing views, inaccessible source snapshots or failed publication.
    fn refresh(&self, view: &str, through: CommitSeq) -> Result<()>;
    /// # Errors
    /// Reports unavailable or inconsistent progress information.
    fn progress(&self, view: &str) -> Result<CommitSeq>;
}

/// Materialization scheduling policy.
pub enum Policy {
    Disabled,
    OnSeal,
    OnCompaction,
    Incremental,
}
