//! Commit contracts.

use super::{CommitSeq, Result, Ticket};

/// Separately reported committed and durable prefixes.
pub struct Progress {
    pub accepted: Ticket,
    /// Highest contiguous durable ticket, independent of commit sequence.
    pub durable_through: Option<Ticket>,
    pub committed: CommitSeq,
    pub durable: CommitSeq,
}

/// Publishes copy-on-write generations serially per partition with two syncs and no WAL.
pub trait Publisher {
    /// # Errors
    /// Rejects stale ownership, invalid input and incomplete publication.
    fn publish(&self, through: Ticket) -> Result<CommitSeq>;
    /// # Errors
    /// Reports unavailable or inconsistent progress information.
    fn progress(&self) -> Result<Progress>;
    /// # Errors
    /// Reports failed tickets or a failed sync. Interrupted publication can have an unknown outcome.
    fn barrier(&self, through: Ticket) -> Result<Progress>;
}

/// How a writer schedules durable publication.
pub enum SyncPolicy {
    Auto,
    Explicit,
    Group {
        max_delay: std::time::Duration,
        max_bytes: usize,
    },
    Strict,
}
