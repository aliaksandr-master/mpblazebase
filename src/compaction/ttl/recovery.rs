//! TTL deletion history and recovery for opt-in local partitions.
//!
//! ```
//! use mpblaze_base::{PartitionId, Result, compaction::ttl::recovery::{
//!     OperationId, RecoveryControl, RestoreReport, RestoreTarget,
//! }};
//! fn restore_rule<T: RecoveryControl>(control: &T, id: PartitionId) -> Result<RestoreReport> {
//!     control.restore(id, RestoreTarget::Rule {
//!         name: "expired".into(), policy_revision: 1, through: OperationId(42),
//!     })
//! }
//! ```

use std::num::NonZeroUsize;

use crate::{CommitSeq, Key, PartitionId, Result};

/// TTL deletion operation, unique within a partition.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct OperationId(pub CommitSeq);

/// One rule's contribution to a deletion operation.
pub struct RuleMatch {
    /// Rule index in the policy at the operation's revision.
    pub index: usize,
    /// Rule name, if assigned.
    pub name: Option<String>,
    /// Number of matching rows; matches can overlap between rules.
    pub matched_rows: u64,
    /// Exclusive UTC deadline in nanoseconds: the first instant restoration is
    /// no longer permitted by this rule. `None` grants no restoration by this rule.
    pub restore_until_utc_ns: Option<i64>,
}

/// One published TTL deletion operation.
pub struct DeletionEvent {
    /// Partition-local operation identifier.
    pub operation: OperationId,
    /// Policy revision used for selection.
    pub policy_revision: u64,
    /// Publication time in UTC nanoseconds since the Unix epoch.
    pub published_utc_ns: i64,
    /// Number of unique deleted rows.
    pub deleted_rows: u64,
    /// Bytes retained for recovery.
    pub retained_bytes: u64,
    /// Matched rules and their individual retention deadlines.
    pub rules: Vec<RuleMatch>,
}

/// Scope of a TTL restoration.
pub enum RestoreTarget {
    /// Restore rows from one operation.
    Operation(OperationId),
    /// Restore matches for a named rule and revision through an inclusive operation.
    Rule {
        /// Rule name.
        name: String,
        /// Revision containing the rule.
        policy_revision: u64,
        /// Inclusive upper bound on operations.
        through: OperationId,
    },
    /// Restore a versioned key from one operation.
    Key {
        /// Deletion operation.
        operation: OperationId,
        /// Versioned row key.
        key: Key,
    },
    /// Restore one append-only occurrence from one operation.
    Occurrence {
        /// Deletion operation.
        operation: OperationId,
        /// Original committed sequence.
        commit_seq: CommitSeq,
        /// Operation index within the committed sequence.
        op_index: u32,
    },
}

/// Counts of rows considered for restoration.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct RestoreReport {
    /// Rows restored.
    pub restored: u64,
    /// Rows skipped due to conflicts with newer state.
    pub skipped_conflict: u64,
    /// Rows skipped because retention expired.
    pub skipped_expired: u64,
    /// Rows already restored.
    pub skipped_already_restored: u64,
    /// Rows without a recovery window because recovery was disabled.
    pub skipped_unrecoverable: u64,
}

/// Partition-scoped TTL history and recovery operations.
pub trait RecoveryControl {
    /// List deletion operations in ascending order, exclusively after the cursor.
    /// Each operation appears once, with at most `limit` events returned.
    ///
    /// # Errors
    /// Reports an unknown partition, invalid cursor or history read failure.
    fn history(
        &self,
        id: PartitionId,
        after: Option<OperationId>,
        limit: NonZeroUsize,
    ) -> Result<Vec<DeletionEvent>>;

    /// Restore only TTL-deleted rows. Check retention immediately before commit;
    /// never alter newer versions or explicit point or range deletions. A rule
    /// target uses that rule's window; other targets use any open matching window.
    /// Retrying is idempotent. Restored rows retain protection from every matching
    /// TTL rule until released or their version changes.
    ///
    /// # Errors
    /// Reports an invalid target, partition or failure to commit restoration.
    /// Corruption of live recovery data returns `Error::Corrupt`.
    fn restore(&self, id: PartitionId, target: RestoreTarget) -> Result<RestoreReport>;

    /// Release TTL protection for rows restored from this operation.
    ///
    /// # Errors
    /// Reports an unknown operation or failure to update protection.
    fn release_protection(&self, id: PartitionId, operation: OperationId) -> Result<()>;

    /// Purge expired retained data using the engine's current time.
    ///
    /// # Errors
    /// Reports an unknown partition or failure to purge retained data.
    fn purge_expired(&self, id: PartitionId) -> Result<()>;
}
