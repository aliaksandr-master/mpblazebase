//! Mutation contracts.

use super::{CommitSeq, Key};

/// Half-open key interval.
#[derive(Clone)]
pub struct Range {
    pub start: Key,
    pub end: Key,
}

/// Winner ordering: revision, commit sequence, then operation index.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct Version {
    pub revision: u64,
    pub commit_seq: CommitSeq,
    pub op_index: u32,
}

/// Proof required to skip merging a covered range at a snapshot.
pub struct Coverage {
    pub range: Range,
    pub through: CommitSeq,
    pub no_read_overlaps: bool,
    pub no_later_changes: bool,
}
