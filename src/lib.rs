//! Contracts for an embedded, partitioned analytical storage engine.
//!
//! See [`engine`] for strict and buffered storage with explicit visibility rules.

/// Stable identifier for a partition.
pub type PartitionId = u64;
/// A sequence assigned when a write becomes committed.
pub type CommitSeq = u64;
/// An accepted write ticket, ordered within its partition.
pub type Ticket = u64;
/// Encoded application key.
pub type Key = Vec<u8>;
/// Encoded application value.
pub type Value = Vec<u8>;
/// Classifiable contract failures for Rust callers and adapters.
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum Error {
    #[error("InvalidSchema")]
    InvalidSchema,
    #[error("ContractMismatch")]
    ContractMismatch,
    #[error("Unsupported")]
    Unsupported,
    #[error("Corrupt")]
    Corrupt,
    #[error("Conflict")]
    Conflict,
    #[error("Backpressure")]
    Backpressure,
    #[error("OutOfSpace")]
    OutOfSpace,
    #[error("Sealed")]
    Sealed,
    #[error("StaleOwner")]
    StaleOwner,
    #[error("InvalidSnapshot")]
    InvalidSnapshot,
    #[error("UnknownOutcome")]
    UnknownOutcome,
    #[error(transparent)]
    Io(#[from] std::io::Error),
}
/// Result returned by implementation interfaces.
pub type Result<T> = core::result::Result<T, Error>;

/// Schema contracts.
pub mod schema;

/// Partition contracts.
pub mod partition;

/// Storage contracts.
pub mod storage;

/// Layout contracts.
pub mod layout;

/// Commit contracts.
pub mod commit;

/// Write contracts.
pub mod write;

/// Concurrency contracts.
pub mod concurrency;

/// Mutation contracts.
pub mod mutation;

/// Query contracts.
pub mod query;

/// Compaction contracts.
pub mod compaction;

/// Config contracts.
pub mod config;

/// Migration contracts.
pub mod migration;

/// Kernels contracts.
pub mod kernels;

/// Views contracts.
pub mod views;

/// Aggregate contracts.
pub mod aggregate;

/// Codegen contracts.
pub mod codegen;

/// Materialization contracts.
pub mod materialization;

/// Maintenance contracts.
pub mod maintenance;

/// Process contracts.
pub mod process;

/// Bindings contracts.
pub mod bindings;

/// Single-file core and optional execution contracts.
pub mod accelerators;

/// Single-file storage and partition routing.
pub mod engine;

/// Keyed binary values and durable batches.
pub mod kv;

/// Exact nearest-neighbor search with separate vector and JSON storage.
pub mod vector;

pub mod catalog;
pub mod denormalize;
pub mod doc;
pub mod fulltext;
mod manifest;
pub mod relations;
pub mod routing;
pub mod timeseries;

#[cfg(test)]
extern crate self as mpblaze_base;
