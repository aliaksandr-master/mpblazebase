//! Write acceptance and buffering.
use super::{Key, Result, Ticket, Value, mutation::Version, schema::FieldId};

/// Patch against a specific base version.
pub struct Patch {
    pub base: Version,
    pub field_mask: Vec<FieldId>,
    pub value: Value,
}

/// Conditional operation; key fields cannot be changed.
pub enum Operation {
    Put {
        key: Key,
        value: Value,
        revision: u64,
        expected: Option<Version>,
    },
    Patch {
        key: Key,
        revision: u64,
        patch: Patch,
    },
    Delete {
        key: Key,
        revision: u64,
        expected: Option<Version>,
    },
}

/// Batch order.
pub enum Ordering {
    Ordered,
    Unordered,
}

/// Durability requested for accepted writes.
pub enum Durability {
    Buffered,
    Committed,
    Durable,
}

/// Batch and its requested durability.
pub struct Batch<T = Operation> {
    pub retry_id: Option<[u8; 16]>,
    pub ordering: Ordering,
    pub durability: Durability,
    pub operations: Vec<T>,
}

/// State of an accepted ticket.
pub enum Status {
    Accepted,
    Committed(super::CommitSeq),
    Durable(super::CommitSeq),
    Cancelled,
    Failed(super::Error),
}

/// Buffered typed writer.
pub trait Writer {
    type Operation;
    /// # Errors
    /// Rejects invalid batches, sealed partitions or exhausted admission capacity.
    fn accept(&self, batch: Batch<Self::Operation>) -> Result<Ticket>;
    /// # Errors
    /// Rejects an unknown or expired ticket.
    fn status(&self, ticket: Ticket) -> Result<Status>;
    /// # Errors
    /// Reports failed tickets or a failed sync. Interrupted publication can have an unknown outcome.
    fn barrier(&self, through: Ticket) -> Result<super::commit::Progress>;
    /// Capture all producers' accepted tickets at invocation and persist that prefix.
    ///
    /// # Errors
    /// Reports any failed covered ticket or persistence barrier.
    fn force_sync(&self) -> Result<super::commit::Progress>;
    /// # Errors
    /// Reports unknown tickets or lost ownership. Already published work cannot be cancelled.
    fn cancel(&self, ticket: Ticket) -> Result<bool>;
    /// # Errors
    /// Reports a pending write failure. Successful publication alone does not guarantee durability.
    fn flush(&self) -> Result<()>;
    /// # Errors
    /// Reports failure to persist the requested data boundary.
    fn sync_data(&self) -> Result<()>;
    /// # Errors
    /// Reports failure to persist data or required metadata.
    fn sync_all(&self) -> Result<()>;
    /// # Errors
    /// Reports incomplete draining or a failed final barrier.
    fn shutdown(&self) -> Result<()>;
}

/// Runtime-neutral asynchronous writer.
pub trait AsyncWriter {
    type Operation;
    type Accept<'a>: core::future::Future<Output = Result<Ticket>> + 'a
    where
        Self: 'a;
    type Wait<'a>: core::future::Future<Output = Result<Status>> + 'a
    where
        Self: 'a;
    type Barrier<'a>: core::future::Future<Output = Result<super::commit::Progress>> + 'a
    where
        Self: 'a;
    /// Capture the partition-wide prefix at invocation, before the first poll.
    fn force_sync(&self) -> Self::Barrier<'_>;
    fn wait(&self, ticket: Ticket, boundary: Durability) -> Self::Wait<'_>;
    fn barrier(&self, through: Ticket) -> Self::Barrier<'_>;
    fn accept(&self, batch: Batch<Self::Operation>) -> Self::Accept<'_>;
}
