//! Partition contracts.

use super::{Key, PartitionId, Result};

/// Partition lifecycle state.
pub enum State {
    Open,
    Sealing,
    Sealed,
}

/// Routes a key to its partition and its single backing file.
pub trait Router {
    /// # Errors
    /// Rejects incomplete or invalid keys.
    fn partition(&self, key: &Key) -> Result<PartitionId>;
    /// # Errors
    /// Rejects invalid partition IDs, collisions and paths outside the table root.
    fn file(&self, partition: PartitionId) -> Result<String>;
}

/// Atomic forward transition. Only Open to Sealing and Sealing to Sealed are legal.
pub trait Lifecycle {
    fn state(&self) -> State;
    /// # Errors
    /// Reports invalid lifecycle transitions or lost ownership. A stale expected state returns false.
    fn compare_exchange(&self, expected: State, next: State) -> Result<bool>;
}
