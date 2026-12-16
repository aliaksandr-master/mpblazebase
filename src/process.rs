//! Process contracts.

/// Coordination policy selected by the host.
pub enum Profile {
    SingleProcess,
    MultiProcess { coordinator: String },
}

/// Fencing token issued by a process coordinator.
pub struct Fence {
    pub epoch: u64,
    pub owner: String,
}

/// Coordinates ownership and rejects stale writers.
pub trait Coordinator {
    /// # Errors
    /// Reports competing ownership or unavailable fencing.
    fn acquire(&self) -> super::Result<Fence>;
    /// # Errors
    /// Reports inability to verify the fence. A known stale token returns false.
    fn validate(&self, fence: &Fence) -> super::Result<bool>;
    /// # Errors
    /// Reports lost ownership or a failed handoff.
    fn release(&self, fence: Fence) -> super::Result<()>;
}
