//! A single fenced dispatcher for v2 roots. Publication stays per-file.
use super::{
    Arc, Batch, Error, NonZeroUsize, Result, Row, ShardLayout, ShardOutcome, ShardedTable,
};

/// Process-local scheduling epoch. Clones expire together. Unlike a file
/// ticket, this is never serialized or reconstructed from a sequence number.
#[derive(Clone, Debug)]
pub struct ShardLease(Arc<()>);

/// Exclusive owner of the pinned directories, initially closed to submission.
/// Drop to release all locks. The map is deliberately not persistent.
pub struct ShardWriter {
    table: ShardedTable,
    lanes: Vec<usize>,
    epoch: Option<ShardLease>,
}

impl ShardLayout {
    /// Claim every v2 root without waiting. The directory locks survive
    /// individual partition closes and exclude concurrent config changes.
    ///
    /// # Errors
    /// Rejects v1 layouts, changed settings and competing owners.
    pub fn claim(&self) -> Result<ShardWriter> {
        if self.policy.is_none() {
            return Err(Error::Unsupported);
        }
        Ok(ShardWriter {
            table: self.open_with_lock(true)?,
            lanes: Vec::new(),
            epoch: None,
        })
    }
}

impl ShardWriter {
    /// Query the pinned roots, including during reconciliation.
    #[must_use]
    pub fn table(&self) -> &ShardedTable {
        &self.table
    }

    /// Confirm the caller reconciled any interrupted or ambiguous operation
    /// against its own records. Supply one lane number (0..8) per slot.
    /// Slots on one lane execute serially. Unused lanes consume no threads.
    ///
    /// # Errors
    /// Rejects a live owner or invalid assignment.
    pub fn resume_after_recovery(&mut self, lanes: &[usize]) -> Result<ShardLease> {
        if self.epoch.is_some() {
            return Err(Error::Conflict);
        }
        self.assign(lanes)
    }

    fn assign(&mut self, lanes: &[usize]) -> Result<ShardLease> {
        if lanes.len() != self.table.slots.len() || lanes.iter().any(|&lane| lane >= 8) {
            return Err(Error::InvalidSchema);
        }
        let lease = ShardLease(Arc::new(()));
        self.lanes = lanes.to_vec();
        self.epoch = Some(lease.clone());
        Ok(lease)
    }

    fn check(&self, lease: &ShardLease) -> Result<()> {
        if self
            .epoch
            .as_ref()
            .is_some_and(|e| Arc::ptr_eq(&e.0, &lease.0))
        {
            Ok(())
        } else {
            Err(Error::StaleOwner)
        }
    }

    /// Replace the complete assignment between synchronous calls. All scoped
    /// jobs have joined by then. Successful reassignment revokes the old lease.
    ///
    /// # Errors
    /// Rejects stale leases or invalid assignments without changing the map.
    pub fn handoff(&mut self, lease: &ShardLease, lanes: &[usize]) -> Result<ShardLease> {
        self.check(lease)?;
        self.assign(lanes)
    }

    /// Submit once, with the same per-file durability as [`ShardedTable::append`].
    /// An uncertain outcome fences the dispatcher until explicit reconciliation.
    ///
    /// # Errors
    /// Rejects stale epochs before examining the batch. See [`ShardedTable::append`]
    /// for admission and per-route errors. Never retry a whole partial result.
    pub fn append(&mut self, lease: &ShardLease, batch: Batch<Row>) -> Result<Vec<ShardOutcome>> {
        self.check(lease)?;
        // A panic after admission must not leave the old epoch usable.
        self.epoch = None;
        let result = self
            .table
            .submit_groups(batch, NonZeroUsize::MAX, Some(&self.lanes));
        if !result.as_ref().is_ok_and(|outcomes| {
            outcomes
                .iter()
                .any(|o| matches!(o.result, Err(Error::UnknownOutcome | Error::Io(_))))
        }) {
            self.epoch = Some(lease.clone());
        }
        result
    }
}
