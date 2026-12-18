//! A standalone reader never needs a lease on the writer's file.
use super::{Disk, Error, File, LocalFile, Result, Slot, TableRoot, frames::WINDOW, read};
use crate::engine::{Partition, verify};
use std::path::Path;

#[cfg(test)]
#[path = "publish.tests.rs"]
mod tests;

impl Partition {
    /// Publish an independent read-only copy of this strict append-only file.
    /// Returns its committed generation. A different process can immediately
    /// open it with the original options and `storage.read_only = true`.
    ///
    /// Supply a **new** path in a trusted local directory outside managed table
    /// roots. Writers pause for the prefix copy, but not for its verification or
    /// publication. Each copy occupies its own disk space until the caller
    /// removes it. Owner-read permissions do not prevent an owner from changing
    /// them. Cooperating processes must leave published files unchanged.
    ///
    /// # Errors
    /// Rejects readers, journals, versioned and compactable files. A damaged
    /// prefix or incomplete root pair fails verification before publication.
    /// Existing names are never replaced. After a directory sync failure,
    /// [`Error::UnknownOutcome`] means the destination may already be visible.
    pub fn publish_snapshot(&self, destination: &Path) -> Result<u64> {
        if self.header.journal()
            || self.header.compactable()
            || self.schema().revision_field.is_some()
        {
            return Err(Error::Unsupported);
        }
        let state = self.state()?;
        state.writable()?;
        TableRoot::stage_snapshot(destination, |file| {
            // Both slots can change on subsequent commits. Copy them and
            // exactly the bytes they name under the same publication lock.
            let expected = state.disk.root;
            let initial = state.disk.initial;
            state.disk.copy_prefix(&file)?;
            drop(state);

            let copy = Disk::recover(file)?;
            if copy.initial != initial || copy.root != expected || !copy.complete_pair() {
                return Err(Error::Corrupt);
            }
            verify(&copy, &self.header)?;
            copy.file.finish_snapshot()?;
            Ok(copy.generation())
        })
    }
}

impl Disk {
    fn copy_prefix(&self, target: &LocalFile) -> Result<()> {
        let mut buffer = vec![0; WINDOW];
        let mut offset = 0;
        while offset < self.root.prefix.end {
            let left = self.root.prefix.end - offset;
            let len = usize::try_from(left).unwrap_or(usize::MAX).min(WINDOW);
            read(self.file.as_ref(), offset, &mut buffer[..len])?;
            target.write_at(offset, &buffer[..len])?;
            offset += len as u64;
        }
        Ok(())
    }

    fn complete_pair(&self) -> bool {
        match self.slots[1 - self.layout.index()] {
            Slot::Empty => self.generation() == 0,
            Slot::Valid(spare, _) => {
                spare.prefix.generation.checked_add(1) == Some(self.generation())
            }
            Slot::Invalid => false,
        }
    }
}
