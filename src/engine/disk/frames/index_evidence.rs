//! Proof of ancestry uses the verified cursor, never an offset from a hint.
use super::{Frames, Prefix, Result};

impl Frames {
    pub(in crate::engine) fn change_stamp(&self) -> Result<(i64, i64, u64)> {
        self.file.change_stamp()
    }

    pub(in crate::engine) fn verify_prefix(&mut self, prefix: Prefix) -> Result<(bool, usize)> {
        let mut bytes = 0;
        while self
            .current
            .is_some_and(|p| p.generation < prefix.generation)
            && self.advance()?
        {
            bytes += self.payload().len();
        }
        Ok((self.current == Some(prefix), bytes))
    }

    pub(in crate::engine) fn index_scope(&self, epoch: u64) -> Result<blake3::Hash> {
        let (device, inode) = self.file.index_identity()?;
        let mut hash = blake3::Hasher::new();
        hash.update(b"MPBlazeBase/index/v1");
        for value in [device, inode, epoch, self.pin.checkpoint_rows] {
            hash.update(&value.to_le_bytes());
        }
        // The initial digest covers the complete descriptor. The final digest
        // chains all committed bytes, including their physical boundaries.
        for prefix in [self.pin.start, self.pinned] {
            hash.update(&prefix.generation.to_le_bytes())
                .update(&prefix.end.to_le_bytes())
                .update(&prefix.hash);
        }
        Ok(hash.finalize())
    }
}
