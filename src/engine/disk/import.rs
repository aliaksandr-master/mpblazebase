use super::{Backend, Disk, Error, Layout, Result, Root, STRIDE, Slot, read};
use std::sync::Arc;

impl<F: Backend> Disk<F> {
    // Only the private, empty migration candidate uses this path. No
    // individual ticket is exposed. Seal the entire chain before installing
    // its last two consecutive roots, then flush both before verification.
    pub(in crate::engine) fn load_day(
        &mut self,
        produce: impl FnOnce(&mut dyn FnMut(&[u8], usize) -> Result<()>) -> Result<()>,
    ) -> Result<()> {
        self.require_open()?;
        if self.generation() != 0 {
            return Err(Error::Conflict);
        }
        let (mut root, mut layout) = (self.root, self.layout);
        let mut previous = (root, layout);
        produce(&mut |bytes, rows| {
            let next = root.next(bytes, rows)?;
            let next_layout = layout.append(self.initial, next)?;
            Self::stage_frame(&self.file, root.prefix.end, bytes, next.prefix, bytes.len())?;
            previous = (root, layout);
            root = next;
            layout = next_layout;
            Ok(())
        })?;
        if layout.epoch == 0 {
            return self.verify_day(root, layout);
        }
        self.sync_all()?;
        for (record, meta) in [previous, (root, layout)] {
            if meta.epoch > 0 {
                self.file.write_at(
                    meta.epoch % 2 * STRIDE,
                    &meta.slot(record, self.initial.hash),
                )?;
            }
        }
        self.sync_all()?;
        self.verify_day(root, layout)
    }

    fn verify_day(&mut self, root: Root, layout: Layout) -> Result<()> {
        let stored = Self::recover_from(Arc::clone(&self.file))?;
        stored.check_day_roots()?;
        if stored.root != root
            || stored.layout != layout
            || stored.initial != self.initial
            || stored.header != self.header
        {
            return Err(Error::Corrupt);
        }
        self.slots = stored.slots;
        self.root = root;
        self.layout = layout;
        Ok(())
    }

    pub(in crate::engine) fn recheck_day(&mut self) -> Result<()> {
        self.verify_day(self.root, self.layout)
    }

    // Ordinary recovery may select a valid older slot after an interrupted
    // write. Never silently freeze a degraded prefix into a new dataset.
    pub(in crate::engine) fn check_day_roots(&self) -> Result<()> {
        match self.slots {
            [Slot::Valid(..), Slot::Valid(..)] => Ok(()),
            [Slot::Valid(..), Slot::Empty] if self.epoch() == 0 => {
                if self.file.len()? > self.initial.end {
                    // A sparse accelerator tail is legal on an empty day.
                    // A partial frame or a nonzero length could be a lost first root.
                    let mut length = [0; 8];
                    read(self.file.as_ref(), self.initial.end, &mut length)?;
                    if length != [0; 8] {
                        return Err(Error::Corrupt);
                    }
                }
                Ok(())
            }
            _ => Err(Error::Corrupt),
        }
    }
}
