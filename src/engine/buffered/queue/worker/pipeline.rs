//! Only the existing publisher can write, complete tickets or wake waiters.
//! The preparer rendezvous hands off one group, then waits for the page
//! buffer before choosing the next group. Neither channel queues work.
use super::{
    Arc, AssertUnwindSafe, Error, Group, Partition, Phase, Publisher, Receipt, Result, Shared,
    catch_unwind, journal, thread,
};
use std::sync::mpsc;

struct Charge {
    rows: usize,
    bytes: usize,
    disk: usize,
    late: u64,
}

struct Work {
    prepared: journal::Prepared,
    charge: Charge,
}

impl Shared {
    fn complete(&self, file: &Partition, receipts: Vec<Receipt>, charge: &Charge) -> Result<()> {
        let usage = file.state()?.usage;
        let mut state = self.lock()?;
        state.usage = usage;
        state.reserved_disk -= charge.disk;
        state.complete(receipts, charge.rows, charge.bytes, charge.late);
        self.notify(state);
        Ok(())
    }

    fn recycle(&self, mut pages: Vec<u8>) -> Vec<u8> {
        // A retained allocation must never crowd out the next group's
        // reservation. Drop exceptional buffers instead of caching peaks.
        if pages.capacity() > self.options.queue_bytes / 8 {
            return Vec::new();
        }
        pages.clear();
        pages
    }

    fn publish(
        &self,
        file: &Partition,
        receiver: mpsc::Receiver<Option<Work>>,
        recycle: &mpsc::SyncSender<Vec<u8>>,
    ) -> Result<()> {
        for message in receiver {
            let Some(work) = message else { return Ok(()) };
            let receipts = work.prepared.publish(file, self.options, |pages| {
                let _ = recycle.send(self.recycle(pages));
            })?;
            self.complete(file, receipts, &work.charge)?;
        }
        // A dropped sender without the drain marker means preparation failed.
        Err(Error::UnknownOutcome)
    }
}

impl Publisher {
    fn charge(&mut self, group: &Group) -> Charge {
        let late = group
            .inputs
            .iter()
            .flat_map(|job| &job.rows)
            .filter(|row| self.late(row))
            .count() as u64;
        Charge {
            rows: group.rows,
            bytes: group.bytes,
            disk: group.reserved_disk,
            late,
        }
    }

    fn prepare(&mut self, group: Group, workers: usize, pages: Vec<u8>) -> Result<Work> {
        let charge = self.charge(&group);
        let prepared = journal::prepare(
            self.file.schema(),
            group.inputs,
            self.shared.options,
            workers,
            pages,
        )?;
        let mut state = self.shared.lock()?;
        state.pipeline.prepared += 1;
        state.pipeline.parallel += u64::from(prepared.parallel);
        state.pipeline.reused += u64::from(prepared.reused);
        #[cfg(test)]
        self.shared.changed.notify_all();
        Ok(Work { prepared, charge })
    }

    fn run_serial(&mut self) -> Result<()> {
        let mut pages = Vec::new();
        while let Some(group) = self.shared.take(self.file.schema().fields.len())? {
            let config = self.shared.options;
            let (receipts, charge) = if self.shared.tuning.is_some() {
                let work = self.prepare(group, 1, std::mem::take(&mut pages))?;
                let receipts = work.prepared.publish(&self.file, config, |used| {
                    pages = self.shared.recycle(used);
                })?;
                (receipts, work.charge)
            } else {
                let charge = self.charge(&group);
                (journal::publish(&self.file, group.inputs, config)?, charge)
            };
            self.shared.complete(&self.file, receipts, &charge)?;
        }
        Ok(())
    }

    fn produce(
        &mut self,
        workers: usize,
        sender: &mpsc::SyncSender<Option<Work>>,
        recycle: &mpsc::Receiver<Vec<u8>>,
    ) -> Result<()> {
        let mut pages = Vec::new();
        while let Some(group) = self.shared.take(self.file.schema().fields.len())? {
            let work = self.prepare(group, workers, pages)?;
            sender.send(Some(work)).map_err(|_| Error::UnknownOutcome)?;
            pages = recycle.recv().map_err(|_| Error::UnknownOutcome)?;
        }
        sender.send(None).map_err(|_| Error::UnknownOutcome)
    }

    fn run_pipeline(&mut self, workers: usize) -> Result<()> {
        let shared = Arc::clone(&self.shared);
        let file = Arc::clone(&self.file);
        thread::scope(|scope| {
            let (sender, receiver) = mpsc::sync_channel(0);
            let (recycle, returned) = mpsc::sync_channel(0);
            let preparer = thread::Builder::new()
                .name("mpblaze-prepare".into())
                .spawn_scoped(scope, move || self.produce(workers, &sender, &returned))?;
            // Disconnect both rendezvous and wake a preparer waiting on an
            // empty queue before joining, even if a custom waker panicked.
            let result = catch_unwind(AssertUnwindSafe(|| {
                shared.publish(&file, receiver, &recycle)
            }));
            drop(recycle);
            if !matches!(result, Ok(Ok(()))) {
                shared.fail();
            }
            preparer.join().map_err(|_| Error::UnknownOutcome)??;
            result.map_err(|_| Error::UnknownOutcome)?
        })
    }

    pub(super) fn run(&mut self) -> Result<()> {
        match self.shared.tuning {
            Some(tuning) if tuning.workers > 1 => self.run_pipeline(tuning.workers - 1)?,
            _ => self.run_serial()?,
        }
        self.shared.lock()?.phase = Phase::Stopped(std::time::Instant::now());
        self.shared.changed.notify_all();
        Ok(())
    }
}
