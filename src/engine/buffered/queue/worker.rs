use super::{
    Arc, Channel, Error, MutexGuard, Notice, Owner, Partition, Phase, QueueOptions, QueueTuning,
    Receipt, Result, Row, Shared, State, Submission, data, journal, thread,
};
use std::panic::{AssertUnwindSafe, catch_unwind};
mod pipeline;

struct Publisher {
    file: Arc<Partition>,
    shared: Arc<Shared>,
    keys: Vec<usize>,
    maximum: Row,
}

impl Owner {
    pub(in crate::engine::buffered) fn start(
        file: Arc<Partition>,
        options: QueueOptions,
        receipts: Vec<Receipt>,
        tuning: Option<QueueTuning>,
        charge: Option<crate::engine::memory::Reservation>,
    ) -> Result<Self> {
        let mut state = State::default();
        for receipt in receipts {
            state.metrics.accepted = state.metrics.accepted.max(receipt.ticket);
            state.record(receipt);
        }
        // Missing tickets from interrupted sessions are unknown, not pending.
        state.advance();
        state.settled = state.metrics.accepted;
        let maximum = {
            let storage = file.state()?;
            state.usage = storage.usage;
            storage.maximum.clone().unwrap_or_default()
        };
        let shared = Arc::new(Shared {
            _charge: charge,
            state: state.into(),
            options,
            tuning,
            changed: std::sync::Condvar::new(),
        });
        let mut publisher = Publisher {
            keys: data::sort_indices(file.schema()),
            file,
            maximum,
            shared: shared.clone(),
        };
        let worker = thread::Builder::new()
            .name("mpblaze-publisher".into())
            .spawn(move || {
                if !matches!(
                    catch_unwind(AssertUnwindSafe(|| publisher.run())),
                    Ok(Ok(()))
                ) {
                    publisher.shared.fail();
                }
            })?;
        Ok(Self {
            shared,
            worker: Some(worker),
        })
    }
}

#[derive(Default)]
struct Group {
    inputs: Vec<Submission>,
    rows: usize,
    bytes: usize,
    reserved_disk: usize,
}

impl State {
    fn wait_left(&self, shared: &Shared) -> Option<std::time::Duration> {
        let first = self.jobs.front()?;
        let deadline = shared
            .options
            .max_delay
            .saturating_sub(first.arrived.elapsed());
        Some(match shared.tuning {
            None => deadline,
            Some(tuning) => deadline.min(
                tuning
                    .idle_delay
                    .saturating_sub(self.jobs.back()?.arrived.elapsed()),
            ),
        })
    }

    fn select(&mut self, shared: &Shared, width: usize) -> Option<Group> {
        let config = shared.options;
        let oldest = self.jobs.front()?;
        // FIFO preparation may be one group ahead of durable_through.
        // Cutoffs already held by the publisher cannot split the next group.
        let cut = self.cuts.range(oldest.input.ticket..).next();
        let limit = cut.copied().unwrap_or(self.metrics.accepted);
        let mut start = 0;
        // A cutoff, deadline or full queue takes priority over bypass. Otherwise
        // an urgent request may pass a run of independent buffered requests.
        if self.phase == Phase::Running
            && cut.is_none()
            && !self.wait_left(shared)?.is_zero()
            && self.metrics.queue_bytes < config.queue_bytes
            && self.queued_rows < config.batch_rows
        {
            let urgent = self.jobs.iter().position(|job| job.urgent)?;
            if shared.tuning.is_none() && self.jobs.iter().take(urgent + 1).all(|job| !job.ordered)
            {
                start = urgent;
            }
        }
        let mut group = Group::default();
        let mut end = start;
        for job in self.jobs.iter().skip(start) {
            let rows = group.rows + job.input.rows.len();
            let reserved_disk = group.reserved_disk + job.frame;
            if job.input.ticket > limit
                || (start > 0 && job.ordered)
                || rows > config.batch_rows
                || rows > data::MAX_CELLS / width
                || reserved_disk > data::MAX_BYTES
            {
                break;
            }
            group.rows = rows;
            group.reserved_disk = reserved_disk;
            group.bytes += job.bytes;
            end += 1;
        }
        group.inputs = self.jobs.drain(start..end).map(|job| job.input).collect();
        self.queued_rows -= group.rows;
        Some(group)
    }

    fn deliveries(&mut self) -> Vec<(Channel, Result<Notice>)> {
        let mut ready = Vec::new();
        for (target, channel) in std::mem::take(&mut self.waiters) {
            if let Some(result) = self.completion(target) {
                ready.push((channel, result));
            } else {
                self.waiters.push((target, channel));
            }
        }
        ready
    }

    fn advance(&mut self) {
        let contiguous = self.settled == self.metrics.durable_through;
        while self.settled < self.metrics.accepted && self.commits.contains_key(&(self.settled + 1))
        {
            self.settled += 1;
        }
        if contiguous {
            self.metrics.durable_through = self.settled;
        }
    }

    fn complete(&mut self, receipts: Vec<Receipt>, rows: usize, bytes: usize, late: u64) {
        for receipt in receipts {
            self.record(receipt);
        }
        let metrics = &mut self.metrics;
        metrics.pending_rows -= rows;
        metrics.queue_bytes -= bytes;
        metrics.last_group = rows;
        metrics.late_rows += late;
        self.advance();
        while self.cuts.first().is_some_and(|t| *t <= self.settled) {
            self.cuts.pop_first();
        }
    }
}

impl Shared {
    fn take(&self, width: usize) -> Result<Option<Group>> {
        let mut state = self.lock()?;
        loop {
            if state.phase == Phase::Failed {
                return Err(Error::UnknownOutcome);
            }
            if state.phase == Phase::Draining && state.jobs.is_empty() {
                return Ok(None);
            }
            if let Some(group) = state.select(self, width) {
                return Ok(Some(group));
            }
            state = if let Some(left) = state.wait_left(self) {
                self.changed
                    .wait_timeout(state, left)
                    .map_err(|_| Error::UnknownOutcome)?
                    .0
            } else {
                self.changed
                    .wait(state)
                    .map_err(|_| Error::UnknownOutcome)?
            };
        }
    }

    fn notify(&self, mut state: MutexGuard<'_, State>) {
        let deliveries = state.deliveries();
        drop(state);
        self.changed.notify_all();
        for (channel, result) in deliveries {
            channel.send(result);
        }
    }

    fn fail(&self) {
        let mut state = self
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        state.phase = Phase::Failed;
        state.metrics.queue_bytes = 0;
        state.metrics.pending_rows = 0;
        state.queued_rows = 0;
        state.reserved_disk = 0;
        let abandoned = std::mem::take(&mut state.jobs);
        self.notify(state);
        drop(abandoned);
    }
}

impl Publisher {
    fn late(&mut self, row: &Row) -> bool {
        let order = self
            .keys
            .iter()
            .zip(&self.maximum)
            .map(|(&i, max)| data::compare(&row[i], max))
            .find(|ord| !ord.is_eq());
        if self.maximum.is_empty() || order.is_some_and(std::cmp::Ordering::is_gt) {
            self.maximum = self.keys.iter().map(|&i| row[i].clone()).collect();
        }
        order.is_some_and(std::cmp::Ordering::is_lt)
    }
}
