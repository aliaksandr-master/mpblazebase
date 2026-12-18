//! One admission lock orders tickets, retry reservations and barrier cutoffs.
//! The publisher owns the selected rows until the journal returns.
mod worker;

use super::{
    Buffered, PipelineMetrics, QueueMetrics, QueueOptions, QueueTuning, Receipt, Submission,
};
use crate::{
    Error, Result, Ticket,
    commit::Progress,
    engine::{Cell, Partition, Row, Usage, data, journal},
    write::{AsyncWriter, Batch, Durability, Ordering, Status, Writer},
};
use futures_channel::oneshot;
use std::{
    collections::{BTreeSet, HashMap, VecDeque},
    pin::Pin,
    sync::{Arc, Condvar, Mutex, MutexGuard, mpsc},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

pub(super) struct Owner {
    shared: Arc<Shared>,
    worker: Option<JoinHandle<()>>,
}

struct Shared {
    state: Mutex<State>,
    changed: Condvar,
    options: QueueOptions,
    tuning: Option<QueueTuning>,
    _charge: Option<super::Reservation>,
}

#[derive(Default, PartialEq, Eq)]
enum Phase {
    #[default]
    Running,
    Draining,
    Stopped(Instant),
    Failed,
}

#[derive(Default)]
struct State {
    phase: Phase,
    jobs: VecDeque<Job>,
    queued_rows: usize,
    cuts: BTreeSet<Ticket>,
    metrics: QueueMetrics,
    pipeline: PipelineMetrics,
    // All admissions through this ticket are either durable or known
    // missing after recovery. Only durable_through is safe to report.
    settled: Ticket,
    generation: u64,
    commits: HashMap<Ticket, u64>,
    retries: HashMap<[u8; 16], Identity>,
    waiters: Vec<(Target, Channel)>,
    usage: Usage,
    reserved_disk: usize,
}

struct Job {
    input: Submission,
    bytes: usize,
    frame: usize,
    arrived: Instant,
    ordered: bool,
    urgent: bool,
}

struct Identity {
    hash: [u8; 32],
    ticket: Ticket,
    expires: Option<u64>,
}

#[derive(Clone, Copy)]
enum Target {
    Prefix(Ticket),
    Single(Ticket),
}

struct Notice {
    progress: Progress,
    commit: Option<u64>,
}

enum Channel {
    Blocking(mpsc::Sender<Result<Notice>>),
    Async(oneshot::Sender<Result<Notice>>),
}

impl Channel {
    fn send(self, value: Result<Notice>) {
        match self {
            Self::Blocking(tx) => {
                let _ = tx.send(value);
            }
            Self::Async(tx) => {
                let _ = tx.send(value);
            }
        }
    }
}

impl State {
    fn record(&mut self, receipt: Receipt) {
        self.commits.insert(receipt.ticket, receipt.commit);
        self.generation = receipt.commit;
        if let Some(id) = receipt.retry_id {
            self.retries.insert(
                id,
                Identity {
                    hash: receipt.hash,
                    ticket: receipt.ticket,
                    expires: Some(receipt.expires),
                },
            );
        }
    }

    fn known(&self, ticket: Ticket) -> Result<()> {
        if ticket == 0
            || ticket > self.metrics.accepted
            || (ticket <= self.settled && !self.commits.contains_key(&ticket))
        {
            return Err(Error::Conflict);
        }
        Ok(())
    }

    fn status(&self, ticket: Ticket) -> Result<Status> {
        self.known(ticket)?;
        Ok(match self.commits.get(&ticket) {
            Some(&commit) => Status::Durable(commit),
            None if self.phase == Phase::Failed => Status::Failed(Error::UnknownOutcome),
            None => Status::Accepted,
        })
    }

    fn completion(&self, target: Target) -> Option<Result<Notice>> {
        let commit = match target {
            Target::Single(t) => self.commits.get(&t).copied(),
            Target::Prefix(_) => None,
        };
        let through = self.metrics.durable_through;
        if commit.is_some() || matches!(target, Target::Prefix(t) if t <= through) {
            Some(Ok(Notice {
                commit,
                progress: Progress {
                    accepted: self.metrics.accepted,
                    durable_through: (through > 0).then_some(through),
                    committed: self.generation,
                    durable: self.generation,
                },
            }))
        } else {
            let gap = matches!(target, Target::Prefix(t) if t <= self.settled);
            (gap || self.phase == Phase::Failed).then_some(Err(Error::UnknownOutcome))
        }
    }

    fn reserve_wait(&mut self, limit: usize) -> Result<()> {
        // Dropping a receiver releases its waker immediately. Reclaim cancelled
        // slots before charging the next caller, even during a blocked write.
        self.waiters
            .retain(|(_, tx)| !matches!(tx, Channel::Async(tx) if tx.is_canceled()));
        if self.waiters.len() >= limit {
            return Err(Error::Backpressure);
        }
        Ok(())
    }

    fn cut(&mut self, ticket: Ticket) {
        if ticket > self.settled {
            self.cuts.insert(ticket);
        }
    }

    fn promote(&mut self, ticket: Ticket) {
        if let Some(job) = self.jobs.iter_mut().find(|job| job.input.ticket == ticket) {
            job.urgent = true;
        }
    }

    fn full(&self, options: QueueOptions) -> bool {
        self.metrics.pending_rows >= options.batch_rows
            || self.metrics.queue_bytes >= options.queue_bytes
    }

    fn reserve(
        &mut self,
        config: QueueOptions,
        bytes: usize,
        width: usize,
        rows: usize,
        encoded: usize,
    ) -> Result<usize> {
        if bytes > config.queue_bytes - self.metrics.queue_bytes || rows > config.batch_rows {
            return Err(Error::Backpressure);
        }
        let frame = journal::frame_size(encoded, rows, 1)?;
        // Reserve enough disk space for individual publications. Release
        // the difference after the actual group size becomes known.
        let reserved = self.reserved_disk + frame;
        self.usage
            .extend(width, self.metrics.pending_rows + rows, reserved)?;
        self.reserved_disk = reserved;
        Ok(frame)
    }

    fn retry(&mut self, id: [u8; 16], hash: [u8; 32], admitted_at: u64) -> Result<Option<Ticket>> {
        let Some(prior) = self.retries.get(&id) else {
            return Ok(None);
        };
        if let Some(expiry) = prior.expires
            && expiry <= admitted_at
        {
            return Ok(None);
        }
        if prior.hash != hash {
            self.metrics.conflicts = self.metrics.conflicts.saturating_add(1);
            return Err(Error::Conflict);
        }
        self.metrics.retry_hits = self.metrics.retry_hits.saturating_add(1);
        Ok(Some(prior.ticket))
    }
}

impl Shared {
    fn charge(&self, batch: &Batch<Row>, encoded: usize) -> Result<usize> {
        let input = reservation(batch);
        if self.tuning.is_none() {
            return Ok(input);
        }
        // Bound typed columns, lane output, MPG1 and wire assembly up front.
        // Individual frame sizes cover a merged group's directory and masks.
        let rows = batch.operations.len();
        let frame = journal::frame_size(encoded, rows, 1)?;
        let bytes =
            input.saturating_add(4 * frame + rows * (size_of::<Row>() + size_of::<usize>()));
        // Leave one eighth of the budget for an idle recycled allocation.
        Ok(bytes.saturating_add(bytes.div_ceil(7)))
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>> {
        self.state.lock().map_err(|_| Error::UnknownOutcome)
    }

    fn stop(&self, timeout: Option<Duration>) -> Result<()> {
        let start = Instant::now();
        let mut state = self.lock()?;
        if state.phase == Phase::Running {
            state.phase = Phase::Draining;
            self.changed.notify_all();
        }
        while state.phase == Phase::Draining {
            state = if let Some(limit) = timeout {
                let left = limit.saturating_sub(start.elapsed());
                if left.is_zero() {
                    return Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into());
                }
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
        if let (Phase::Stopped(end), Some(limit)) = (&state.phase, timeout)
            && end.saturating_duration_since(start) > limit
        {
            return Err(std::io::Error::from(std::io::ErrorKind::TimedOut).into());
        }
        if state.phase == Phase::Failed {
            return Err(Error::UnknownOutcome);
        }
        Ok(())
    }
}

impl Owner {
    // An inline executor can resume the caller inside the publisher's wake.
    // Reject blocking operations before they acquire a ticket or waiter.
    fn blocking_allowed(&self) -> Result<()> {
        if self
            .worker
            .as_ref()
            .is_some_and(|worker| worker.thread().id() == thread::current().id())
        {
            return Err(Error::Backpressure);
        }
        Ok(())
    }
}

impl Drop for Owner {
    fn drop(&mut self) {
        if let Some(worker) = self.worker.take() {
            // A custom waker may release the last handle on the publisher.
            let _ = self.shared.stop(Some(Duration::ZERO));
            // Also wake an idle publisher if admission poisoned the lock.
            self.shared.changed.notify_all();
            if worker.thread().id() != thread::current().id() {
                let _ = worker.join();
            }
        }
    }
}

fn reservation(batch: &Batch<Row>) -> usize {
    let mut bytes = size_of::<Job>() + batch.operations.capacity() * size_of::<Row>();
    for row in &batch.operations {
        bytes += row.capacity() * size_of::<Cell>();
        for cell in row {
            bytes += match cell {
                Cell::Binary(value) => value.capacity(),
                Cell::Utf8(value) => value.capacity(),
                _ => 0,
            };
        }
    }
    bytes
}

impl Buffered {
    /// Sample preparation counts and high water marks, including in-flight groups.
    ///
    /// # Errors
    /// Returns an unknown outcome if the queue lock was poisoned.
    pub fn pipeline_metrics(&self) -> Result<PipelineMetrics> {
        Ok(self.owner.shared.lock()?.pipeline)
    }

    /// Read one consistent snapshot, including reservations in publication.
    ///
    /// # Errors
    /// Returns an unknown outcome if the queue lock was poisoned.
    pub fn metrics(&self) -> Result<QueueMetrics> {
        self.queue_metrics(false)
    }

    // Sample phase and counters under one lock. A failed publisher can
    // still be inspected but cannot validate a coordinator lease.
    pub(in crate::engine) fn queue_metrics(&self, require_live: bool) -> Result<QueueMetrics> {
        let state = self.owner.shared.lock()?;
        if require_live && state.phase != Phase::Running {
            return Err(Error::UnknownOutcome);
        }
        let mut metrics = state.metrics;
        metrics.barrier_lag = metrics.accepted - metrics.durable_through;
        Ok(metrics)
    }

    /// Stop admission and wait at most `timeout` for the worker to drain.
    /// A timeout leaves the drain active. Dropping the owner still joins it.
    ///
    /// # Errors
    /// Reports an I/O timeout or an uncertain publication.
    pub fn shutdown_timeout(&self, timeout: Duration) -> Result<()> {
        self.owner.blocking_allowed()?;
        self.owner.shared.stop(Some(timeout))
    }

    fn submit(&self, batch: Batch<Row>, tx: Channel) -> Result<(Ticket, bool)> {
        let shared = &self.owner.shared;
        let config = shared.options;
        if batch.retry_id.is_some() != config.retention.is_some() {
            return Err(Error::Unsupported);
        }
        let rows = batch.operations.len();
        let width = self.schema().fields.len();
        let encoded = data::encoded_size(self.schema(), &batch.operations)?;
        let hash = if batch.retry_id.is_some() {
            journal::hash(self.schema(), &batch.operations)?
        } else {
            [0; 32]
        };
        let bytes = shared.charge(&batch, encoded)?;
        let urgent = !matches!(batch.durability, Durability::Buffered);
        let mut state = shared.lock()?;
        match state.phase {
            Phase::Running => (),
            Phase::Failed => return Err(Error::UnknownOutcome),
            _ => return Err(Error::StaleOwner),
        }
        let admitted_at = journal::now()?;
        let prior = batch
            .retry_id
            .map(|id| state.retry(id, hash, admitted_at))
            .transpose()?
            .flatten();
        if let Some(ticket) = prior
            && (!urgent || state.commits.contains_key(&ticket))
        {
            return Ok((ticket, false));
        }
        if urgent {
            state.reserve_wait(config.max_waiters)?;
        }
        let ticket = if let Some(ticket) = prior {
            state.promote(ticket);
            ticket
        } else {
            let ticket = state
                .metrics
                .accepted
                .checked_add(1)
                .ok_or(Error::OutOfSpace)?;
            let frame = match state.reserve(config, bytes, width, rows, encoded) {
                Ok(frame) => frame,
                Err(error) => {
                    let accepted = state.metrics.accepted;
                    state.cut(accepted);
                    drop(state);
                    shared.changed.notify_all();
                    return Err(error);
                }
            };
            if let Some(id) = batch.retry_id {
                state.retries.insert(
                    id,
                    Identity {
                        ticket,
                        hash,
                        expires: None,
                    },
                );
            }
            state.jobs.push_back(Job {
                input: Submission {
                    ticket,
                    retry_id: batch.retry_id,
                    rows: batch.operations,
                    admitted_at,
                    hash: batch.retry_id.map(|_| hash),
                },
                bytes,
                frame,
                arrived: Instant::now(),
                ordered: matches!(batch.ordering, Ordering::Ordered),
                urgent,
            });
            state.metrics.accepted = ticket;
            state.metrics.pending_rows += rows;
            state.queued_rows += rows;
            state.metrics.queue_bytes += bytes;
            state.pipeline.peak_bytes = state.pipeline.peak_bytes.max(state.metrics.queue_bytes);
            state.pipeline.peak_rows = state.pipeline.peak_rows.max(state.metrics.pending_rows);
            ticket
        };
        if urgent {
            state.waiters.push((Target::Single(ticket), tx));
        }
        let wake = urgent || state.jobs.len() == 1 || state.full(config);
        drop(state);
        if wake {
            shared.changed.notify_all();
        }
        Ok((ticket, urgent))
    }

    fn subscribe(&self, requested: Option<Target>, tx: Channel) -> Result<()> {
        let shared = &self.owner.shared;
        let mut state = shared.lock()?;
        if let Some(Target::Single(ticket) | Target::Prefix(ticket)) = requested {
            state.known(ticket)?;
        }
        let target = requested.unwrap_or(Target::Prefix(state.metrics.accepted));
        if let Some(result) = state.completion(target) {
            drop(state);
            tx.send(result);
        } else {
            state.reserve_wait(shared.options.max_waiters)?;
            match target {
                Target::Single(ticket) => state.promote(ticket),
                Target::Prefix(ticket) => state.cut(ticket),
            }
            state.waiters.push((target, tx));
            drop(state);
            shared.changed.notify_all();
        }
        Ok(())
    }

    fn sync_prefix(&self, through: Option<Ticket>) -> Result<Progress> {
        self.owner.blocking_allowed()?;
        let (tx, rx) = mpsc::channel();
        self.subscribe(through.map(Target::Prefix), Channel::Blocking(tx))?;
        Ok(rx.recv().map_err(|_| Error::UnknownOutcome)??.progress)
    }
}

impl Writer for Buffered {
    type Operation = Row;

    fn accept(&self, batch: Batch<Row>) -> Result<Ticket> {
        if !matches!(batch.durability, Durability::Buffered) {
            self.owner.blocking_allowed()?;
        }
        let (tx, rx) = mpsc::channel();
        let (ticket, waiting) = self.submit(batch, Channel::Blocking(tx))?;
        if waiting {
            rx.recv().map_err(|_| Error::UnknownOutcome)??;
        }
        Ok(ticket)
    }
    fn status(&self, ticket: Ticket) -> Result<Status> {
        self.owner.shared.lock()?.status(ticket)
    }
    fn cancel(&self, ticket: Ticket) -> Result<bool> {
        self.owner.shared.lock()?.known(ticket)?;
        Ok(false)
    }
    fn barrier(&self, through: Ticket) -> Result<Progress> {
        self.sync_prefix(Some(through))
    }
    fn force_sync(&self) -> Result<Progress> {
        self.sync_prefix(None)
    }
    fn flush(&self) -> Result<()> {
        self.sync_prefix(None).map(drop)
    }
    fn sync_all(&self) -> Result<()> {
        self.flush()
    }
    fn sync_data(&self) -> Result<()> {
        self.flush()
    }
    fn shutdown(&self) -> Result<()> {
        self.owner.blocking_allowed()?;
        self.owner.shared.stop(None)
    }
}

type Wait<'a, T> = Pin<Box<dyn Future<Output = Result<T>> + Send + 'a>>;

impl Buffered {
    fn async_prefix(&self, through: Option<Ticket>) -> Wait<'_, Progress> {
        let (tx, rx) = oneshot::channel();
        let subscribed = self.subscribe(through.map(Target::Prefix), Channel::Async(tx));
        Box::pin(async move {
            subscribed?;
            Ok(rx.await.map_err(|_| Error::UnknownOutcome)??.progress)
        })
    }
}

impl AsyncWriter for Buffered {
    type Operation = Row;
    type Accept<'a> = Wait<'a, Ticket>;
    type Wait<'a> = Wait<'a, Status>;
    type Barrier<'a> = Wait<'a, Progress>;

    fn force_sync(&self) -> Self::Barrier<'_> {
        self.async_prefix(None)
    }
    fn barrier(&self, through: Ticket) -> Self::Barrier<'_> {
        self.async_prefix(Some(through))
    }
    fn wait(&self, ticket: Ticket, boundary: Durability) -> Self::Wait<'_> {
        if matches!(boundary, Durability::Buffered) {
            return Box::pin(std::future::ready(Writer::status(self, ticket)));
        }
        let (tx, rx) = oneshot::channel();
        let subscribed = self.subscribe(Some(Target::Single(ticket)), Channel::Async(tx));
        Box::pin(async move {
            subscribed?;
            let reply = rx.await.map_err(|_| Error::UnknownOutcome)??;
            Ok(Status::Durable(reply.commit.ok_or(Error::UnknownOutcome)?))
        })
    }
    fn accept(&self, batch: Batch<Row>) -> Self::Accept<'_> {
        let (tx, rx) = oneshot::channel();
        let admitted = self.submit(batch, Channel::Async(tx));
        Box::pin(async move {
            let (ticket, waiting) = admitted?;
            if waiting {
                rx.await.map_err(|_| Error::UnknownOutcome)??;
            }
            Ok(ticket)
        })
    }
}

#[cfg(test)]
#[path = "queue.tests.rs"]
mod tests;

#[cfg(test)]
#[path = "queue.pipeline.tests.rs"]
mod pipeline_tests;
