//! Ordered delivery of disjoint ranges from a single pinned scan.
use crate::{Error, Result};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
        mpsc::{self, Receiver, SyncSender},
    },
    thread::{self, JoinHandle},
};

#[cfg(test)]
#[path = "pipeline.tests.rs"]
mod tests;

const MAX_WORKERS: usize = 8;

/// Cumulative measurements for one cursor. Byte counters saturate at
/// `usize::MAX`. Only speculative jobs count towards prefetch statistics.
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct ScanMetrics {
    /// Number of worker threads started for this scan.
    pub workers: usize,
    /// Peak reserved working set of queued, active and retained prefetches.
    pub peak_prefetch_bytes: usize,
    /// Page bytes read by speculative jobs, including discarded reads.
    pub prefetched_bytes: usize,
    /// Prefetched page bytes in successfully delivered jobs.
    pub useful_bytes: usize,
    /// Prefetched page bytes discarded on error or early termination.
    pub wasted_bytes: usize,
    /// Prefetched jobs requested by the consumer.
    pub prefetch_requests: usize,
    /// Requested prefetches already available without waiting.
    pub prefetch_hits: usize,
    /// Jobs successfully delivered in query order.
    pub completed: usize,
    /// The scan stopped before delivering all jobs.
    pub cancelled: bool,
}

pub(super) struct Job {
    /// Upper bound including reads, decoding scratch and retained output.
    pub(super) bytes: usize,
    /// The access follows its predecessor in the planned scan direction.
    pub(super) sequential: bool,
}

struct Worker<T> {
    request: Option<SyncSender<usize>>,
    // Only the coordinator receives, through &mut self. Mutex preserves Sync.
    response: Mutex<Receiver<Result<T>>>,
    // Only the coordinator consumes the handle, once, on shutdown. No
    // worker return value or shared user state is exposed across unwind.
    handle: std::panic::AssertUnwindSafe<JoinHandle<()>>,
    read: Arc<AtomicUsize>,
    // Zero for an idle worker or a required job.
    reserved: usize,
}

impl<T: Send + 'static> Worker<T> {
    fn spawn(
        stop: Arc<AtomicBool>,
        work: Arc<impl Fn(usize, &AtomicBool, &AtomicUsize) -> Result<T> + Send + Sync + 'static>,
    ) -> Result<Self> {
        let (request, jobs) = mpsc::sync_channel(1);
        let (results, response) = mpsc::sync_channel(1);
        let read = Arc::new(AtomicUsize::new(0));
        let bytes = read.clone();
        let handle = thread::Builder::new().spawn(move || {
            for index in jobs {
                if stop.load(Ordering::Acquire) {
                    break;
                }
                // One outstanding job per worker. Sending cannot block even
                // when the consumer has stopped and is joining this thread.
                let _ = results.send(work(index, &stop, &bytes));
            }
        })?;
        Ok(Self {
            request: Some(request),
            response: Mutex::new(response),
            handle: std::panic::AssertUnwindSafe(handle),
            read,
            reserved: 0,
        })
    }

    fn receive(&mut self, metrics: &mut ScanMetrics) -> Result<T> {
        let response = self.response.get_mut().map_err(|_| Error::UnknownOutcome)?;
        if self.reserved != 0 {
            metrics.prefetch_requests += 1;
            if let Ok(result) = response.try_recv() {
                metrics.prefetch_hits += 1;
                return result;
            }
        }
        // A panic drops the sole response sender for this worker.
        response.recv().map_err(|_| Error::UnknownOutcome)?
    }
}

pub(super) struct Pipeline<T> {
    jobs: Vec<Job>,
    workers: Vec<Worker<T>>,
    stop: Arc<AtomicBool>,
    submitted: usize,
    budget: usize,
    reserved: usize,
    window: usize,
    missed: bool,
    metrics: ScanMetrics,
}

impl<T: Send + 'static> Pipeline<T> {
    pub(super) fn new(
        jobs: Vec<Job>,
        workers: usize,
        prefetch_bytes: usize,
        work: impl Fn(usize, &AtomicBool, &AtomicUsize) -> Result<T> + Send + Sync + 'static,
    ) -> Result<Self> {
        if workers == 0 || jobs.iter().any(|job| job.bytes == 0) {
            return Err(Error::ContractMismatch);
        }
        let count = workers.min(jobs.len()).min(MAX_WORKERS);
        let mut pipeline = Self {
            jobs,
            workers: Vec::with_capacity(count),
            stop: Arc::new(AtomicBool::new(false)),
            submitted: 0,
            budget: prefetch_bytes,
            reserved: 0,
            window: 1,
            missed: false,
            metrics: ScanMetrics {
                workers: count,
                ..ScanMetrics::default()
            },
        };
        let work = Arc::new(work);
        // Drop also joins any workers started before a spawn failure.
        for _ in 0..count {
            pipeline
                .workers
                .push(Worker::spawn(pipeline.stop.clone(), work.clone())?);
        }
        Ok(pipeline)
    }

    fn submit(&mut self, reservation: usize) -> Result<()> {
        let slot = self.submitted % self.workers.len();
        let worker = &mut self.workers[slot];
        worker.read.store(0, Ordering::Relaxed);
        worker.reserved = reservation;
        self.reserved += reservation;
        self.metrics.peak_prefetch_bytes = self.metrics.peak_prefetch_bytes.max(self.reserved);
        worker
            .request
            .as_ref()
            .ok_or(Error::UnknownOutcome)?
            .send(self.submitted)
            .map_err(|_| Error::UnknownOutcome)?;
        self.submitted += 1;
        Ok(())
    }

    fn prefetch(&mut self, demand: usize) -> Result<()> {
        while self.submitted - self.metrics.completed < self.workers.len()
            && self.submitted - demand < self.window
        {
            let Some(job) = self.jobs.get(self.submitted) else {
                break;
            };
            if !job.sequential || job.bytes > self.budget - self.reserved {
                break;
            }
            self.submit(job.bytes)?;
        }
        Ok(())
    }

    fn deliver(&mut self) -> Result<T> {
        let index = self.metrics.completed;
        if self.submitted == index {
            if !self.jobs[index].sequential {
                self.window = (self.window / 2).max(1);
            }
            self.submit(0)?;
        }
        // The current job may itself be a prefetch. Keep its reservation
        // until delivery, even as the lookahead moves to the next range.
        self.prefetch(index + 1)?;
        let slot = index % self.workers.len();
        let worker = &mut self.workers[slot];
        let hits = self.metrics.prefetch_hits;
        let result = worker.receive(&mut self.metrics)?;
        self.metrics.completed += 1;
        let miss = worker.reserved != 0 && hits == self.metrics.prefetch_hits;
        if worker.reserved != 0 {
            self.metrics.useful_bytes = self
                .metrics
                .useful_bytes
                .saturating_add(worker.read.load(Ordering::Relaxed));
            self.reserved -= worker.reserved;
            worker.reserved = 0;
        }
        if miss && self.missed {
            self.window = (self.window / 2).max(1);
        } else if self.jobs[index].sequential {
            self.window = (self.window + 1).min(self.workers.len());
        }
        self.missed = miss;
        self.prefetch(self.metrics.completed)?;
        Ok(result)
    }

    pub(super) fn next(&mut self) -> Result<Option<T>> {
        if self.workers.is_empty() {
            return Ok(None);
        }
        let result = self.deliver();
        if result.is_err() || self.metrics.completed == self.jobs.len() {
            self.cancel();
        }
        result.map(Some)
    }
}

impl<T> Pipeline<T> {
    pub(super) fn metrics(&self) -> ScanMetrics {
        let mut metrics = self.metrics;
        metrics.prefetched_bytes = metrics.useful_bytes.saturating_add(metrics.wasted_bytes);
        for worker in &self.workers {
            if worker.reserved != 0 {
                metrics.prefetched_bytes = metrics
                    .prefetched_bytes
                    .saturating_add(worker.read.load(Ordering::Relaxed));
            }
        }
        metrics
    }

    pub(super) fn cancel(&mut self) {
        if self.workers.is_empty() {
            return;
        }
        self.stop.store(true, Ordering::Release);
        for worker in &mut self.workers {
            worker.request = None;
        }
        for worker in self.workers.drain(..) {
            let _ = worker.handle.0.join();
            if worker.reserved != 0 {
                self.metrics.wasted_bytes = self
                    .metrics
                    .wasted_bytes
                    .saturating_add(worker.read.load(Ordering::Relaxed));
            }
        }
        self.metrics.cancelled = self.metrics.completed != self.jobs.len();
        self.jobs = Vec::new();
        self.reserved = 0;
    }
}

impl<T> Drop for Pipeline<T> {
    fn drop(&mut self) {
        self.cancel();
    }
}
