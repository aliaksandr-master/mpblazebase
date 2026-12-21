//! Table-owned TTL fencing and bounded-lifetime maintenance.
use super::{Active, DailyTable};
use crate::{
    Error, PartitionId, Result,
    compaction::ttl::Rule,
    engine::{CompactionReport, TableRoot},
};
use std::{
    sync::{Arc, Condvar, Mutex, RwLock},
    thread::{self, JoinHandle},
    time::Duration,
};

#[derive(Clone)]
pub(in crate::engine) struct TtlBinding {
    pub(in crate::engine) revision: u64,
    pub(in crate::engine) rules: Arc<Vec<Rule>>,
    active: Arc<RwLock<Arc<Active>>>,
    root: Arc<TableRoot>,
    document: String,
}

impl TtlBinding {
    pub(super) fn new(table: &DailyTable, active: &Active, rules: Arc<Vec<Rule>>) -> Self {
        Self {
            revision: active.settings.version,
            rules,
            active: Arc::clone(&table.active),
            root: Arc::clone(&table.root),
            document: active.settings.toml.clone(),
        }
    }

    pub(in crate::engine) fn with_current<T>(
        &self,
        action: impl FnOnce() -> Result<T>,
    ) -> Result<T> {
        let current = self.active.read().map_err(|_| Error::UnknownOutcome)?;
        if current.settings.version != self.revision || current.settings.toml != self.document {
            return Err(Error::Conflict);
        }
        let _fence = self.root.lock_config()?;
        if self.root.read_config()? != self.document {
            return Err(Error::Conflict);
        }
        action()
    }
}

/// Last completed background sweep. Busy partitions are retried on later sweeps.
#[derive(Clone, Debug, Default)]
pub struct TtlMaintenanceStatus {
    pub completed_sweeps: u64,
    pub visited_partitions: u64,
    pub busy_partitions: u64,
    pub last_error: Option<String>,
}

type Signal = Arc<(Mutex<bool>, Condvar)>;
pub(super) struct Maintenance {
    stop: Signal,
    status: Arc<Mutex<TtlMaintenanceStatus>>,
    thread: Option<JoinHandle<()>>,
}

impl Maintenance {
    pub(super) fn start(owner: &DailyTable) -> Result<Self> {
        let table = DailyTable {
            root: Arc::clone(&owner.root),
            active: Arc::clone(&owner.active),
            gate: Arc::clone(&owner.gate),
            maintenance: None,
        };
        let stop = Arc::new((Mutex::new(false), Condvar::new()));
        let status = Arc::new(Mutex::new(TtlMaintenanceStatus::default()));
        let signal = Arc::clone(&stop);
        let progress = Arc::clone(&status);
        let thread = thread::Builder::new()
            .name("mpblaze-ttl".into())
            .spawn(move || {
                loop {
                    let (lock, wake) = &*signal;
                    let Ok(stopped) = lock.lock() else { return };
                    let Ok((stopped, _)) =
                        wake.wait_timeout_while(stopped, Duration::from_secs(1), |stop| !*stop)
                    else {
                        return;
                    };
                    if *stopped {
                        return;
                    }
                    drop(stopped);
                    let mut next = TtlMaintenanceStatus::default();
                    let result = table.root.for_each_daily_partition(|id| {
                        if *lock.lock().map_err(|_| Error::UnknownOutcome)? {
                            return Ok(false);
                        }
                        next.visited_partitions += 1;
                        match table.run_ttl(id) {
                            Ok(_) | Err(Error::Sealed) => {}
                            Err(Error::Conflict) => next.busy_partitions += 1,
                            Err(error) => {
                                next.last_error = Some(format!("partition {id}: {error}"));
                            }
                        }
                        Ok(true)
                    });
                    if let Err(error) = result {
                        next.last_error = Some(error.to_string());
                    }
                    let Ok(mut status) = progress.lock() else {
                        return;
                    };
                    next.completed_sweeps = status.completed_sweeps.saturating_add(1);
                    *status = next;
                }
            })?;
        Ok(Self {
            stop,
            status,
            thread: Some(thread),
        })
    }
}

impl Drop for Maintenance {
    fn drop(&mut self) {
        let (stop, wake) = &*self.stop;
        if let Ok(mut stop) = stop.lock() {
            *stop = true;
        }
        wake.notify_all();
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

impl DailyTable {
    /// Run one TTL attempt on an existing UTC day using the current table policy.
    ///
    /// # Errors
    /// Reports an unmanaged table, an open external writer, stale settings or I/O failure.
    pub fn run_ttl(&self, id: PartitionId) -> Result<CompactionReport> {
        let _gate = self.gate.lock().map_err(|_| Error::UnknownOutcome)?;
        let active = self.current()?;
        if active.definition.ttl.is_none() {
            return Err(Error::Unsupported);
        }
        let file = self.access_unlocked(&active, id, false)?;
        file.run_ttl()
    }

    /// Inspect background progress without opening any partition.
    ///
    /// # Errors
    /// Reports a poisoned status lock.
    pub fn ttl_maintenance_status(&self) -> Result<Option<TtlMaintenanceStatus>> {
        self.maintenance
            .as_ref()
            .map(|worker| {
                worker
                    .status
                    .lock()
                    .map(|s| s.clone())
                    .map_err(|_| Error::UnknownOutcome)
            })
            .transpose()
    }
}

#[cfg(test)]
#[path = "ttl.tests.rs"]
mod tests;
