use std::{
    sync::Arc,
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use signal_hook::{
    consts::{SIGINT, SIGTERM},
    iterator::{Handle, Signals},
};

use super::Buffered;
use crate::{
    Error, Result,
    maintenance::{Command, CommandControl, Control, Diagnostic, Mode},
    write::Writer,
};

pub(in crate::engine) mod socket;
pub use socket::ControlSocket;

const TIMEOUT: Duration = Duration::from_secs(5);

impl CommandControl for Buffered {
    fn execute(&self, command: Command, mode: Mode, dry_run: bool) -> Result<Vec<Diagnostic>> {
        if !matches!((command, mode), (Command::ForceSync, Mode::Administrative)) {
            return Err(Error::Unsupported);
        }
        let message = if dry_run {
            format!("preview accepted={}", self.metrics()?.accepted)
        } else {
            let through = self.force_sync()?.durable_through.unwrap_or_default();
            format!("durable_through={through}")
        };
        Ok(vec![Diagnostic {
            component: "force-sync".into(),
            message,
        }])
    }
}

impl Control for Arc<Buffered> {
    fn diagnostics(&self, _mode: Mode) -> Result<Vec<Diagnostic>> {
        let metrics = self.metrics()?;
        Ok(vec![Diagnostic {
            component: "queue".into(),
            message: format!(
                "accepted={} durable_through={} queue_bytes={}",
                metrics.accepted, metrics.durable_through, metrics.queue_bytes
            ),
        }])
    }

    fn install_signals(&self) -> Result<()> {
        self.install_signals_timeout(TIMEOUT)
    }
}

pub(super) struct SignalGuard {
    handle: Handle,
    worker: Option<JoinHandle<Result<()>>>,
}

impl Drop for SignalGuard {
    fn drop(&mut self) {
        self.handle.close();
        // The worker can release the last strong reference after draining.
        if let Some(worker) = self.worker.take()
            && worker.thread().id() != thread::current().id()
        {
            let _ = worker.join();
        }
    }
}

impl Buffered {
    /// Ask this owner to shut down on the first SIGINT or SIGTERM.
    ///
    /// The host must check [`Self::signal_result`] and decide when to exit.
    /// Signal registration is process-wide. Dropping this owner closes the
    /// iterator but signal-hook does not restore default signal dispositions.
    ///
    /// # Errors
    /// Rejects invalid deadlines, repeated installation, registration or thread failures.
    pub fn install_signals_timeout(self: &Arc<Self>, timeout: Duration) -> Result<()> {
        if timeout.is_zero() || Instant::now().checked_add(timeout).is_none() {
            return Err(Error::Unsupported);
        }
        let mut guard = self.signals.lock().map_err(|_| Error::UnknownOutcome)?;
        if guard.is_some() {
            return Err(Error::Conflict);
        }
        let mut signals = Signals::new([SIGINT, SIGTERM])?;
        let handle = signals.handle();
        let owner = Arc::downgrade(self);
        let worker = thread::Builder::new().spawn(move || {
            if signals.forever().next().is_some()
                && let Some(owner) = owner.upgrade()
            {
                owner.shutdown_timeout(timeout)?;
            }
            Ok(())
        })?;
        *guard = Some(SignalGuard {
            handle,
            worker: Some(worker),
        });
        Ok(())
    }

    /// Take the signal worker's shutdown result once. Returns `None` if
    /// uninstalled, still waiting, draining or already observed.
    ///
    /// # Errors
    /// Propagates shutdown errors, including timeout, and reports worker failure.
    pub fn signal_result(&self) -> Result<Option<()>> {
        let mut guard = self.signals.lock().map_err(|_| Error::UnknownOutcome)?;
        if let Some(signal) = guard.as_mut()
            && signal.worker.as_ref().is_some_and(JoinHandle::is_finished)
            && let Some(worker) = signal.worker.take()
        {
            return worker.join().map_err(|_| Error::UnknownOutcome)?.map(Some);
        }
        Ok(None)
    }
}

#[cfg(test)]
#[path = "control.tests.rs"]
mod tests;
