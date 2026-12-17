use std::{
    io::{self, Read, Write},
    net::Shutdown,
    os::unix::net::UnixStream,
    path::Path,
    sync::{Arc, Mutex},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use rustix::event::{PollFd, PollFlags, Timespec, poll};

use super::{Reply, Request, wire};
use crate::{
    Error, Result,
    engine::buffered::local_socket::{Bound, connect},
};

const TIMEOUT: Duration = Duration::from_secs(5);
const WORKERS: usize = 4;

pub(super) trait Channel: Read + Write {}

pub(super) struct Server {
    bound: Arc<Bound>,
    stop: UnixStream,
    stopped: Arc<UnixStream>,
    workers: Vec<JoinHandle<()>>,
}

pub(super) fn bind(path: &Path) -> Result<Server> {
    let (stop, stopped) = UnixStream::pair()?;
    Ok(Server {
        bound: Arc::new(Bound::bind(path)?),
        stop,
        stopped: Arc::new(stopped),
        workers: Vec::with_capacity(WORKERS),
    })
}

impl Drop for Server {
    fn drop(&mut self) {
        // Wake both idle acceptors and workers waiting on a stalled peer.
        let _ = self.stop.shutdown(Shutdown::Write);
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

impl Server {
    pub(super) fn start(
        &mut self,
        handler: impl Fn(&mut dyn Channel) + Send + Sync + 'static,
    ) -> Result<()> {
        self.launch(handler, |worker| thread::Builder::new().spawn(worker))
    }

    fn launch(
        &mut self,
        handler: impl Fn(&mut dyn Channel) + Send + Sync + 'static,
        mut spawn: impl FnMut(Box<dyn FnOnce() + Send>) -> io::Result<JoinHandle<()>>,
    ) -> Result<()> {
        if !self.workers.is_empty() {
            return Err(Error::Conflict);
        }
        let handler = Arc::new(handler);
        // Until every spawn succeeds no worker may accept a request.
        // On early return they observe false and exit without serving.
        let startup = Arc::new(Mutex::new(false));
        let mut running = startup.lock().map_err(|_| Error::UnknownOutcome)?;
        for _ in 0..WORKERS {
            let bound = Arc::clone(&self.bound);
            let stopped = Arc::clone(&self.stopped);
            let handler = Arc::clone(&handler);
            let startup = Arc::clone(&startup);
            self.workers.push(spawn(Box::new(move || {
                if !startup.lock().is_ok_and(|ready| *ready) {
                    return;
                }
                let listener = &bound.listener;
                listen(
                    || ready(PollFd::new(listener, PollFlags::IN), Some(&stopped), None),
                    || listener.accept().map(|(stream, _)| stream),
                    |stream| handler(&mut Connection::new(stream, Some(&stopped))),
                );
            }))?);
        }
        *running = true;
        Ok(())
    }
}

fn listen(
    mut wait: impl FnMut() -> io::Result<()>,
    mut accept: impl FnMut() -> io::Result<UnixStream>,
    mut serve: impl FnMut(UnixStream),
) {
    loop {
        if let Err(error) = wait() {
            if error.kind() == io::ErrorKind::Interrupted {
                continue;
            }
            break;
        }
        match accept().and_then(|stream| {
            stream.set_nonblocking(true)?;
            Ok(stream)
        }) {
            Ok(stream) => serve(stream),
            // Another worker may have accepted the only available stream.
            Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
            Err(_) => thread::sleep(Duration::from_millis(10)),
        }
    }
}

fn ready(
    mut fd: PollFd<'_>,
    stopped: Option<&UnixStream>,
    timeout: Option<&Timespec>,
) -> io::Result<()> {
    let count = if let Some(stop) = stopped {
        let mut fds = [fd, PollFd::new(stop, PollFlags::IN)];
        let count = poll(&mut fds, timeout)?;
        if !fds[1].revents().is_empty() {
            return Err(io::ErrorKind::ConnectionAborted.into());
        }
        count
    } else {
        poll(std::slice::from_mut(&mut fd), timeout)?
    };
    if count == 0 {
        return Err(io::ErrorKind::TimedOut.into());
    }
    Ok(())
}

struct Connection<'a> {
    stream: UnixStream,
    stopped: Option<&'a UnixStream>,
    deadline: Instant,
}

impl<'a> Connection<'a> {
    fn new(stream: UnixStream, stopped: Option<&'a UnixStream>) -> Self {
        Self {
            stream,
            stopped,
            deadline: Instant::now() + TIMEOUT,
        }
    }

    fn transfer(
        &mut self,
        event: PollFlags,
        mut attempt: impl FnMut(&mut UnixStream) -> io::Result<usize>,
    ) -> io::Result<usize> {
        loop {
            // Fragments share one budget across both directions.
            let left = self
                .deadline
                .checked_duration_since(Instant::now())
                .ok_or(io::ErrorKind::TimedOut)?;
            let timeout = Timespec::try_from(left).map_err(io::Error::other)?;
            ready(
                PollFd::new(&self.stream, event),
                self.stopped,
                Some(&timeout),
            )?;
            match attempt(&mut self.stream) {
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {}
                result => return result,
            }
        }
    }
}

impl Channel for Connection<'_> {}

impl Read for Connection<'_> {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        self.transfer(PollFlags::IN, |stream| stream.read(buffer))
    }
}

impl Write for Connection<'_> {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.transfer(PollFlags::OUT, |stream| stream.write(bytes))
    }

    fn flush(&mut self) -> io::Result<()> {
        self.stream.flush()
    }
}

pub(super) fn call(path: &Path, req: &Request) -> Result<Reply> {
    let mut channel = Connection::new(connect(path)?, None);
    wire::write_request(&mut channel, req).map_err(|error| match error {
        Error::Io(_) => Error::UnknownOutcome,
        other => other,
    })?;
    channel
        .stream
        .shutdown(Shutdown::Write)
        .map_err(|_| Error::UnknownOutcome)?;
    wire::read_reply(&mut channel)
}

#[cfg(test)]
#[path = "socket.tests.rs"]
mod tests;
