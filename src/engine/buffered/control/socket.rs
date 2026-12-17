use std::{
    fs,
    io::{self, Read, Write},
    net::Shutdown,
    os::unix::{
        fs::{FileTypeExt, MetadataExt},
        net::{UnixListener, UnixStream},
    },
    path::{Path, PathBuf},
    sync::{
        Arc, Weak,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Wake, Waker},
    thread::{self, JoinHandle},
    time::{Duration, Instant},
};

use rustix::{
    io::{FdFlags, fcntl_setfd},
    net::{AddressFamily, SocketAddrUnix, SocketType, socket},
};

use super::{Buffered, TIMEOUT};
use crate::{Error, Result, write::AsyncWriter};

const SYNC: &[u8; 8] = b"MPB1SYNC";
const DONE: &[u8; 8] = b"MPB1DONE";
const HANDSHAKE: Duration = Duration::from_millis(250);

/// Keep this guard alive to serve force-sync requests for one partition.
#[must_use]
pub struct ControlSocket {
    stop: Arc<AtomicBool>,
    worker: Option<JoinHandle<()>>,
}

impl Drop for ControlSocket {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
        if let Some(worker) = self.worker.take() {
            worker.thread().unpark();
            let _ = worker.join();
        }
    }
}

fn endpoint(path: &Path) -> Result<PathBuf> {
    let (parent, name) = path
        .parent()
        .zip(path.file_name())
        .ok_or(Error::Unsupported)?;
    let dir = std::env::current_dir()?.join(parent);
    if dir.canonicalize()? != dir || path.as_os_str() != parent.join(name).as_os_str() {
        return Err(Error::Unsupported);
    }
    let info = dir.symlink_metadata()?;
    if !info.is_dir()
        || info.uid() != rustix::process::geteuid().as_raw()
        || info.mode() & 0o777 != 0o700
    {
        return Err(Error::Unsupported);
    }
    Ok(dir.join(name))
}

pub(in crate::engine) struct Bound {
    path: PathBuf,
    identity: fs::Metadata,
    pub(in crate::engine) listener: UnixListener,
}

impl Drop for Bound {
    fn drop(&mut self) {
        if let Ok(current) = self.path.symlink_metadata()
            && current.file_type().is_socket()
            && current.dev() == self.identity.dev()
            && current.ino() == self.identity.ino()
        {
            let _ = fs::remove_file(&self.path);
        }
    }
}

impl Bound {
    pub(in crate::engine) fn bind(path: &Path) -> Result<Self> {
        let path = endpoint(path)?;
        // Darwin bind can follow a dangling link and create its target.
        match path.symlink_metadata() {
            Ok(_) => return Err(Error::Conflict),
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
        let listener = UnixListener::bind(&path)?;
        let bound = Self {
            identity: path.symlink_metadata()?,
            path,
            listener,
        };
        bound.listener.set_nonblocking(true)?;
        Ok(bound)
    }
}

impl Buffered {
    /// Serve one bounded request at a time on a new Unix socket. Use a
    /// canonical path in a private directory owned by the effective user.
    /// Its ancestors must remain trusted and stable while the socket is in use.
    ///
    /// # Errors
    /// Rejects unsuitable paths, existing entries and listener or thread failures.
    pub fn serve_control(self: &Arc<Self>, path: &Path) -> Result<ControlSocket> {
        let bound = Bound::bind(path)?;
        let stop = Arc::new(AtomicBool::new(false));
        let stopping = stop.clone();
        let owner = Arc::downgrade(self);
        let worker = thread::Builder::new().spawn(move || {
            while !stopping.load(Ordering::Acquire) && owner.strong_count() > 0 {
                if let Ok((mut stream, _)) = bound.listener.accept() {
                    let _ = serve(&mut stream, &owner, &stopping);
                } else {
                    thread::park_timeout(Duration::from_millis(10));
                }
            }
            drop(bound);
        })?;
        Ok(ControlSocket {
            stop,
            worker: Some(worker),
        })
    }
}

pub(in crate::engine) fn connect(path: &Path) -> Result<UnixStream> {
    let path = endpoint(path)?;
    let info = path.symlink_metadata()?;
    if !info.file_type().is_socket() || info.uid() != rustix::process::geteuid().as_raw() {
        return Err(Error::Unsupported);
    }
    // A blocking connect can stall indefinitely on a full listen queue.
    let addr = SocketAddrUnix::new(&path).map_err(io::Error::from)?;
    let fd = socket(AddressFamily::UNIX, SocketType::STREAM, None).map_err(io::Error::from)?;
    fcntl_setfd(&fd, FdFlags::CLOEXEC).map_err(io::Error::from)?;
    let stream = UnixStream::from(fd);
    stream.set_nonblocking(true)?;
    rustix::net::connect(&stream, &addr).map_err(io::Error::from)?;
    Ok(stream)
}

impl ControlSocket {
    /// Request a barrier from the live owner and return its durable ticket
    /// prefix (zero for an empty queue). No partition file is opened.
    ///
    /// # Errors
    /// Rejects invalid endpoints and incomplete or failed replies. A timeout
    /// after sending the request does not cancel already accepted writes.
    pub fn force_sync(path: &Path) -> Result<u64> {
        let mut stream = connect(path)?;
        stream.write_all(SYNC)?;
        stream.shutdown(Shutdown::Write)?;
        let mut reply = [[0; 8]; 2];
        receive(&mut stream, reply.as_flattened_mut(), TIMEOUT)?;
        let [tag, ticket] = reply;
        if &tag != DONE {
            return Err(Error::Corrupt);
        }
        Ok(u64::from_be_bytes(ticket))
    }
}

// Require exactly one complete frame and EOF, even for fragmented input.
fn receive(stream: &mut UnixStream, mut frame: &mut [u8], timeout: Duration) -> Result<()> {
    let end = Instant::now() + timeout;
    loop {
        if Instant::now() >= end {
            return Err(Error::UnknownOutcome);
        }
        let mut extra = [0];
        match stream.read(if frame.is_empty() { &mut extra } else { frame }) {
            Ok(0) if frame.is_empty() => return Ok(()),
            Ok(0) => return Err(Error::UnknownOutcome),
            Ok(_) if frame.is_empty() => return Err(Error::Corrupt),
            Ok(count) => frame = &mut frame[count..],
            Err(error) if error.kind() == io::ErrorKind::WouldBlock => {
                thread::sleep(Duration::from_millis(1));
            }
            Err(error) => return Err(error.into()),
        }
    }
}

struct Notify(thread::Thread);

impl Wake for Notify {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn serve(stream: &mut UnixStream, owner: &Weak<Buffered>, stop: &AtomicBool) -> Result<()> {
    stream.set_nonblocking(true)?;
    let mut request = [0; SYNC.len()];
    receive(stream, &mut request, HANDSHAKE)?;
    if &request != SYNC {
        return Err(Error::Unsupported);
    }
    let owner = owner.upgrade().ok_or(Error::StaleOwner)?;
    let end = Instant::now() + TIMEOUT;
    let mut barrier = std::pin::pin!(owner.force_sync());
    let waker = Waker::from(Arc::new(Notify(thread::current())));
    loop {
        if stop.load(Ordering::Acquire) || Instant::now() >= end {
            return Err(Error::UnknownOutcome);
        }
        if let Poll::Ready(progress) = barrier.as_mut().poll(&mut Context::from_waker(&waker)) {
            let through = progress?.durable_through.unwrap_or_default();
            stream.write_all(DONE)?;
            stream.write_all(&through.to_be_bytes())?;
            return Ok(());
        }
        thread::park_timeout(end.saturating_duration_since(Instant::now()));
    }
}

#[cfg(test)]
#[path = "socket.tests.rs"]
mod tests;
