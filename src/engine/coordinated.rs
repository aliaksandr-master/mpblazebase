//! Cooperative local clients. Only the broker owns a file descriptor.
use super::{Buffered, Header, LocalFs, QueueOptions, Row, data};
use crate::{
    Error, Result,
    accelerators::FileOptions,
    process::{Coordinator, Fence, Profile},
    schema::Record,
    storage::{Capabilities, Capability, FilesystemFactory},
    write::Writer,
};
use std::{
    io::Read,
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
};
mod broker;
mod socket;
#[cfg(test)]
#[path = "coordinated.tests.rs"]
mod tests;
mod wire;
use broker::Broker;

/// The session changes on restart, including when the file path stays the same.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Epoch {
    pub session: [u8; 16],
    pub number: u64,
}

impl Epoch {
    fn fence(self) -> Fence {
        Fence {
            owner: format!("{:032x}", u128::from_be_bytes(self.session)),
            epoch: self.number,
        }
    }
    fn matches(self, other: &Fence) -> bool {
        self.number == other.epoch && self.fence().owner == other.owner
    }
}

/// Queue prefixes are tickets. Pins count snapshot replies still held by the broker.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct OwnerStats {
    pub epoch: Epoch,
    pub accepted: u64,
    pub durable: u64,
    pub pins: u64,
    pub fenced: u64,
    pub pending: u64,
    pub retries: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Op {
    Hello,
    Inspect,
    Submit,
    Barrier,
    Sync,
    Read,
}
struct Request {
    op: Op,
    epoch: Epoch,
    contract: [u8; 32],
    id: [u8; 16],
    ticket: u64,
    payload: Vec<u8>,
}
impl Request {
    fn new(op: Op, contract: [u8; 32], epoch: Epoch) -> Self {
        Self {
            op,
            contract,
            epoch,
            id: [0; 16],
            ticket: 0,
            payload: Vec::new(),
        }
    }
}
#[derive(Default)]
struct Reply {
    stats: OwnerStats,
    value: u64,
    payload: Vec<u8>,
}

fn contract(options: &FileOptions) -> Result<(Record, [u8; 32])> {
    let header = Header::buffered(options)?;
    let digest = blake3::hash(&header.encode()?);
    Ok((header.schema, digest.into()))
}

// Read fresh OS entropy for every owner, even in a forked process.
fn session() -> Result<[u8; 16]> {
    let mut bytes = [0; 16];
    std::fs::File::open("/dev/urandom")?.read_exact(&mut bytes)?;
    Ok(bytes)
}

/// One MPQ1 publisher. Drop the authority to release the file and endpoint.
/// Only trusted local processes may have access to the private socket directory.
pub struct LocalAuthority {
    _server: socket::Server,
    broker: Arc<Broker>,
    lease: Mutex<Option<Epoch>>,
}

impl LocalAuthority {
    /// Required coordinator identifier in the application's process profile.
    pub const NAME: &'static str = "local-mpq1";

    /// Discover local file support including the optional broker service.
    ///
    /// # Errors
    /// Rejects invalid paths and inaccessible parents.
    pub fn capabilities(path: &Path) -> Result<Capabilities> {
        let mut caps = LocalFs.capabilities(path.to_str().ok_or(Error::Unsupported)?)?;
        if caps
            .iter()
            .any(|c| matches!(c, Capability::DurablePublication))
            && caps.iter().any(|c| matches!(c, Capability::SyncAll))
        {
            caps.push(Capability::CoordinatedWrites);
        }
        Ok(caps)
    }

    /// Create a new journal and serve clients on a new private Unix endpoint.
    ///
    /// # Errors
    /// Requires opt-in, qualified storage, a retry window and exclusive access.
    pub fn create(
        path: &Path,
        endpoint: &Path,
        options: &FileOptions,
        queue: QueueOptions,
        profile: &Profile,
        allowed: &[Capability],
    ) -> Result<Self> {
        Self::start(path, endpoint, options, queue, profile, allowed, true)
    }

    /// Recover a journal and start a fresh session. The endpoint must be unused.
    ///
    /// # Errors
    /// Also refuses a history with a gap in its durable ticket prefix.
    pub fn open(
        path: &Path,
        endpoint: &Path,
        options: &FileOptions,
        queue: QueueOptions,
        profile: &Profile,
        allowed: &[Capability],
    ) -> Result<Self> {
        Self::start(path, endpoint, options, queue, profile, allowed, false)
    }

    fn start(
        path: &Path,
        endpoint: &Path,
        options: &FileOptions,
        queue: QueueOptions,
        profile: &Profile,
        allowed: &[Capability],
        create: bool,
    ) -> Result<Self> {
        let coordinated = |caps: &[Capability]| {
            caps.iter()
                .any(|c| matches!(c, Capability::CoordinatedWrites))
        };
        if !matches!(profile,Profile::MultiProcess{coordinator} if coordinator==Self::NAME)
            || queue.retention.is_none()
            || !coordinated(allowed)
            || !coordinated(&Self::capabilities(path)?)
            || path == endpoint
        {
            return Err(Error::Unsupported);
        }
        let (_, hash) = contract(options)?;
        let identity = session()?;
        let mut server = socket::bind(endpoint)?;
        let file = if create {
            Buffered::create(path, options, queue)?
        } else {
            Buffered::open(path, options, queue)?
        };
        file.force_sync()?;
        let broker = Arc::new(Broker::new(file, hash, identity)?);
        let handler = Arc::clone(&broker);
        server.start(move |mut stream| {
            let result = wire::read_request(&mut stream);
            match result {
                Ok(req) => {
                    let _ = handler.handle(req, |reply| wire::write_reply(&mut stream, reply));
                }
                Err(e) => {
                    let _ = wire::write_reply(&mut stream, Err(e));
                }
            }
        })?;
        Ok(Self {
            _server: server,
            broker,
            lease: Mutex::new(None),
        })
    }

    /// Read admission, fencing and snapshot counters.
    ///
    /// # Errors
    /// Reports stopped or uncertain ownership.
    pub fn stats(&self) -> Result<OwnerStats> {
        self.broker.stats()
    }

    /// Drain the accepted prefix and revoke all prior clients and the current lease.
    ///
    /// # Errors
    /// Refuses stale epochs. Reopen after an uncertain barrier.
    pub fn handoff(&self, expected: Epoch) -> Result<Epoch> {
        let mut lease = self.lease.lock().map_err(|_| Error::UnknownOutcome)?;
        let next = self.broker.handoff(expected)?;
        *lease = None;
        Ok(next)
    }

    /// Stop admission and observe the drain. Drop this handle before reopening.
    ///
    /// # Errors
    /// Reports uncertain publication or shutdown.
    pub fn shutdown(&self) -> Result<()> {
        self.broker.shutdown()
    }
}

impl Coordinator for LocalAuthority {
    fn acquire(&self) -> Result<Fence> {
        let mut lease = self.lease.lock().map_err(|_| Error::UnknownOutcome)?;
        if lease.is_some() {
            return Err(Error::Conflict);
        }
        let epoch = self.stats()?.epoch;
        *lease = Some(epoch);
        Ok(epoch.fence())
    }
    fn validate(&self, fence: &Fence) -> Result<bool> {
        let lease = self.lease.lock().map_err(|_| Error::UnknownOutcome)?;
        if !lease.is_some_and(|epoch| epoch.matches(fence)) {
            return Ok(false);
        }
        match self.stats() {
            Ok(stats) => Ok(*lease == Some(stats.epoch)),
            Err(Error::StaleOwner) => Ok(false),
            Err(error) => Err(error),
        }
    }
    fn release(&self, fence: Fence) -> Result<()> {
        let mut lease = self.lease.lock().map_err(|_| Error::UnknownOutcome)?;
        let current = lease
            .filter(|e| e.matches(&fence))
            .ok_or(Error::StaleOwner)?;
        self.broker.handoff(current)?;
        *lease = None;
        Ok(())
    }
}

/// A ticket is only valid on the session and epoch that issued it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RemoteTicket {
    epoch: Epoch,
    number: u64,
}
impl RemoteTicket {
    /// Original MPQ1 ticket, for diagnostics.
    #[must_use]
    pub fn number(self) -> u64 {
        self.number
    }
    /// Issuing session and epoch.
    #[must_use]
    pub fn epoch(self) -> Epoch {
        self.epoch
    }
}

/// Fully owned copy of one visible generation, valid after handoff or shutdown.
#[derive(Debug)]
pub struct RemoteSnapshot {
    pub through: u64,
    pub rows: Vec<Row>,
}

/// Synchronous local producer. Reconnect explicitly after handoff.
pub struct RemoteWriter {
    endpoint: PathBuf,
    schema: Record,
    contract: [u8; 32],
    epoch: Epoch,
}

impl Request {
    fn check(&self, reply: Reply) -> Result<Reply> {
        let valid = match self.op {
            Op::Hello | Op::Inspect => reply.value == 0,
            Op::Submit => reply.value != 0,
            Op::Barrier => reply.value >= self.ticket && reply.value <= reply.stats.durable,
            Op::Sync => {
                reply.value == reply.stats.durable && reply.stats.durable == reply.stats.accepted
            }
            Op::Read => (reply.value == 0) == reply.payload.is_empty(),
        };
        if !valid
            || self.op != Op::Read && !reply.payload.is_empty()
            || !matches!(self.op, Op::Hello | Op::Inspect) && self.epoch != reply.stats.epoch
        {
            return Err(Error::UnknownOutcome);
        }
        Ok(reply)
    }
    fn call(&self, path: &Path) -> Result<Reply> {
        self.check(socket::call(path, self)?)
    }
}

impl RemoteWriter {
    /// Connect using the same table, partition and schema as the owner.
    ///
    /// # Errors
    /// Refuses an unavailable endpoint or incompatible contract.
    pub fn connect(endpoint: &Path, options: &FileOptions) -> Result<Self> {
        let (schema, hash) = contract(options)?;
        let endpoint = std::env::current_dir()?.join(endpoint);
        let epoch = Request::new(Op::Hello, hash, Epoch::default())
            .call(&endpoint)?
            .stats
            .epoch;
        Ok(Self {
            endpoint,
            schema,
            contract: hash,
            epoch,
        })
    }

    /// Inspect a trusted endpoint without opening its data file.
    ///
    /// # Errors
    /// Rejects an unavailable or invalid endpoint.
    pub fn inspect(endpoint: &Path) -> Result<OwnerStats> {
        Ok(Request::new(Op::Inspect, [0; 32], Epoch::default())
            .call(endpoint)?
            .stats)
    }

    /// Epoch captured by the handshake.
    #[must_use]
    pub fn epoch(&self) -> Epoch {
        self.epoch
    }

    fn request(&self, op: Op) -> Request {
        Request::new(op, self.contract, self.epoch)
    }

    /// Submit a nonempty batch. Retry an uncertain submission with the same ID
    /// and identical rows only within the configured retention window.
    ///
    /// # Errors
    /// Reports type errors, conflicts, backpressure, stale ownership or a lost reply.
    pub fn accept(&self, id: [u8; 16], rows: &[Row]) -> Result<RemoteTicket> {
        let mut req = self.request(Op::Submit);
        req.id = id;
        req.payload =
            data::encode_rows(&self.schema, rows, data::encoded_size(&self.schema, rows)?)?;
        let reply = req.call(&self.endpoint)?;
        Ok(RemoteTicket {
            epoch: self.epoch,
            number: reply.value,
        })
    }

    /// Wait for a ticket prefix, returning the durable ticket number.
    ///
    /// # Errors
    /// Refuses foreign tickets and uncertain publication.
    pub fn barrier(&self, ticket: RemoteTicket) -> Result<u64> {
        if ticket.epoch != self.epoch {
            return Err(Error::StaleOwner);
        }
        let mut req = self.request(Op::Barrier);
        req.ticket = ticket.number;
        Ok(req.call(&self.endpoint)?.value)
    }

    /// Drain through the prefix observed at the owner.
    ///
    /// # Errors
    /// Reports stale ownership, lost replies and failed publication.
    pub fn force_sync(&self) -> Result<u64> {
        Ok(self.request(Op::Sync).call(&self.endpoint)?.value)
    }

    /// Copy one bounded snapshot. The broker pins the source during transmission.
    ///
    /// # Errors
    /// Reports stale ownership, scan errors, excessive size or incomplete replies.
    pub fn snapshot(&self) -> Result<RemoteSnapshot> {
        let reply = self.request(Op::Read).call(&self.endpoint)?;
        let rows = if reply.payload.is_empty() {
            Vec::new()
        } else {
            data::decode(&self.schema, &reply.payload)?
        };
        Ok(RemoteSnapshot {
            through: reply.value,
            rows,
        })
    }
}
