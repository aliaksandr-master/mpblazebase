//! One local transaction per stream. The checksum covers the entire header
//! and opaque payload. EOF is required before admitting a request.
use std::io::{Read, Write};

use zerocopy::{
    FromBytes, Immutable, IntoBytes, Unaligned,
    little_endian::{U32, U64},
};

use super::{Epoch, Op, OwnerStats, Reply, Request};
use crate::{Error, Result, engine::data::MAX_BYTES};

const REQUEST: [u8; 4] = *b"MPW1";
const REPLY: [u8; 4] = *b"MPR1";

#[derive(Default, FromBytes, IntoBytes, Immutable, Unaligned)]
#[repr(C)]
struct Head<T> {
    magic: [u8; 4],
    code: u8,
    reserved: [u8; 3],
    bytes: U32,
    session: [u8; 16],
    number: U64,
    fields: T,
}

#[derive(Default, FromBytes, IntoBytes, Immutable, Unaligned)]
#[repr(C)]
struct Command {
    contract: [u8; 32],
    id: [u8; 16],
    ticket: U64,
}

#[derive(Default, FromBytes, IntoBytes, Immutable, Unaligned)]
#[repr(C)]
struct Response {
    accepted: U64,
    durable: U64,
    pins: U64,
    fenced: U64,
    pending: U64,
    retries: U64,
    value: U64,
}

impl<T: Default + FromBytes + IntoBytes + Immutable + Unaligned> Head<T> {
    fn new(magic: [u8; 4], code: u8, epoch: Epoch, fields: T) -> Self {
        Self {
            magic,
            code,
            session: epoch.session,
            number: epoch.number.into(),
            fields,
            ..Self::default()
        }
    }

    fn epoch(&self) -> Epoch {
        Epoch {
            session: self.session,
            number: self.number.get(),
        }
    }

    fn checksum(&self, payload: &[u8]) -> blake3::Hash {
        blake3::Hasher::new()
            .update(self.as_bytes())
            .update(payload)
            .finalize()
    }

    fn send(mut self, out: &mut impl Write, payload: &[u8]) -> Result<()> {
        if payload.len() > MAX_BYTES {
            return Err(Error::Backpressure);
        }
        self.bytes = u32::try_from(payload.len())
            .map_err(|_| Error::Backpressure)?
            .into();
        out.write_all(self.as_bytes())?;
        out.write_all(payload)?;
        out.write_all(self.checksum(payload).as_bytes())?;
        Ok(())
    }

    fn receive(input: &mut impl Read, magic: [u8; 4]) -> Result<(Self, Vec<u8>)> {
        let mut head = Self::default();
        input.read_exact(head.as_mut_bytes())?;
        let bytes = head.bytes.get() as usize;
        if head.magic != magic || head.reserved != [0; 3] || bytes > MAX_BYTES {
            return Err(Error::Corrupt);
        }
        let mut payload = vec![0; bytes];
        input.read_exact(&mut payload)?;
        let mut digest = [0; 32];
        input.read_exact(&mut digest)?;
        if head.checksum(&payload) != digest || input.read(&mut [0])? != 0 {
            return Err(Error::Corrupt);
        }
        Ok((head, payload))
    }
}

// Keep both directions exhaustive while isolating tags from Rust enum order.
macro_rules! tags {
    ($encode:ident, $decode:ident, $ty:ident, $arg:ty, $($variant:ident = $code:literal),+ $(,)? $(; $extra:pat => $fallback:expr)?) => {
        fn $encode(value: $arg) -> u8 {
            match value {
                $($ty::$variant => $code,)+
                $($extra => $fallback,)?
            }
        }

        fn $decode(code: u8) -> Result<$ty> {
            match code {
                $($code => Ok($ty::$variant),)+
                _ => Err(Error::Corrupt),
            }
        }
    };
}

tags!(
    opcode,
    operation,
    Op,
    Op,
    Hello = 1,
    Inspect = 2,
    Submit = 3,
    Barrier = 4,
    Sync = 5,
    Read = 6
);
tags!(status, failure, Error, &Error,
    InvalidSchema = 1,
    ContractMismatch = 2,
    Unsupported = 3,
    Corrupt = 4,
    Conflict = 5,
    Backpressure = 6,
    OutOfSpace = 7,
    Sealed = 8,
    StaleOwner = 9,
    InvalidSnapshot = 10,
    UnknownOutcome = 11;
    Error::Io(_) => status(&Error::UnknownOutcome)
);

fn validate(req: &Request) -> Result<()> {
    let handshake = matches!(req.op, Op::Hello | Op::Inspect);
    if (handshake && req.epoch != Epoch::default())
        || (!handshake && req.epoch.number == 0)
        || (req.op == Op::Inspect && req.contract != [0; 32])
        || (req.op != Op::Submit && req.id != [0; 16])
        || (req.op == Op::Submit) == req.payload.is_empty()
        || (req.op == Op::Barrier) != (req.ticket != 0)
    {
        return Err(Error::Corrupt);
    }
    Ok(())
}

pub(super) fn write_request(out: &mut impl Write, req: &Request) -> Result<()> {
    validate(req)?;
    let fields = Command {
        contract: req.contract,
        id: req.id,
        ticket: req.ticket.into(),
    };
    Head::new(REQUEST, opcode(req.op), req.epoch, fields).send(out, &req.payload)
}

pub(super) fn read_request(input: &mut impl Read) -> Result<Request> {
    let (head, payload) = Head::<Command>::receive(input, REQUEST)?;
    let req = Request {
        op: operation(head.code)?,
        epoch: head.epoch(),
        contract: head.fields.contract,
        id: head.fields.id,
        ticket: head.fields.ticket.get(),
        payload,
    };
    validate(&req)?;
    Ok(req)
}

pub(super) fn write_reply(out: &mut impl Write, reply: Result<Reply>) -> Result<()> {
    let reply = match reply {
        Ok(reply) => reply,
        Err(error) => {
            return Head::new(REPLY, status(&error), Epoch::default(), Response::default())
                .send(out, &[]);
        }
    };
    let stats = reply.stats;
    let fields = Response {
        accepted: stats.accepted.into(),
        durable: stats.durable.into(),
        pins: stats.pins.into(),
        fenced: stats.fenced.into(),
        pending: stats.pending.into(),
        retries: stats.retries.into(),
        value: reply.value.into(),
    };
    Head::new(REPLY, 0, stats.epoch, fields).send(out, &reply.payload)
}

pub(super) fn read_reply(input: &mut impl Read) -> Result<Reply> {
    // A damaged reply cannot establish even a rejection. Only a complete,
    // canonical error frame may carry a definite failure to the caller.
    let (head, payload) =
        Head::<Response>::receive(input, REPLY).map_err(|_| Error::UnknownOutcome)?;
    let epoch = head.epoch();
    let fields = head.fields;
    if head.code != 0 {
        if epoch != Epoch::default()
            || fields.as_bytes().iter().any(|&v| v != 0)
            || !payload.is_empty()
        {
            return Err(Error::UnknownOutcome);
        }
        return Err(failure(head.code).unwrap_or(Error::UnknownOutcome));
    }
    let stats = OwnerStats {
        epoch,
        accepted: fields.accepted.get(),
        durable: fields.durable.get(),
        pins: fields.pins.get(),
        fenced: fields.fenced.get(),
        pending: fields.pending.get(),
        retries: fields.retries.get(),
    };
    let value = fields.value.get();
    if epoch.number == 0
        || stats.accepted.checked_sub(stats.durable) != Some(stats.pending)
        || value > stats.accepted
    {
        return Err(Error::UnknownOutcome);
    }
    Ok(Reply {
        stats,
        value,
        payload,
    })
}

#[cfg(test)]
#[path = "wire.tests.rs"]
mod tests;
