//! The admission mutex orders epoch checks, ticket assignment and barrier cuts.
//! Neither socket delivery nor copying an immutable snapshot needs that lock.
use super::{Epoch, Op, OwnerStats, Reply, Request};
use crate::{
    Error, Result, Ticket,
    concurrency::{Snapshot, Snapshots},
    engine::{Buffered, Guard, Usage, data},
    query::{Query, Reader},
    write::{Batch, Durability, Ordering, Writer},
};
use std::{
    collections::HashSet,
    sync::{
        Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering::Relaxed},
    },
};

pub(super) struct Broker {
    file: Buffered,
    contract: [u8; 32],
    gate: Mutex<Gate>,
    pins: AtomicUsize,
}

enum Phase {
    Active,
    Failed,
    Closed,
}

struct Gate {
    epoch: Epoch,
    phase: Phase,
    fenced: u64,
    // Earlier tickets become valid again only after a successful ID replay.
    previous: Ticket,
    reissued: HashSet<Ticket>,
}

impl Gate {
    fn active(&self) -> Result<()> {
        match self.phase {
            Phase::Active => Ok(()),
            Phase::Failed => Err(Error::UnknownOutcome),
            Phase::Closed => Err(Error::StaleOwner),
        }
    }

    fn validate(&mut self, expected: Epoch) -> Result<()> {
        self.active()?;
        if expected != self.epoch {
            self.fenced = self.fenced.saturating_add(1);
            return Err(Error::StaleOwner);
        }
        Ok(())
    }
}

struct Delivery<'a> {
    guard: Guard<'a>,
    pins: &'a AtomicUsize,
}

impl Drop for Delivery<'_> {
    fn drop(&mut self) {
        self.pins.fetch_sub(1, Relaxed);
    }
}

fn check_size(usage: Usage, width: usize) -> Result<()> {
    if usage.bytes > data::MAX_BYTES
        || usage
            .rows
            .checked_mul(width)
            .is_none_or(|n| n > data::MAX_CELLS)
    {
        return Err(Error::Backpressure);
    }
    Ok(())
}

impl Broker {
    pub(super) fn new(file: Buffered, contract: [u8; 32], session: [u8; 16]) -> Result<Self> {
        let previous = file.queue_metrics(true)?.accepted;
        Ok(Self {
            file,
            contract,
            gate: Mutex::new(Gate {
                epoch: Epoch { session, number: 1 },
                phase: Phase::Active,
                fenced: 0,
                previous,
                reissued: HashSet::new(),
            }),
            pins: AtomicUsize::default(),
        })
    }

    fn lock(&self) -> Result<MutexGuard<'_, Gate>> {
        self.gate.lock().map_err(|_| Error::UnknownOutcome)
    }

    fn sample(&self, gate: &Gate, live: bool) -> Result<OwnerStats> {
        let metrics = self.file.queue_metrics(live)?;
        Ok(OwnerStats {
            epoch: gate.epoch,
            accepted: metrics.accepted,
            durable: metrics.durable_through,
            pending: metrics.barrier_lag,
            retries: metrics.retry_hits,
            pins: self.pins.load(Relaxed) as u64,
            fenced: gate.fenced,
        })
    }

    pub(super) fn stats(&self) -> Result<OwnerStats> {
        let gate = self.lock()?;
        gate.active()?;
        self.sample(&gate, true)
    }

    fn drain(&self, gate: &mut Gate) -> Result<Ticket> {
        gate.phase = Phase::Failed;
        let progress = self.file.force_sync()?;
        let durable = progress.durable_through.unwrap_or(0);
        if durable != progress.accepted {
            return Err(Error::UnknownOutcome);
        }
        gate.phase = Phase::Active;
        Ok(durable)
    }

    pub(super) fn handoff(&self, expected: Epoch) -> Result<Epoch> {
        let mut gate = self.lock()?;
        gate.validate(expected)?;
        let next = expected.number.checked_add(1).ok_or(Error::OutOfSpace)?;
        gate.previous = self.drain(&mut gate)?;
        gate.reissued.clear();
        gate.epoch.number = next;
        Ok(gate.epoch)
    }

    pub(super) fn shutdown(&self) -> Result<()> {
        let mut gate = self.lock()?;
        if matches!(gate.phase, Phase::Closed) {
            return Ok(());
        }
        gate.active()?;
        self.drain(&mut gate)?;
        gate.phase = Phase::Failed;
        self.file.shutdown()?;
        gate.phase = Phase::Closed;
        Ok(())
    }

    fn submit(&self, gate: &mut Gate, req: &Request) -> Result<Ticket> {
        let schema = self.file.schema();
        let operations = data::decode(schema, &req.payload)?;
        let size = data::encoded_size(schema, &operations)?;
        if data::encode_rows(schema, &operations, size)? != req.payload {
            return Err(Error::Corrupt);
        }
        let ticket = self.file.accept(Batch {
            retry_id: Some(req.id),
            ordering: Ordering::Ordered,
            durability: Durability::Buffered,
            operations,
        })?;
        if ticket <= gate.previous {
            gate.reissued.insert(ticket);
        }
        Ok(ticket)
    }

    fn admit(&self, gate: &mut Gate, req: &Request) -> Result<(Reply, Option<Delivery<'_>>)> {
        if req.op != Op::Inspect {
            if req.contract != self.contract {
                return Err(Error::ContractMismatch);
            }
            if req.op == Op::Hello {
                gate.active()?;
            } else {
                gate.validate(req.epoch)?;
            }
        }
        let mut delivery = None;
        let value = match req.op {
            Op::Hello | Op::Inspect => 0,
            Op::Submit => self.submit(gate, req)?,
            Op::Barrier => {
                if req.ticket <= gate.previous && !gate.reissued.contains(&req.ticket) {
                    return Err(Error::Conflict);
                }
                self.file.barrier(req.ticket)?.durable_through.unwrap_or(0)
            }
            Op::Sync => self.drain(gate)?,
            Op::Read => {
                let guard = self.file.snapshot()?;
                let through = guard.visible_through();
                self.pins.fetch_add(1, Relaxed);
                delivery = Some(Delivery {
                    guard,
                    pins: &self.pins,
                });
                through
            }
        };
        Ok((
            Reply {
                stats: self.sample(gate, req.op != Op::Inspect)?,
                value,
                payload: Vec::new(),
            },
            delivery,
        ))
    }

    fn prepare(&self, req: &Request) -> Result<(Reply, Option<Delivery<'_>>)> {
        let mut gate = self.lock()?;
        let result = self.admit(&mut gate, req);
        if matches!(result, Err(Error::UnknownOutcome)) {
            gate.phase = Phase::Failed;
        }
        result
    }

    fn copy(&self, guard: &Guard<'_>) -> Result<Vec<u8>> {
        let schema = self.file.schema();
        check_size(guard.usage, schema.fields.len())?;
        let rows = self.file.read(guard, &Query::all(schema))?.materialize()?;
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        data::encode_rows(schema, &rows, data::encoded_size(schema, &rows)?)
    }

    pub(super) fn handle(
        &self,
        req: Request,
        send: impl FnOnce(Result<Reply>) -> Result<()>,
    ) -> Result<()> {
        let prepared = self.prepare(&req);
        drop(req);
        match prepared {
            Err(error) => send(Err(error)),
            Ok((reply, None)) => send(Ok(reply)),
            Ok((reply, Some(pin))) => send(
                self.copy(&pin.guard)
                    .map(|payload| Reply { payload, ..reply }),
            ),
        }
    }
}

#[cfg(test)]
#[path = "broker.tests.rs"]
mod tests;
