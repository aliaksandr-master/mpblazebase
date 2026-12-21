//! Length-delimited journal inside the checksummed MPT1 frame. No allocation
//! uses an unverified count as a capacity.
use super::{Entry, Event, Ledger, Matched, data, policy, rules};
use crate::{Error, Result, schema::Record};

#[derive(Default)]
pub(super) struct Out(Vec<u8>);

impl Out {
    pub(super) fn put(&mut self, bytes: &[u8]) -> Result<()> {
        data::pages::reserve(&mut self.0, bytes.len(), data::MAX_BYTES)?;
        self.0.extend_from_slice(bytes);
        Ok(())
    }

    pub(super) fn byte(&mut self, value: u8) -> Result<()> {
        self.put(&[value])
    }
    pub(super) fn count(&mut self, n: usize) -> Result<()> {
        self.put(
            &u32::try_from(n)
                .map_err(|_| Error::Backpressure)?
                .to_le_bytes(),
        )
    }
    pub(super) fn bytes(&mut self, bytes: &[u8]) -> Result<()> {
        self.count(bytes.len())?;
        self.put(bytes)
    }
    pub(super) fn digest(&self) -> [u8; 32] {
        *blake3::hash(&self.0).as_bytes()
    }
}

pub(super) struct Input<'a>(pub(super) &'a [u8]);

impl<'a> Input<'a> {
    pub(super) fn take<const N: usize>(&mut self) -> Result<[u8; N]> {
        let (value, rest) = self.0.split_first_chunk().ok_or(Error::Corrupt)?;
        self.0 = rest;
        Ok(*value)
    }
    pub(super) fn byte(&mut self) -> Result<u8> {
        Ok(self.take::<1>()?[0])
    }
    pub(super) fn flag(&mut self) -> Result<bool> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(Error::Corrupt),
        }
    }
    pub(super) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.take()?))
    }
    pub(super) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.take()?))
    }
    pub(super) fn i64(&mut self) -> Result<i64> {
        Ok(i64::from_le_bytes(self.take()?))
    }
    pub(super) fn bytes(&mut self) -> Result<&'a [u8]> {
        let n = self.u32()? as usize;
        self.0.split_off(..n).ok_or(Error::Corrupt)
    }
    pub(super) fn string(&mut self) -> Result<String> {
        std::str::from_utf8(self.bytes()?)
            .map(str::to_owned)
            .map_err(|_| Error::Corrupt)
    }
    pub(super) fn list<T>(
        &mut self,
        limit: usize,
        mut read: impl FnMut(&mut Self) -> Result<T>,
    ) -> Result<Vec<T>> {
        let n = self.u32()? as usize;
        if n > limit || n > self.0.len() {
            return Err(Error::Corrupt);
        }
        let mut values = Vec::new();
        for _ in 0..n {
            values.push(read(self)?);
        }
        Ok(values)
    }
}

fn write_entry(out: &mut Out, entry: &Entry) -> Result<()> {
    out.put(&entry.origin.0.to_le_bytes())?;
    out.put(&entry.origin.1.to_le_bytes())?;
    out.byte(u8::from(entry.barrier.is_some()))?;
    if let Some((key, revision, index)) = entry.barrier {
        out.put(&key)?;
        out.put(&revision.to_le_bytes())?;
        out.put(&index.to_le_bytes())?;
    }
    out.count(entry.hits.len())?;
    for index in &entry.hits {
        out.put(&index.to_le_bytes())?;
    }
    out.bytes(&entry.payload)?;
    out.byte(u8::from(entry.restored.is_some()))?;
    if let Some((commit, index)) = entry.restored {
        out.put(&commit.to_le_bytes())?;
        out.put(&index.to_le_bytes())?;
        out.byte(u8::from(entry.protected))?;
    }
    Ok(())
}

pub(super) fn encode(ledger: &Ledger) -> Result<Vec<u8>> {
    let mut out = Out::default();
    write_ledger(&mut out, ledger)?;
    Ok(out.0)
}

fn write_ledger(out: &mut Out, ledger: &Ledger) -> Result<()> {
    out.byte(u8::from(ledger.managed))?;
    out.put(&ledger.revision.to_le_bytes())?;
    out.count(ledger.rules.len())?;
    for rule in &ledger.rules {
        rules::write(out, rule)?;
    }
    out.count(ledger.events.len())?;
    for event in &ledger.events {
        out.put(&event.sequence.to_le_bytes())?;
        out.put(&event.policy_revision.to_le_bytes())?;
        out.put(&event.published.to_le_bytes())?;
        out.count(event.rules.len())?;
        for rule in &event.rules {
            out.put(&rule.index.to_le_bytes())?;
            out.bytes(rule.name.as_deref().unwrap_or_default().as_bytes())?;
            out.put(&rule.identity)?;
            out.byte(u8::from(rule.until.is_some()))?;
            if let Some(until) = rule.until {
                out.put(&until.to_le_bytes())?;
                out.byte(u8::from(rule.expired))?;
            }
        }
        out.count(event.entries.len())?;
        for entry in &event.entries {
            write_entry(out, entry)?;
        }
    }
    Ok(())
}

fn read_event(input: &mut Input<'_>, schema: &Record) -> Result<Event> {
    let sequence = input.u64()?;
    let policy_revision = input.u64()?;
    let published = input.i64()?;
    let rules = input.list(4096, |i| {
        let index = i.u32()?;
        let name = i.string()?;
        let identity = i.take()?;
        let until = i.flag()?.then(|| i.i64()).transpose()?;
        if until.is_some_and(|v| v <= published || name.is_empty()) {
            return Err(Error::Corrupt);
        }
        let expired = until.is_some() && i.flag()?;
        Ok(Matched {
            expired,
            index,
            name: (!name.is_empty()).then_some(name),
            identity,
            until,
        })
    })?;
    if sequence == 0 || rules.is_empty() || !rules.is_sorted_by(|a, b| a.index < b.index) {
        return Err(Error::Corrupt);
    }
    let entries = input.list(data::MAX_CELLS, |i| {
        let origin = (i.u64()?, i.u32()?);
        let barrier = if i.flag()? {
            Some((i.take()?, i.u64()?, i.u32()?))
        } else {
            None
        };
        let hits = i.list(rules.len(), Input::u32)?;
        if origin.0 == 0
            || origin.0 >= sequence
            || barrier.is_some() != schema.revision_field.is_some()
            || hits.is_empty()
            || !hits.is_sorted_by(|a, b| a < b)
            || hits.iter().any(|&v| v as usize >= rules.len())
        {
            return Err(Error::Corrupt);
        }
        let payload = i.bytes()?.to_vec();
        let mut protected = false;
        let restored = if i.flag()? {
            let target = (i.u64()?, i.u32()?);
            if target.0 <= sequence || !payload.is_empty() {
                return Err(Error::Corrupt);
            }
            protected = i.flag()?;
            Some(target)
        } else {
            None
        };
        let live = hits.iter().any(|&hit| {
            let rule = &rules[hit as usize];
            rule.until.is_some() && !rule.expired
        });
        if (live && restored.is_none()) == payload.is_empty() {
            return Err(Error::Corrupt);
        }
        Ok(Entry {
            origin,
            barrier,
            hits,
            payload,
            restored,
            protected,
        })
    })?;
    if entries.is_empty() {
        return Err(Error::Corrupt);
    }
    Ok(Event {
        sequence,
        policy_revision,
        published,
        rules,
        entries,
    })
}

pub(super) fn decode(schema: &Record, bytes: &[u8]) -> Result<Ledger> {
    let mut input = Input(bytes);
    let managed = input.flag()?;
    let revision = input.u64()?;
    let rules = input.list(4096, rules::read)?;
    policy::validate_stored(schema, &rules).map_err(|_| Error::Corrupt)?;
    let events = input.list(data::MAX_CELLS, |i| read_event(i, schema))?;
    if !input.0.is_empty()
        || !events.is_sorted_by(|a, b| a.sequence < b.sequence)
        || events.iter().any(|e| e.policy_revision > revision)
    {
        return Err(Error::Corrupt);
    }
    Ok(Ledger {
        managed,
        revision,
        rules,
        events,
    })
}

#[cfg(test)]
#[path = "codec.tests.rs"]
mod codec_tests;
