//! A group of admitted requests and one immutable MPG1 run share a single
//! publication. Tickets belong to requests, generations belong to groups.
use super::{
    Disk, Header, Partition, Row, Usage,
    buffered::{QueueOptions, Receipt, Submission},
    checked_prefix, data, disk,
};
use crate::{Error, Result, accelerators::FileOptions, schema::Record};
use std::{
    cmp::Ordering,
    collections::{HashMap, HashSet},
    path::Path,
    time::{SystemTime, UNIX_EPOCH},
};
mod wire;
pub(super) use wire::frame_size;
#[cfg(test)]
#[path = "journal.tests.rs"]
mod tests;

pub(super) fn create(path: &Path, opts: &FileOptions) -> Result<Partition> {
    let header = Header::buffered(opts)?;
    let disk = Disk::create(path, &header.encode()?)?;
    Ok(Partition::new(header, disk, Usage::default(), false))
}

pub(super) fn open(path: &Path, opts: &FileOptions) -> Result<(Partition, Vec<Receipt>)> {
    open_tuned(path, opts, 0)
}

pub(super) fn open_tuned(
    path: &Path,
    opts: &FileOptions,
    reuse: usize,
) -> Result<(Partition, Vec<Receipt>)> {
    let expected = Header::buffered(opts)?;
    let disk = Disk::open(path, false)?;
    let header = Header::decode(disk.header(), false)?;
    if !header.journal() {
        return Err(Error::Unsupported);
    }
    if !header.matches_contract(&expected) {
        return Err(Error::ContractMismatch);
    }
    let mut receipts = Vec::new();
    let (usage, maximum) = recover(&disk, &header, reuse, |receipt| receipts.push(receipt))?;
    disk.confirm_recovery()?;
    let file = Partition::new(header, disk, usage, false);
    file.state()?.maximum = maximum;
    Ok((file, receipts))
}

pub(super) fn now() -> Result<u64> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| Error::Unsupported)?;
    u64::try_from(elapsed.as_nanos()).map_err(|_| Error::Unsupported)
}

pub(super) fn hash(schema: &Record, rows: &[Row]) -> Result<[u8; 32]> {
    let size = data::encoded_size(schema, rows)?;
    Ok(blake3::hash(&data::encode_rows(schema, rows, size)?).into())
}

fn compare(keys: &[usize], a: &Row, b: &Row) -> Ordering {
    keys.iter()
        .map(|&i| data::compare(&a[i], &b[i]))
        .find(|v| !v.is_eq())
        .unwrap_or(Ordering::Equal)
}

pub(super) fn publish(
    file: &Partition,
    submissions: Vec<Submission>,
    config: QueueOptions,
) -> Result<Vec<Receipt>> {
    prepare(file.schema(), submissions, config, 1, Vec::new())?.publish(file, config, drop)
}

pub(super) struct Prepared {
    pages: Vec<u8>,
    receipts: Vec<Receipt>,
    lengths: Vec<usize>,
    indices: Vec<usize>,
    admitted_at: u64,
    pub(super) parallel: bool,
    pub(super) reused: bool,
}

pub(super) fn prepare(
    schema: &Record,
    submissions: Vec<Submission>,
    config: QueueOptions,
    workers: usize,
    mut pages: Vec<u8>,
) -> Result<Prepared> {
    let mut rows = Vec::with_capacity(submissions.iter().map(|s| s.rows.len()).sum());
    let mut receipts = Vec::with_capacity(submissions.len());
    let mut lengths = Vec::with_capacity(submissions.len());
    // For a single unchanged request its content hash is the page hash.
    let direct = submissions.len() == 1 && !config.reorder && submissions[0].hash.is_none();
    let mut admitted_at = 0;
    for submission in submissions {
        admitted_at = admitted_at.max(submission.admitted_at);
        let hash = match submission.hash {
            Some(hash) => hash,
            None if direct => [0; 32],
            None => hash(schema, &submission.rows)?,
        };
        lengths.push(submission.rows.len());
        receipts.push(Receipt {
            ticket: submission.ticket,
            commit: 0,
            retry_id: submission.retry_id,
            hash,
            expires: 0,
        });
        rows.extend(submission.rows);
    }
    let size = data::encoded_size(schema, &rows)?;
    frame_size(size, rows.len(), receipts.len())?;
    let mut indices: Vec<_> = (0..rows.len()).collect();
    if config.reorder {
        let keys = data::sort_indices(schema);
        indices.sort_by(|&a, &b| compare(&keys, &rows[a], &rows[b]));
        rows = indices
            .iter()
            .map(|&i| std::mem::take(&mut rows[i]))
            .collect();
    }
    let reused = pages.capacity() >= size;
    let parallel = data::pages::prepare(&mut pages, schema, &rows, size, workers)?;
    if direct {
        receipts[0].hash = blake3::hash(&pages).into();
    }
    Ok(Prepared {
        pages,
        receipts,
        lengths,
        indices,
        admitted_at,
        parallel,
        reused,
    })
}

impl Prepared {
    pub(super) fn publish(
        mut self,
        file: &Partition,
        config: QueueOptions,
        recycle: impl FnOnce(Vec<u8>),
    ) -> Result<Vec<Receipt>> {
        let rows = self.indices.len();
        let bytes = frame_size(self.pages.len(), rows, self.receipts.len())?;
        let commit = file.publish(rows, bytes, || {
            // Stamp retry expiry only once the previous publication succeeded.
            let payload = wire::encode(
                &mut self.receipts,
                &self.lengths,
                &self.indices,
                &self.pages,
                config,
                self.admitted_at,
            )?;
            recycle(self.pages);
            Ok(payload)
        })?;
        for receipt in &mut self.receipts {
            receipt.commit = commit;
        }
        Ok(self.receipts)
    }
}

// Scanners borrow the inner pages from the already chain-checked frame.
// Only recovery and Check need to replay and verify the retry ledger.
pub(super) fn pages<'a>(header: &Header, payload: &'a [u8]) -> Result<&'a [u8]> {
    indexed_pages(header, payload, None)
}

pub(super) fn indexed_pages<'a>(
    header: &Header,
    payload: &'a [u8],
    operations: Option<&mut Vec<u32>>,
) -> Result<&'a [u8]> {
    if !header.journal() {
        return Ok(payload);
    }
    let group = wire::Group::read(&header.schema, payload)?;
    if let Some(operations) = operations {
        operations.extend(group.positions.iter().map(|pos| pos.get()));
    }
    Ok(group.pages)
}

pub(super) fn check(disk: &Disk<impl disk::Backend>, header: &Header) -> Result<Usage> {
    recover(disk, header, 0, |_| {}).map(|(usage, _)| usage)
}

fn recover(
    disk: &Disk<impl disk::Backend>,
    header: &Header,
    reuse: usize,
    mut emit: impl FnMut(Receipt),
) -> Result<(Usage, Option<Row>)> {
    let mut tickets = HashSet::new();
    let mut retained = HashMap::new();
    let mut commit = 0;
    let schema = &header.schema;
    let keys = data::sort_indices(schema);
    let mut maximum: Option<Row> = None;
    let mut decoder = data::pages::Decoder::default();
    let usage = checked_prefix(disk, header, |payload| {
        let frame = wire::Group::read(schema, payload)?;
        let rows = decoder.rows(schema, frame.pages, reuse)?;
        commit += 1;
        if !keys.is_empty()
            && let Some(row) = rows.iter().max_by(|a, b| compare(&keys, a, b))
        {
            let key: Row = keys.iter().map(|&i| row[i].clone()).collect();
            if maximum
                .as_ref()
                .is_none_or(|old| super::ordered::compare_keys(old, &key).is_lt())
            {
                maximum = Some(key);
            }
        }
        let count = rows.len();
        let logical = frame.restore(&keys, rows)?;
        let mut rest = logical.as_slice();
        for (receipt, len) in frame.receipts(commit) {
            let batch = rest.split_off(..len).ok_or(Error::Corrupt)?;
            if !tickets.insert(receipt.ticket)
                || receipt.retry_id.is_some_and(|id| {
                    retained
                        .insert(id, receipt.expires)
                        .is_some_and(|expiry| expiry > frame.timestamp())
                })
                || receipt.hash != hash(schema, batch).map_err(|_| Error::Corrupt)?
            {
                return Err(Error::Corrupt);
            }
            emit(receipt);
        }
        Ok(count)
    })?;
    Ok((usage, maximum))
}
