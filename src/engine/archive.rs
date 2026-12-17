//! A sealed checkpoint orders winners by the declared sort key and retains
//! deletion barriers in commit order. Only visible values enter the digest.
use super::{
    Guard, Partition, Row, checkpoint,
    data::{self, MAX_BYTES, pages},
    delta::{self, Mark},
    index::Catalog,
};
use crate::{
    Error, Result,
    query::{Query, Reader},
    schema::Record,
};

#[cfg(test)]
#[path = "archive.tests.rs"]
mod tests;

pub(super) struct Output {
    pub(super) payload: Vec<u8>,
    pub(super) rows: usize,
    pub(super) count: u64,
    pub(super) digest: [u8; 32],
}

fn digest(schema: &Record, rows: &[Row]) -> Result<[u8; 32]> {
    let mut hash = blake3::Hasher::new();
    hash.update(b"MPBlazeBase/MPS1/logical-rows\0")
        .update(&schema.contract_hash)
        .update(&(rows.len() as u64).to_le_bytes());
    if !rows.is_empty() {
        let size = data::encoded_size(schema, rows)?;
        hash.update(&data::encode_rows(schema, rows, size)?);
    }
    Ok(hash.finalize().into())
}

// The full scan has its own winner resolution, independent of the catalog
// used to construct the checkpoint.
fn scan(file: &Partition, guard: &Guard<'_>) -> Result<Vec<Row>> {
    let mut query = Query::all(file.schema());
    query.index = Some("full".into());
    file.read(guard, &query)?.collect()
}

fn retained(catalog: &Catalog) -> impl Iterator<Item = usize> + '_ {
    catalog.by_sort.iter().chain(&catalog.tombstones).copied()
}

// Index tags by physical row, including the implicit puts of raw groups.
// The sorted permutation can cross group boundaries in either direction.
fn marks(file: &Partition, guard: &Guard<'_>) -> Result<Vec<Mark>> {
    if !file.header.mutations() {
        return Ok(Vec::new());
    }
    let mut frames = file.frames(guard)?;
    let mut stream = checkpoint::Stream::new(&frames);
    let mut all = Vec::with_capacity(guard.usage.rows);
    while let Some((_, payload)) = frames.next_payload()? {
        let (pages, tags, _) = stream.next(&file.header, payload, None)?;
        if tags.is_empty() {
            all.resize(all.len() + checkpoint::rows(pages)?, Mark::Put);
        } else {
            all.extend(tags);
        }
    }
    if all.len() != guard.usage.rows {
        return Err(Error::Corrupt);
    }
    Ok(all)
}

pub(super) fn build(file: &Partition, guard: &Guard<'_>) -> Result<Output> {
    let schema = file.schema();
    let visible = scan(file, guard)?;
    let count = visible.len() as u64;
    let digest = digest(schema, &visible)?;
    drop(visible);
    let catalog = file.catalog(guard)?;
    let positions: Vec<_> = retained(catalog).collect();
    let rows = positions.len();
    let mut payload = Vec::new();
    if guard.prefix.generation != 0 {
        let mut tags = marks(file, guard)?;
        let prefix = if file.header.mutations() {
            let selected: Vec<_> = positions
                .iter()
                .map(|&row| std::mem::replace(&mut tags[row], Mark::Put))
                .collect();
            delta::prefix(schema, &selected, MAX_BYTES - checkpoint::prefix_size(rows))?
        } else {
            Vec::new()
        };
        drop(tags);
        let origins = positions
            .iter()
            .map(|&row| {
                let version = catalog.version(row)?;
                Ok((version.commit_seq, version.op_index))
            })
            .collect::<Result<Vec<_>>>()?;
        payload = checkpoint::encode_archive(&origins, &prefix)?;
        drop(origins);
        drop(prefix);
        let mut reader = catalog.reader(schema, file.frames(guard)?);
        pages::pack::append(
            &mut payload,
            schema,
            rows,
            schema.fields.len(),
            MAX_BYTES,
            |fields| reader.project(&positions, fields),
        )?;
    }
    Ok(Output {
        payload,
        rows,
        count,
        digest,
    })
}

// Tokens, patch masks and deletion floors are outside the logical hash.
// Compare them against the pinned source before publishing the new root.
pub(super) fn compare_tokens(
    source: &Partition,
    before: &Guard<'_>,
    prepared: &Partition,
    after: &Guard<'_>,
) -> Result<()> {
    let original = source.catalog(before)?;
    let output = prepared.catalog(after)?;
    if original.by_sort.len() != output.by_sort.len()
        || original.tombstones.len() != output.tombstones.len()
    {
        return Err(Error::Corrupt);
    }
    let old = marks(source, before)?;
    let new = marks(prepared, after)?;
    for (a, b) in retained(original).zip(retained(output)) {
        if original.version(a)? != output.version(b)? || old.get(a) != new.get(b) {
            return Err(Error::Corrupt);
        }
    }
    // A range tag includes the end but the start lives in the data pages.
    if !original.tombstones.is_empty() {
        let keys = |file: &Partition, guard: &Guard<'_>, index: &Catalog| {
            let schema = file.schema();
            let map = data::field_indices(schema);
            let fields: Vec<_> = schema.key_fields.iter().map(|id| map[id]).collect();
            index
                .reader(schema, file.frames(guard)?)
                .project(&index.tombstones, &fields)
        };
        if keys(source, before, original)? != keys(prepared, after, output)? {
            return Err(Error::Corrupt);
        }
    }
    Ok(())
}

pub(super) fn verify(
    file: &Partition,
    guard: &Guard<'_>,
    count: u64,
    expected: [u8; 32],
) -> Result<()> {
    file.check_guard(guard)?;
    if !file.frames(guard)?.sealed() {
        return Err(Error::Corrupt);
    }
    let schema = file.schema();
    let visible = scan(file, guard)?;
    if visible.len() as u64 != count || digest(schema, &visible)? != expected {
        return Err(Error::Corrupt);
    }
    let catalog = file.catalog(guard)?;
    if catalog.by_sort.iter().copied().ne(0..visible.len())
        || catalog
            .tombstones
            .iter()
            .copied()
            .ne(visible.len()..guard.usage.rows)
    {
        return Err(Error::Corrupt);
    }
    // Sorting equal values is stable. A tie must retain its source order,
    // as must the tail of deletion barriers regardless of their keys.
    let fields = data::sort_indices(schema);
    for i in 1..guard.usage.rows {
        let tied = i < visible.len() && fields.iter().all(|&f| visible[i - 1][f] == visible[i][f]);
        if tied || i > visible.len() {
            let a = catalog.version(i - 1)?;
            let b = catalog.version(i)?;
            if (a.commit_seq, a.op_index) >= (b.commit_seq, b.op_index) {
                return Err(Error::Corrupt);
            }
        }
    }
    Ok(())
}
