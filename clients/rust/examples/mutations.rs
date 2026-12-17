//! Conditional updates and deletion barriers on a strict versioned file.
mod trades;
use mpblaze_base::{
    Error, Key, Result,
    accelerators::{
        Column, ColumnarWriter, FileFactory, FileOptions, InsertOptions, RangeDelete, RangeWriter,
        RetryPolicy, Values,
    },
    concurrency::Snapshots,
    engine::{Cell, Local, Partition, Row},
    mutation::{Range, Version},
    query::{Query, Reader},
    write::{Batch, Operation, Patch, Writer},
};
use std::{path::Path, time::Instant};

fn options() -> FileOptions {
    let source = trades::options();
    let mut schema = source.schema;
    let mut revision = schema.fields[0].clone();
    revision.id = 3;
    revision.name = "revision".into();
    schema.fields.push(revision);
    schema.revision_field = Some(3);
    FileOptions::mutable(source.table_id, source.partition, schema)
}

fn quote(id: u64, price: i64, revision: u64) -> Row {
    let mut row = trades::trade(id, price);
    row.push(Cell::U64(revision));
    row
}

fn key(id: u64) -> Key {
    id.to_le_bytes().to_vec()
}

fn interval(a: u64, b: u64) -> Range {
    Range {
        start: key(a),
        end: key(b),
    }
}

fn correction(file: &Partition, id: u64, base: Version) -> Result<Operation> {
    Ok(Operation::Patch {
        key: key(id),
        revision: 2,
        patch: Patch {
            base,
            field_mask: vec![2],
            value: file.encode_patch(&[2], &[Cell::I64(90)])?,
        },
    })
}

fn remove(file: &Partition, range: Range) -> Result<()> {
    file.delete_ranges(
        Batch::durable(vec![RangeDelete { range, revision: 3 }]),
        &RetryPolicy::Disabled,
    )?;
    Ok(())
}

fn create(path: &Path) -> Result<()> {
    let file = Local.create_file(path, &options())?;
    let mut batch = trades::columns(&[7, 8, 9], &[120, 110, 100]);
    batch.columns.push(Column {
        field: 3,
        values: Values::U64(&[1; 3]),
        validity: None,
    });
    file.insert_columns(Batch::durable(vec![batch]), &InsertOptions::default())?;
    let base = file
        .get(&file.snapshot()?, &key(7))?
        .ok_or(Error::Corrupt)?
        .version;
    file.mutate(Batch::durable(vec![correction(&file, 7, base)?]))?;
    let intermediate = file.snapshot()?;
    remove(&file, interval(7, 9))?;
    assert!(matches!(
        file.mutate(Batch::durable(vec![correction(&file, 7, base)?])),
        Err(Error::Conflict)
    ));
    file.accept(Batch::durable(vec![quote(8, 999, 2)]))?;
    let patched = file.get(&intermediate, &key(7))?.ok_or(Error::Corrupt)?;
    assert_eq!(patched.row, quote(7, 90, 2));
    drop(file);
    let reopened = Local.open_file(path, &options())?;
    let guard = reopened.snapshot()?;
    let rows = reopened
        .read(&guard, &Query::all(reopened.schema()))?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(rows, [quote(9, 100, 1)]);
    let coverage = reopened.mutation_coverage(&guard, &interval(7, 9))?;
    assert_eq!(coverage.watermark, Some(4));
    println!(
        "price=90 stale=Conflict deleted=[7,9) visible=9 through={}",
        coverage.through
    );
    Ok(())
}

fn measure(file: &Partition, label: &str) -> Result<Vec<Row>> {
    let guard = file.snapshot()?;
    let needle = key(8_192);
    let now = Instant::now();
    let point = file.get(&guard, &needle)?.ok_or(Error::Corrupt)?.row;
    let cold = now.elapsed().as_micros();
    let now = Instant::now();
    for _ in 0..256 {
        assert_eq!(file.get(&guard, &needle)?.ok_or(Error::Corrupt)?.row, point);
    }
    let warm = now.elapsed().as_nanos() / 256;
    let mut query = Query::all(file.schema());
    query.range = Some(interval(8_000, 8_512));
    let now = Instant::now();
    let rows = file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?;
    let range = now.elapsed().as_micros();
    assert_eq!(rows.len(), 512);
    assert_eq!(rows[192], point);
    query.index = Some("full".into());
    let reference = file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?;
    assert_eq!(rows, reference);
    println!("profile={label} cold_us={cold} get_ns={warm} range_us={range}");
    Ok(rows)
}

fn bench() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("prices");
    let file = Local.create_file(&path, &options())?;
    let start = Instant::now();
    file.accept(Batch::durable(
        (0..16_384).map(|id| quote(id, 90, 1)).collect(),
    ))?;
    println!(
        "initial_us={} bytes={}",
        start.elapsed().as_micros(),
        path.metadata()?.len()
    );
    let original = measure(&file, "base")?;
    let start = Instant::now();
    let updates = (8_000..8_256_u32)
        .map(|id| {
            let base = Version {
                revision: 1,
                commit_seq: 1,
                op_index: id,
            };
            correction(&file, u64::from(id), base)
        })
        .collect::<Result<Vec<_>>>()?;
    file.mutate(Batch::durable(updates))?;
    remove(&file, interval(8_256, 8_512))?;
    file.accept(Batch::durable(
        (8_256..8_512).map(|id| quote(id, 90, 4)).collect(),
    ))?;
    println!(
        "changes_us={} bytes={}",
        start.elapsed().as_micros(),
        path.metadata()?.len()
    );
    let overlay = measure(&file, "delta")?;
    for (a, b) in original.iter().zip(overlay) {
        assert_eq!(a[..2], b[..2]);
    }
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("create") => create(Path::new(&args.next().ok_or(Error::ContractMismatch)?)),
        Some("bench") => bench(),
        _ => Err(Error::Unsupported),
    }
}
