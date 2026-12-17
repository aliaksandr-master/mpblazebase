//! Latest price by trade identity, with application revisions and snapshot tokens.
mod trades;
use mpblaze_base::{
    Error, Result,
    accelerators::{Column, ColumnarWriter, FileFactory, FileOptions, InsertOptions, Values},
    concurrency::Snapshots,
    engine::{Cell, Local, Row},
    query::{Query, Reader},
    write::{Batch, Writer},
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
    FileOptions::versioned(source.table_id, source.partition, schema)
}

fn quote(id: u64, price: i64, revision: u64) -> Row {
    let mut row = trades::trade(id, price);
    row.push(Cell::U64(revision));
    row
}

fn create(path: &Path) -> Result<()> {
    let file = Local.create_file(path, &options())?;
    file.accept(Batch::durable(vec![quote(42, 120, 8), quote(42, 150, 7)]))?;
    let old = file.snapshot()?;
    let mut changes = trades::columns(&[42, 42], &[110, 90]);
    changes.columns.push(Column {
        field: 3,
        values: Values::U64(&[8, 8]),
        validity: None,
    });
    file.insert_columns(Batch::durable(vec![changes]), &InsertOptions::default())?;
    let key = 42u64.to_le_bytes().to_vec();
    let before = file.get(&old, &key)?.ok_or(Error::Corrupt)?;
    assert_eq!(before.row, quote(42, 120, 8));
    let after = file.get(&file.snapshot()?, &key)?.ok_or(Error::Corrupt)?;
    assert_eq!(after.row, quote(42, 90, 8));
    drop(file);
    let reopened = Local.open_file(path, &options())?;
    let current = reopened
        .get(&reopened.snapshot()?, &key)?
        .ok_or(Error::Corrupt)?;
    assert_eq!(current.row, after.row);
    let token = current.version;
    assert_eq!(
        (token.revision, token.commit_seq, token.op_index),
        (8, 2, 1)
    );
    println!(
        "key=42 old_price=120 current_price=90 revision={} commit={} operation={}",
        token.revision, token.commit_seq, token.op_index
    );
    Ok(())
}

fn bench() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ticks");
    let file = Local.create_file(&path, &options())?;
    // Three quarters of submissions target eight keys. Every third update
    // has an older revision. The final quarter covers a wider key space.
    let rows = (0..65_536u64)
        .map(|i| {
            let key = if i % 4 == 0 {
                8 + (i / 4) % 1024
            } else {
                (i / 4) % 8
            };
            let revision = if i % 3 == 0 { i / 4 } else { i };
            Ok(quote(
                key,
                i64::try_from(i).map_err(|_| Error::InvalidSchema)?,
                revision,
            ))
        })
        .collect::<Result<Vec<_>>>()?;
    let start = Instant::now();
    file.accept(Batch::durable(rows))?;
    let write = start.elapsed();
    let guard = file.snapshot()?;
    let mut query = Query::all(file.schema());
    let scan = |q: &Query| -> Result<_> {
        let start = Instant::now();
        let data = file.read(&guard, q)?.collect::<Result<Vec<_>>>()?;
        Ok((data, start.elapsed().as_micros()))
    };
    let (winners, cold) = scan(&query)?;
    let (again, warm) = scan(&query)?;
    query.index = Some("full".into());
    let (reference, full) = scan(&query)?;
    assert_eq!(reference.len(), 1032);
    assert_eq!(winners, reference);
    assert_eq!(again, reference);
    println!(
        "physical_rows=65536 visible_keys={} bytes={} durable_us={} cold_us={cold} warm_us={warm} full_us={full}",
        reference.len(),
        path.metadata()?.len(),
        write.as_micros()
    );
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
