//! Rewrite a raw versioned partition while an earlier guard stays live.
mod trades;
use mpblaze_base::{
    Error, Result,
    accelerators::{Column, ColumnarWriter, FileFactory, FileOptions, InsertOptions, Values},
    concurrency::{Snapshot, Snapshots},
    engine::{Cell, CompactionOptions, Local, Partition, Row},
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::{path::Path, sync::Arc, time::Instant};

fn options() -> Result<FileOptions> {
    let source = trades::options();
    let mut schema = source.schema;
    let mut revision = schema.fields[0].clone();
    revision.id = 3;
    revision.name = "revision".into();
    schema.fields.push(revision);
    schema.revision_field = Some(3);
    let mut profile = FileOptions::mutable(source.table_id, source.partition, schema);
    profile.enable_compaction()?;
    Ok(profile)
}

fn quote(id: u64, price: i64, revision: u64) -> Row {
    let mut row = trades::trade(id, price);
    row.push(Cell::U64(revision));
    row
}

fn create(path: &Path) -> Result<()> {
    let file = Local.create_file(path, &options()?)?;
    let mut batch = trades::columns(&[7, 8], &[100, 200]);
    batch.columns.push(Column {
        field: 3,
        values: Values::U64(&[1, 1]),
        validity: None,
    });
    file.insert_columns(Batch::durable(vec![batch]), &InsertOptions::default())?;
    let first = file.snapshot()?;
    file.accept(Batch::durable(vec![quote(7, 150, 2)]))?;
    let key = file.encode_key(&[Cell::U64(7)])?;
    let token = file
        .get(&file.snapshot()?, &key)?
        .ok_or(Error::Corrupt)?
        .version;
    let settings =
        CompactionOptions::from_toml("[compaction]\npolicy='manual'\nfields_per_pass=1")?;
    let report = file.rewrite(&settings, false)?;
    assert!(report.published);
    assert_eq!(report.retained_rows, 2);
    assert_eq!(
        file.get(&first, &key)?.ok_or(Error::Corrupt)?.row,
        quote(7, 100, 1)
    );
    let now = file.snapshot()?;
    assert_eq!(now.visible_through(), 2);
    assert!(now.generation() > now.visible_through());
    assert_eq!(file.get(&now, &key)?.ok_or(Error::Corrupt)?.version, token);
    drop(first);
    drop(now);
    drop(file);
    let reopened = Local.open_file(path, &options()?)?;
    let current = reopened
        .get(&reopened.snapshot()?, &key)?
        .ok_or(Error::Corrupt)?;
    assert_eq!(current.version, token);
    assert_eq!(current.row, quote(7, 150, 2));
    println!(
        "price=150 commit={} input_rows={} retained_rows={} output_bytes={}",
        token.commit_seq, report.input_rows, report.retained_rows, report.output_bytes
    );
    Ok(())
}

fn append_timed(file: &Partition, start: u64) -> Result<u128> {
    let mut latency = Vec::new();
    for i in start..start + 100 {
        let now = Instant::now();
        file.accept(Batch::durable(vec![quote(i, 100, 100)]))?;
        latency.push(now.elapsed().as_micros());
    }
    latency.sort_unstable();
    Ok(latency[98])
}

fn bench() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("prices");
    let file = Arc::new(Local.create_file(&path, &options()?)?);
    let baseline = append_timed(&file, 10_000)?;
    for rev in 1..=4 {
        file.accept(Batch::durable(
            (0..32_768).map(|id| quote(id % 4096, 100, rev)).collect(),
        ))?;
    }
    let automatic = CompactionOptions::from_toml("[compaction]\npolicy='automatic'")?;
    let worker = file.schedule(automatic)?.ok_or(Error::Corrupt)?;
    let writer = append_timed(&file, 20_000)?;
    let outcome = match worker.join().map_err(|_| Error::UnknownOutcome)? {
        Ok(report) if report.published => "published",
        Err(Error::Conflict) => "stale",
        _ => return Err(Error::Corrupt),
    };
    let now = Instant::now();
    let report = file.rewrite(&CompactionOptions::default(), false)?;
    let elapsed = now.elapsed().as_micros();
    let guard = file.snapshot()?;
    let rows = file
        .read(&guard, &Query::all(file.schema()))?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(rows.len(), 4296);
    assert_eq!(guard.visible_through(), 204);
    println!(
        "baseline_p99_us={baseline} writer_p99_us={writer} worker={outcome} rewrite_us={elapsed} live_bytes={} output_bytes={} obsolete_bytes={} visible={}",
        report.live_bytes,
        report.output_bytes,
        report.obsolete_bytes,
        rows.len()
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
