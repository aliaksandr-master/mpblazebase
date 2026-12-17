//! Finalize a strict, opt-in file and verify its immutable contents.
mod trades;

use mpblaze_base::{
    Error, Result,
    accelerators::{ColumnarWriter, FileFactory, FileOptions, InsertOptions},
    compaction::Control,
    concurrency::Snapshots,
    engine::{Local, Partition, Row},
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::{os::unix::fs::MetadataExt, path::Path, time::Instant};

fn profile() -> Result<FileOptions> {
    let mut profile = trades::options();
    profile.enable_sealing()?;
    Ok(profile)
}

fn create(path: &Path) -> Result<()> {
    let file = Local.create_file(path, &profile()?)?;
    let first = trades::trade(42, 100);
    let second = trades::trade(42, 105);
    file.accept(Batch::durable(vec![first.clone(), second.clone()]))?;
    file.seal(7)?;
    assert!(matches!(
        file.accept(Batch::durable(vec![trades::trade(3, 30)])),
        Err(Error::Sealed)
    ));
    drop(file);
    let archive = Partition::open_sealed(path, &profile()?)?;
    let guard = archive.snapshot()?;
    let rows = archive
        .read(&guard, &Query::all(archive.schema()))?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(rows, [first, second]);
    let report = archive.report();
    println!(
        "visible_rows={} through={} digest={}",
        report.visible_rows,
        report.through,
        blake3::Hash::from(report.digest)
    );
    Ok(())
}

fn scan<'a, T: Reader<Row = Row>>(
    file: &'a T,
    guard: &'a T::Guard<'a>,
    query: &Query,
) -> Result<(u128, Vec<Row>)> {
    let start = Instant::now();
    let rows = file.read(guard, query)?.collect::<Result<Vec<_>>>()?;
    Ok((start.elapsed().as_micros(), rows))
}

fn bench() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("archive");
    let file = Local.create_file(&path, &profile()?)?;
    let query = Query::all(file.schema());
    let keys: Vec<u64> = (0..4096).rev().collect();
    for price in 0..16 {
        let prices = vec![price; keys.len()];
        file.insert_columns(
            Batch::durable(vec![trades::columns(&keys, &prices)]),
            &InsertOptions::default(),
        )?;
    }
    let before = path.metadata()?.len();
    let input_blocks = path.metadata()?.blocks();
    let (active_us, expected) = scan(&file, &file.snapshot()?, &query)?;
    let start = Instant::now();
    file.seal(7)?;
    let seal_us = start.elapsed().as_micros();
    drop(file);
    let start = Instant::now();
    let archive = Partition::open_sealed(&path, &profile()?)?;
    let verify_us = start.elapsed().as_micros();
    let (sealed_us, actual) = scan(&archive, &archive.snapshot()?, &query)?;
    assert_eq!(actual, expected);
    assert_eq!(actual.len(), 65536);
    let report = archive.report();
    let output_blocks = path.metadata()?.blocks();
    println!(
        "rows={} before_bytes={before} after_bytes={} input_blocks={input_blocks} output_blocks={output_blocks} active_us={active_us} seal_us={seal_us} verify_us={verify_us} sealed_us={sealed_us} digest={}",
        actual.len(),
        path.metadata()?.len(),
        blake3::Hash::from(report.digest)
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
