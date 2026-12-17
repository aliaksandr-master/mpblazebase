//! Reuse an aggregate only while its snapshot contributions remain valid.
mod trades;
use mpblaze_base::{
    Error, Result,
    accelerators::{Column, ColumnarWriter, FileFactory, FileOptions, InsertOptions, Values},
    concurrency::{Snapshot, Snapshots},
    engine::{Cell, Local, Partition, Row, SavedView, ViewCatalog},
    materialization::{Materializer, Policy},
    write::{Batch, Operation, Writer},
};
use std::{fs::File, io::Write, path::Path, time::Instant};

const SOURCE: &str = r#"generation=1
[views.totals]
select=["sum(price_ticks)","min(price_ticks)","count(*)"]
group_by=["venue"]
"#;

fn options() -> Result<FileOptions> {
    let base = trades::options();
    let mut schema = base.schema;
    for (id, name) in [(3, "venue"), (4, "revision")] {
        let mut field = schema.fields[0].clone();
        field.id = id;
        field.name = name.into();
        schema.fields.push(field);
    }
    schema.revision_field = Some(4);
    let mut opts = FileOptions::mutable(base.table_id, base.partition, schema);
    opts.enable_compaction()?;
    Ok(opts)
}

fn quote(id: u64, venue: u64, price: i64) -> Row {
    let mut row = trades::trade(id, price);
    row.extend([Cell::U64(venue), Cell::U64(1)]);
    row
}

fn delete(file: &Partition, id: u64) -> Result<()> {
    file.mutate(Batch::durable(vec![Operation::Delete {
        key: id.to_le_bytes().to_vec(),
        revision: 2,
        expected: None,
    }]))?;
    Ok(())
}

fn create(path: &Path, definitions: &Path) -> Result<()> {
    let mut out = File::create_new(definitions)?;
    out.write_all(SOURCE.as_bytes())?;
    out.sync_all()?;
    drop(out);
    let file = Local.create_file(path, &options()?)?;
    let catalog = ViewCatalog::load(&file, definitions)?;
    let saved = catalog.materialized("totals", &file, Policy::OnCompaction, &[])?;
    file.accept(Batch::durable(vec![
        quote(1, 1, 7),
        quote(2, 2, 1),
        quote(3, 2, 10),
        quote(4, 3, 11),
    ]))?;
    let report = saved.refresh_report(1)?;
    let old = file.snapshot()?;
    assert_eq!(saved.read(&old)?.source_rows, 0);
    file.accept(Batch::durable(vec![quote(5, 1, 3)]))?;
    delete(&file, 2)?;
    let now = file.snapshot()?;
    let result = saved.read(&now)?;
    assert_eq!(
        result.rows,
        catalog
            .bind("totals", &file, &now)?
            .aggregate_reference(&[])?
            .rows
    );
    assert_eq!(result.rows[0][1], Cell::I128(10));
    assert_eq!(result.rows[1][2], Cell::I128(10));
    assert_eq!(saved.read(&old)?.rows[0][1], Cell::I128(7));
    assert_eq!(saved.progress("totals")?, 1);
    println!(
        "saved={} through={} reused={} invalidated={} decoded={} written={}",
        report.through,
        now.visible_through(),
        result.reused,
        result.invalidated,
        result.source_rows,
        report.written
    );
    Ok(())
}

fn measure(file: &Partition, saved: &SavedView<'_>, dynamic: &SavedView<'_>) -> Result<()> {
    let guard = file.snapshot()?;
    let expected = dynamic.read(&guard)?;
    let start = Instant::now();
    let baseline = dynamic.read(&guard)?;
    let dynamic_us = start.elapsed().as_micros();
    let start = Instant::now();
    let actual = saved.read(&guard)?;
    let saved_us = start.elapsed().as_micros();
    assert_eq!(baseline.rows, expected.rows);
    assert_eq!(actual.rows, expected.rows);
    println!(
        "path={} dynamic_us={dynamic_us} saved_us={saved_us} reused={} invalidated={} decoded={} baseline_rows={}",
        actual.reason, actual.reused, actual.invalidated, actual.source_rows, baseline.source_rows
    );
    Ok(())
}

fn bench() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options()?)?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    let saved = catalog.materialized("totals", &file, Policy::OnCompaction, &[])?;
    let dynamic = catalog.materialized("totals", &file, Policy::Disabled, &[])?;
    for n in 0..64 {
        let ids: Vec<_> = (n * 1024..n * 1024 + 1024).collect();
        let prices: Vec<_> = ids
            .iter()
            .map(|id| i64::try_from(id % 1024).unwrap_or_default())
            .collect();
        let venues: Vec<_> = ids.iter().map(|id| id % 64).collect();
        let mut batch = trades::columns(&ids, &prices);
        batch.columns.extend([
            Column {
                field: 3,
                values: Values::U64(&venues),
                validity: None,
            },
            Column {
                field: 4,
                values: Values::U64(&[1; 1024]),
                validity: None,
            },
        ]);
        file.insert_columns(Batch::durable(vec![batch]), &InsertOptions::default())?;
    }
    let start = Instant::now();
    let report = saved.refresh_report(64)?;
    println!(
        "rows={} refresh_us={} written={}",
        report.source_rows,
        start.elapsed().as_micros(),
        report.written
    );
    measure(&file, &saved, &dynamic)?;
    file.accept(Batch::durable(vec![quote(65_536, 1, 3)]))?;
    delete(&file, 2)?;
    measure(&file, &saved, &dynamic)
}
fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match args.next().as_deref().and_then(std::ffi::OsStr::to_str) {
        Some("create") => create(
            Path::new(&args.next().ok_or(Error::ContractMismatch)?),
            Path::new(&args.next().ok_or(Error::ContractMismatch)?),
        ),
        Some("bench") => bench(),
        _ => Err(Error::Unsupported),
    }
}
