//! Run with `make example-evolution ROOT=fees` or `make bench-evolution`.
use mpblaze_base::{
    Error, Result,
    accelerators::{Column, ColumnarWriter, InsertOptions, Values},
    concurrency::Snapshots,
    config::Settings,
    engine::{Cell, EvolvingDay, Row, ViewCatalog},
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::{fs, path::Path, time::Instant};

mod trades;
const ID: u64 = 19_700_101;
const VIEW: &str = "generation=1\n[views.prices]\nselect=['trade_id','price_ticks']";

fn settings(root: &Path, version: u64, rebuild: bool) -> Result<Settings> {
    let opts = trades::options();
    let mut schema = opts.schema;
    schema.version = version;
    let mut ts = schema.fields[1].clone();
    ts.name = "event_time".into();
    ts.id = 7;
    ts.data_type.name = "timestamp".into();
    ts.data_type.parameters = vec!["ns".into()];
    schema.fields.push(ts);
    schema.key_fields.push(7);
    if version > 1 {
        let mut fee = schema.fields[1].clone();
        fee.id = 8;
        fee.name = "fee_ticks".into();
        fee.nullable = true;
        schema.fields.push(fee);
    }
    if version > 2 && !rebuild {
        let mut tax = schema.fields[3].clone();
        tax.id = 9;
        tax.name = "tax_ticks".into();
        schema.fields.push(tax);
    }
    if rebuild {
        schema.key_fields = vec![7, 1];
    }
    let id = if rebuild { [43; 16] } else { opts.table_id };
    let mut next = Settings::daily(root, id, schema, 7)?;
    next.toml = next
        .toml
        .replacen("generation = 1", &format!("generation = {version}"), 1);
    next.version = version;
    Ok(next)
}

fn row(id: u64) -> Row {
    let mut row = trades::trade(id, 100);
    row.push(Cell::I64(0));
    row
}

fn example(root: &Path) -> Result<()> {
    fs::create_dir(root)?;
    let owner = EvolvingDay::create(settings(root, 1, false)?, ID)?;
    let (_, old) = owner.current()?;
    old.accept(Batch::durable(vec![row(42)]))?;
    let guard = old.snapshot()?;
    let views = ViewCatalog::from_toml(&old, VIEW)?;
    let pinned = views.bind("prices", &old, &guard)?;
    let plan = owner.candidate(&settings(root, 2, false)?.toml, false)?;
    let preview = owner.preview(&plan)?;
    let verified = owner.execute(&plan)?;
    assert_eq!(preview.digest, verified.digest);
    let (active, file) = owner.current()?;
    let mut trade = row(43);
    trade.push(Cell::I64(7));
    file.accept(Batch::durable(vec![trade]))?;
    let current = file.snapshot()?;
    let projected = views.projected(&file)?;
    let prices = projected.bind("prices", &current)?.read(&[])?;
    assert_eq!(pinned.read(&[])?, prices[..1]);
    let rows = file
        .read(&current, &Query::all(file.schema()))?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(rows[0][3], Cell::Null);
    assert_eq!(rows[1][3], Cell::I64(7));
    assert!(matches!(old.flush(), Err(Error::StaleOwner)));
    fs::write(root.join("next.toml"), settings(root, 3, false)?.toml)?;
    fs::write(root.join("rebuild.toml"), settings(root, 3, true)?.toml)?;
    println!(
        "generation={} rows={} old_fee=NULL new_fee=7 transferred_bytes={}",
        active.version,
        rows.len(),
        verified.payload_bytes
    );
    Ok(())
}

fn measure() -> Result<()> {
    let root = tempfile::tempdir()?;
    let owner = EvolvingDay::create(settings(root.path(), 1, false)?, ID)?;
    let (_, old) = owner.current()?;
    let start = Instant::now();
    let prices = vec![100; 1024];
    let times = vec![0; 1024];
    for batch in 0..64 {
        let first = batch * 1024;
        let ids: Vec<_> = (first..first + 1024).collect();
        let mut data = trades::columns(&ids, &prices);
        data.columns.push(Column {
            field: 7,
            values: Values::I64(&times),
            validity: None,
        });
        old.insert_columns(Batch::durable(vec![data]), &InsertOptions::default())?;
    }
    let write = start.elapsed();
    let views = ViewCatalog::from_toml(&old, VIEW)?;
    let guard = old.snapshot()?;
    let before = views.bind("prices", &old, &guard)?;
    let _warm = before.read(&[])?.len();
    let start = Instant::now();
    let expected = before.read(&[])?;
    let read = start.elapsed();
    let plan = owner.candidate(&settings(root.path(), 2, false)?.toml, false)?;
    let start = Instant::now();
    let preview = owner.preview(&plan)?;
    let dry = start.elapsed();
    let start = Instant::now();
    let actual = owner.execute(&plan)?;
    let copy = start.elapsed();
    assert_eq!(preview.digest, actual.digest);
    let (_, file) = owner.current()?;
    let current = file.snapshot()?;
    let start = Instant::now();
    let projected = views.projected(&file)?;
    let binding = projected.bind("prices", &current)?;
    let bind = start.elapsed();
    let _warm = binding.read(&[])?.len();
    let start = Instant::now();
    let rows = binding.read(&[])?;
    let after = start.elapsed();
    assert_eq!(rows, expected);
    println!(
        "rows={} write_us={} before_us={} preview_us={} migrate_us={} bind_ns={} after_us={} payload_bytes={}",
        rows.len(),
        write.as_micros(),
        read.as_micros(),
        dry.as_micros(),
        copy.as_micros(),
        bind.as_nanos(),
        after.as_micros(),
        actual.payload_bytes
    );
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match (
        args.next().as_deref().and_then(std::ffi::OsStr::to_str),
        args.next(),
        args.next(),
    ) {
        (Some("create"), Some(root), None) => example(Path::new(&root)),
        (Some("smoke"), None, None) => example(&tempfile::tempdir()?.path().join("day")),
        (Some("bench"), None, None) => measure(),
        _ => Err(Error::Unsupported),
    }
}
