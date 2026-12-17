//! Compare a checked aggregate over two versions of the same trades.
mod trades;
use mpblaze_base::{
    Error, Result,
    accelerators::{Column, ColumnarWriter, FileFactory, FileOptions, InsertOptions, Values},
    concurrency::Snapshots,
    engine::{Cell, Guard, Local, Partition, Row, ViewCatalog},
    write::{Batch, Operation, Writer},
};
use std::{fs::File, io::Write, num::NonZeroUsize, path::Path, time::Instant};

const SOURCE: &str = r#"generation = 1

[views.totals]
group_by = ["venue"]
select = ["count(*)", "sum(price_ticks)", "mean(price_ticks)"]

[views.visible]
select = ["count(*)"]
"#;

fn options() -> FileOptions {
    let base = trades::options();
    let mut schema = base.schema;
    for (id, name) in [(3, "venue"), (4, "revision")] {
        let mut f = schema.fields[0].clone();
        f.id = id;
        f.name = name.into();
        schema.fields.push(f);
    }
    schema.revision_field = Some(4);
    FileOptions::mutable(base.table_id, base.partition, schema)
}

fn quote(id: u64, price: i64, revision: u64) -> Row {
    let mut r = trades::trade(id, price);
    r.extend([Cell::U64(7), Cell::U64(revision)]);
    r
}

fn check(
    file: &Partition,
    guard: &Guard<'_>,
    catalog: &ViewCatalog,
    count: u64,
    sum: i128,
    mean: i128,
) -> Result<()> {
    let binding = catalog.bind("totals", file, guard)?;
    let report = binding.aggregate(&[], NonZeroUsize::MIN)?;
    assert_eq!(
        report.rows,
        vec![vec![
            Cell::U64(7),
            Cell::U64(count),
            Cell::I128(sum),
            Cell::I128(mean)
        ]]
    );
    assert_eq!(report.rows, binding.aggregate_reference(&[])?.rows);
    let exact = catalog
        .bind("visible", file, guard)?
        .aggregate(&[], NonZeroUsize::MIN)?;
    assert!(exact.stats.exact_count);
    assert_eq!(exact.rows, vec![vec![Cell::U64(count)]]);
    println!("venue=7 count={count} sum={sum} mean_scale_6={mean} exact_count=true");
    Ok(())
}

fn create(path: &Path, definitions: &Path) -> Result<()> {
    let mut output = File::create_new(definitions)?;
    output.write_all(SOURCE.as_bytes())?;
    output.sync_all()?;
    drop(output);
    let file = Local.create_file(path, &options())?;
    let catalog = ViewCatalog::load(&file, definitions)?;
    file.accept(Batch::durable(vec![
        quote(1, 10, 1),
        quote(2, 12, 1),
        quote(3, 20, 1),
    ]))?;
    let old = file.snapshot()?;
    check(&file, &old, &catalog, 3, 42, 14_000_000)?;
    file.accept(Batch::durable(vec![quote(2, 15, 2)]))?;
    file.mutate(Batch::durable(vec![Operation::Delete {
        key: 3u64.to_le_bytes().to_vec(),
        revision: 2,
        expected: None,
    }]))?;
    check(&file, &file.snapshot()?, &catalog, 2, 25, 12_500_000)?;
    check(&file, &old, &catalog, 3, 42, 14_000_000)?;
    drop(old);
    drop(file);
    let file = Local.open_file(path, &options())?;
    check(&file, &file.snapshot()?, &catalog, 2, 25, 12_500_000)
}

fn bench() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    for n in 0..64 {
        let ids: Vec<_> = (n * 1024..n * 1024 + 1024).collect();
        let prices: Vec<_> = ids
            .iter()
            .map(|id| i64::try_from(id % 200).unwrap_or_default())
            .collect();
        let venues: Vec<_> = ids.iter().map(|id| id % 8).collect();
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
    let snapshot = file.snapshot()?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    let totals = catalog.bind("totals", &file, &snapshot)?;
    let visible = catalog.bind("visible", &file, &snapshot)?;
    for path in ["cold", "warm"] {
        let start = Instant::now();
        let report = visible.aggregate(&[], NonZeroUsize::MIN)?;
        println!(
            "path={path} count_us={} stats={:?}",
            start.elapsed().as_micros(),
            report.stats
        );
        assert!(report.stats.exact_count);
        assert_eq!(report.stats.input_rows, 65_536);
    }
    let start = Instant::now();
    let reference = totals.aggregate_reference(&[])?;
    println!(
        "rows=65536 reference_us={} stats={:?}",
        start.elapsed().as_micros(),
        reference.stats
    );
    assert_eq!(reference.rows.len(), 8);
    for workers in [1, 4] {
        let start = Instant::now();
        let report = totals.aggregate(&[], NonZeroUsize::new(workers).ok_or(Error::Corrupt)?)?;
        println!(
            "path={workers} elapsed_us={} stats={:?}",
            start.elapsed().as_micros(),
            report.stats
        );
        assert_eq!(report.rows, reference.rows);
        assert_eq!(report.stats.workers, workers);
    }
    Ok(())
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
