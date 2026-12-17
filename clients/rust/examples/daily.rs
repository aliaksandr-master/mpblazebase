//! Run with `make example-table ROOT=trades` or `make bench-routing`.
use std::{fs, path::Path, time::Instant};

use mpblaze_base::{
    Error, Result,
    accelerators::{ColumnarWriter, FileFactory, FileOptions, InsertOptions},
    concurrency::Snapshots,
    config::Settings,
    engine::{Cell, DailyTable, Local, Row},
    partition::Router,
    query::{Query, Reader, Table, TableFactory},
    write::{Batch, Writer},
};

mod trades;
const DAYS: [u64; 2] = [19_691_231, 19_700_101];

fn options(day: u64) -> FileOptions {
    let mut spec = trades::options();
    spec.partition = day;
    let field = &mut spec.schema.fields[1];
    field.name = "event_time".into();
    field.data_type.name = "timestamp".into();
    field.data_type.parameters = vec!["ns".into()];
    spec.schema.key_fields.push(field.id);
    spec
}

fn create(root: &Path) -> Result<DailyTable> {
    let spec = options(0);
    let config = Settings::daily(root, spec.table_id, spec.schema, 2)?;
    Local.create(&config)
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    match (
        args.next().as_deref().and_then(std::ffi::OsStr::to_str),
        args.next(),
        args.next(),
    ) {
        (Some("smoke"), None, None) => example(&tempfile::tempdir()?.path().join("trades")),
        (Some("bench"), None, None) => measure(),
        (Some("create"), Some(root), None) => example(Path::new(&root)),
        _ => Err(Error::Unsupported),
    }
}

fn example(root: &Path) -> Result<()> {
    fs::create_dir(root)?;
    let table = create(root)?;
    let rows = vec![
        vec![Cell::U64(1), Cell::I64(-1)],
        vec![Cell::U64(2), Cell::I64(0)],
    ];
    let outcomes = table.append(Batch::durable(rows))?;
    for outcome in &outcomes {
        println!("{} {:?}", table.file(outcome.partition)?, outcome.result);
    }
    for outcome in outcomes {
        outcome.result?;
    }
    drop(table);
    let reopened = DailyTable::load(root)?;
    for day in DAYS {
        let partition = reopened.open_partition(day)?;
        let snapshot = partition.snapshot()?;
        let rows = partition
            .read(&snapshot, &Query::all(partition.schema()))?
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(rows.len(), 1);
    }
    Ok(())
}

fn rows(count: u64, ns: i64) -> Vec<Row> {
    (0..count).map(|id| trades::trade(id, ns)).collect()
}

fn measure() -> Result<()> {
    const COUNT: u64 = 4096;
    let tmp = tempfile::tempdir()?;
    let table = create(tmp.path())?;
    let direct = DAYS.map(|day| tmp.path().join(format!("{day}.mpart")));
    for ((day, path), ns) in DAYS.into_iter().zip(&direct).zip([-1_i64, 0]) {
        let direct_file = Local.create_file(path, &options(day))?;
        let routed_file = table.create_partition(&ns.to_le_bytes().to_vec())?;
        for file in [direct_file, routed_file] {
            file.insert_columns(
                Batch::durable(vec![trades::columns(&[0], &[ns])]),
                &InsertOptions::default(),
            )?;
        }
    }
    let mut samples = [[0u128; 11]; 2];
    for round in 0..=11 {
        for mode in [round % 2, 1 - round % 2] {
            let previous = rows(COUNT, -1);
            let current = rows(COUNT, 0);
            let elapsed = if mode == 0 {
                let start = Instant::now();
                for ((day, path), rows) in DAYS.into_iter().zip(&direct).zip([previous, current]) {
                    Local
                        .open_file(path, &options(day))?
                        .accept(Batch::durable(rows))?;
                }
                start.elapsed()
            } else {
                let request = previous.into_iter().chain(current).collect();
                let start = Instant::now();
                for outcome in table.append(Batch::durable(request))? {
                    outcome.result?;
                }
                start.elapsed()
            };
            if round > 0 {
                samples[mode][round - 1] = elapsed.as_micros();
            }
        }
    }
    let mut bytes = 0;
    for (day, path) in DAYS.into_iter().zip(&direct) {
        let expected = fs::read(path)?;
        bytes += expected.len();
        assert_eq!(
            blake3::hash(&expected),
            blake3::hash(&fs::read(tmp.path().join(table.file(day)?))?)
        );
    }
    for sample in &mut samples {
        sample.sort_unstable();
    }
    println!(
        "rows={} partitions=2 direct_us={} routed_us={} bytes_per_pair={bytes}",
        COUNT * 2,
        samples[0][5],
        samples[1][5]
    );
    Ok(())
}
