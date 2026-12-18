//! Run with `make example-shards ROOT=venues` or `make bench-shards`.
use mpblaze_base::{
    Error, Result,
    concurrency::Snapshots,
    engine::{Cell, Local, Row, ShardLayout, ShardedTable},
    query::{Query, Reader, Table, TableFactory},
    write::Batch,
};
use std::{fs, num::NonZeroUsize, path::Path, time::Instant};

pub mod trades;
const COUNT: u64 = 8192;

fn provision(root: &Path) -> Result<ShardLayout> {
    let mut schema = trades::options().schema;
    schema.fields[0].name = "symbol_id".into();
    let time = &mut schema.fields[1];
    time.name = "event_time".into();
    time.data_type.name = "timestamp".into();
    time.data_type.parameters = vec!["ns".into()];
    let mut exchange = schema.fields[0].clone();
    exchange.id = 3;
    exchange.name = "exchange_id".into();
    schema.fields.push(exchange);
    schema.key_fields = vec![1, 2, 3];
    let paths = [0, 1, 2, 3].map(|i| root.join(i.to_string()));
    let layout = ShardLayout::new(&paths, [42; 16], &schema, 2, &[3, 1])?;
    fs::create_dir(root)?;
    for config in layout.settings() {
        fs::create_dir(&config.root)?;
        Local.create(config)?;
    }
    Ok(layout)
}

fn rows(hot: bool) -> Vec<Row> {
    (0..COUNT)
        .map(|id| {
            vec![
                Cell::U64(if hot { 1 } else { id % 128 }),
                Cell::I64(0),
                Cell::U64(if hot { 7 } else { id / 128 }),
            ]
        })
        .collect()
}

fn write(table: &mut ShardedTable, hot: bool, workers: usize) -> Result<u128> {
    let request = Batch::durable(rows(hot));
    let workers = NonZeroUsize::new(workers).ok_or(Error::InvalidSchema)?;
    let start = Instant::now();
    let outcomes = table.append(request, workers)?;
    let elapsed = start.elapsed().as_micros();
    assert_eq!(outcomes.len(), if hot { 1 } else { 4 });
    for outcome in outcomes {
        outcome.result?;
    }
    Ok(elapsed)
}

fn example(root: &Path) -> Result<()> {
    let layout = provision(root)?;
    write(&mut layout.open()?, false, 4)?;
    let table = layout.open()?;
    let mut count = 0;
    for (shard, config) in layout.settings().iter().enumerate() {
        let partition = Local.open(config)?.open_partition(19_700_101)?;
        let snapshot = partition.snapshot()?;
        let mut size = 0;
        for row in partition.read(&snapshot, &Query::all(partition.schema()))? {
            assert_eq!(table.route(&row?)?.shard, shard);
            size += 1;
        }
        println!("shard={shard} partition=19700101 rows={size}");
        count += size;
    }
    assert_eq!(count, COUNT);
    Ok(())
}

fn measure(hot: bool) -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let roots = ["serial", "parallel"].map(|name| tmp.path().join(name));
    let mut tables = [provision(&roots[0])?.open()?, provision(&roots[1])?.open()?];
    let mut samples = [[0; 11]; 2];
    for round in 0..=11 {
        for mode in [round % 2, 1 - round % 2] {
            let time = write(&mut tables[mode], hot, [1, 4][mode])?;
            if round > 0 {
                samples[mode][round - 1] = time;
            }
        }
    }
    let mut files = 0;
    for slot in 0..4 {
        let path = format!("{slot}/1970/01/01.mpart");
        let a = roots[0].join(&path);
        let b = roots[1].join(&path);
        if a.try_exists()? || b.try_exists()? {
            assert_eq!(blake3::hash(&fs::read(a)?), blake3::hash(&fs::read(b)?));
            files += 1;
        }
    }
    assert_eq!(files, if hot { 1 } else { 4 });
    for sample in &mut samples {
        sample.sort_unstable();
    }
    println!(
        "rows={COUNT} files={files} hot_key={hot} one_us={} four_us={}",
        samples[0][5], samples[1][5]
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
        (Some("bench"), None, None) => {
            measure(false)?;
            measure(true)
        }
        (Some("create"), Some(root), None) => example(Path::new(&root)),
        _ => Err(Error::Unsupported),
    }
}
