//! Run with `make example-shard-queries` or `make bench-shard-queries`.
use mpblaze_base::{
    Error, Result,
    engine::{Cell, Local, Row, ShardLayout, ShardOhlcv, ShardQuery, ShardedTable},
    query::TableFactory,
    write::Batch,
};
use std::{fs, num::NonZeroUsize, path::Path, time::Instant};

#[path = "shard_queries/scale.rs"]
mod scale;
pub mod trades;

const FOUR: NonZeroUsize = NonZeroUsize::new(4).unwrap();
const PAIRS: usize = 9;

fn schema() -> mpblaze_base::schema::Record {
    let mut schema = trades::options().schema;
    schema.fields[0].name = "symbol_id".into();
    let mut venue = schema.fields[0].clone();
    venue.id = 3;
    venue.name = "venue".into();
    let mut price = schema.fields[1].clone();
    price.id = 4;
    price.nullable = true;
    let mut volume = price.clone();
    volume.id = 5;
    volume.name = "volume".into();
    volume.data_type.name = "decimal".into();
    volume.data_type.parameters = vec!["4".into()];
    let time = &mut schema.fields[1];
    time.name = "event_time".into();
    time.data_type.name = "timestamp".into();
    time.data_type.parameters = vec!["ns".into()];
    schema.fields.extend([venue, price, volume]);
    schema.key_fields = vec![1, 2, 3];
    schema
}

fn provision(root: &Path) -> Result<ShardedTable> {
    let schema = schema();
    let paths = [0, 1, 2].map(|i| root.join(i.to_string()));
    let layout = ShardLayout::new(&paths, [42; 16], &schema, 2, &[3, 1])?;
    for config in layout.settings() {
        fs::create_dir(&config.root)?;
        Local.create(config)?;
    }
    layout.open()
}

fn trade(symbol: u64, ns: i64, venue: u64, price: Cell, volume: Cell) -> Row {
    vec![
        Cell::U64(symbol),
        Cell::I64(ns),
        Cell::U64(venue),
        price,
        volume,
    ]
}

// Pick a venue where symbol 1 trades in slot 2, across the time tie from slot 0.
fn second_venue(table: &ShardedTable) -> Result<u64> {
    for venue in 8..128 {
        if table
            .route(&trade(1, 0, venue, Cell::Null, Cell::Null))?
            .shard
            == 2
        {
            return Ok(venue);
        }
    }
    Err(Error::InvalidSchema)
}

// Already in reference order: timestamp, v1 slot (0, 1, 2), then append order.
fn trades_at(ns: i64, other: u64) -> [Row; 8] {
    let unit = || Cell::I128(10_000);
    [
        trade(1, ns, 7, Cell::I64(100), unit()),
        trade(1, ns, 7, Cell::I64(120), Cell::Null),
        trade(1, ns, 7, Cell::Null, unit()),
        trade(1, ns, 7, Cell::I64(90), unit()),
        trade(1, ns, 7, Cell::I64(98), unit()),
        trade(2, ns, 7, Cell::I64(300), unit()),
        trade(0, ns, 7, Cell::I64(10), unit()),
        trade(1, ns, other, Cell::I64(101), unit()),
    ]
}

fn query(equals: Vec<(u32, u64)>) -> ShardQuery {
    let mut query = ShardQuery::new(vec![19_691_231, 19_700_101], FOUR);
    query.equals = equals;
    query
}

// Warm both paths once. Keep assertions, reporting and result drops outside the clock.
fn compare<T>(
    bench: bool,
    names: [&str; 2],
    run: impl Fn(usize) -> Result<T>,
    check: impl Fn(usize, &T, bool),
) -> Result<()> {
    let mut samples = [[0; PAIRS]; 2];
    let pairs = if bench { PAIRS } else { 0 };
    for round in 0..=pairs {
        for mode in [round % 2, 1 - round % 2] {
            let start = Instant::now();
            let result = run(mode)?;
            let elapsed = start.elapsed().as_micros();
            check(mode, &result, round == 0);
            if round > 0 {
                samples[mode][round - 1] = elapsed;
            }
        }
    }
    if bench {
        for (name, mut times) in names.into_iter().zip(samples) {
            times.sort_unstable();
            println!("{name} pairs={PAIRS} median_us={}", times[PAIRS / 2]);
        }
    }
    Ok(())
}

fn reads(
    table: &ShardedTable,
    bench: bool,
    names: [&str; 2],
    queries: [&ShardQuery; 2],
    expected: &[Row],
    files: [usize; 2],
) -> Result<()> {
    compare(
        bench,
        names,
        |mode| table.read(queries[mode]),
        |mode, result, report| {
            assert_eq!(result.rows, expected);
            assert_eq!(result.stats.candidates, files[mode]);
            assert_eq!(result.stats.opened, files[mode]);
            assert_eq!(result.stats.merge_rows, expected.len());
            if report {
                println!(
                    "{} rows={} {:?}",
                    names[mode],
                    result.rows.len(),
                    result.stats
                );
            }
        },
    )
}

fn check_bar(bar: &ShardOhlcv, ticks: u64, fallback: bool) {
    assert_eq!(bar.rows, ticks * 6);
    assert_eq!(bar.prices, ticks * 5);
    assert_eq!((bar.open, bar.high), (Some(100), Some(120)));
    assert_eq!((bar.low, bar.close), (Some(90), Some(101)));
    assert_eq!(bar.volume, Some(i128::from(ticks) * 50_000));
    assert_eq!(bar.ordered_fallback, fallback);
    assert_eq!(bar.stats.scanned as u64, ticks * 8);
    if fallback {
        assert_eq!(bar.stats.merge_rows as u64, bar.rows);
        assert_eq!((bar.partial_count, bar.partial_bytes), (0, 0));
    } else {
        assert_eq!(bar.stats.merge_rows, 0);
        assert_eq!(bar.partial_count, 6);
        assert!(bar.partial_bytes > 0);
    }
}

fn aggregates(table: &ShardedTable, ticks: u64, bench: bool) -> Result<()> {
    let symbol = query(vec![(1, 1)]);
    let mut serial = symbol.clone();
    serial.workers = NonZeroUsize::MIN;
    let mut ordered = symbol.clone();
    ordered.limit = Some(usize::MAX);
    for (names, queries) in [
        (["ohlcv_one", "ohlcv_four"], [&serial, &symbol]),
        (["partial_ohlcv", "ordered_ohlcv"], [&symbol, &ordered]),
    ] {
        compare(
            bench,
            names,
            |mode| table.ohlcv(queries[mode], 4, 5),
            |mode, bar, report| {
                check_bar(bar, ticks, queries[mode].limit.is_some());
                if report {
                    println!("{} symbol=1 volume_scale=4 {bar:?}", names[mode]);
                }
            },
        )?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let bench = match (
        args.next().as_deref().and_then(std::ffi::OsStr::to_str),
        args.next(),
    ) {
        (Some("bench"), None) => true,
        (Some("scale"), Some(rows)) if args.next().is_none() => {
            return scale::run(rows.to_str().ok_or(Error::Unsupported)?);
        }
        (Some("smoke"), None) => false,
        _ => return Err(Error::Unsupported),
    };
    let dir = tempfile::tempdir()?;
    let mut table = provision(dir.path())?;
    let other = second_venue(&table)?;
    let per_day: i64 = if bench { 2048 } else { 2 };
    let rows: Vec<_> = (-per_day..per_day)
        .flat_map(|ns| trades_at(ns, other))
        .collect();
    for outcome in table.append(Batch::durable(rows.clone()), FOUR)? {
        outcome.result?;
    }
    println!(
        "rows={} days=19691231,19700101 second_venue={other}",
        rows.len()
    );
    let mut serial = query(vec![]);
    serial.workers = NonZeroUsize::MIN;
    reads(
        &table,
        bench,
        ["read_one", "read_four"],
        [&serial, &query(vec![])],
        &rows,
        [6, 6],
    )?;

    // Both predicates return the same trades: only symbol 1 trades at the second venue.
    let partial = query(vec![(3, other)]);
    let complete = query(vec![(3, other), (1, 1)]);
    let matches: Vec<_> = rows
        .iter()
        .filter(|row| row[2] == Cell::U64(other))
        .cloned()
        .collect();
    reads(
        &table,
        bench,
        ["venue", "venue_symbol"],
        [&partial, &complete],
        &matches,
        [6, 2],
    )?;

    let mut page = query(vec![(3, 7)]);
    page.limit = Some(6);
    let limited = table.read(&page)?;
    assert_eq!(limited.rows, rows[..6]);
    println!("venue=7 limit=6 {:?}", limited.stats);

    aggregates(&table, rows.len() as u64 / 8, bench)
}
