//! Build the same consumer against the published and candidate libraries.
#[path = "../clients/rust/examples/trades.rs"]
pub mod trades;

use mpblaze_base::{
    Error, Result,
    accelerators::{BatchCursor, FileFactory, FileOptions, ScanHint, Values},
    concurrency::Snapshots,
    engine::{Cell, Local, Partition, Row, ScanMetrics, ShardLayout, ShardQuery},
    query::{Order, Query},
    schema::{Direction, SortKey},
    write::{Batch, Writer},
};
use std::{env, fs, num::NonZeroUsize, path::Path, time::Instant};

type Tick = (u64, i64, i64, i64);

fn options() -> FileOptions {
    let mut profile = trades::options();
    let schema = &mut profile.schema;
    let mut time = schema.fields[1].clone();
    time.id = 3;
    time.name = "event_time".into();
    time.data_type.name = "timestamp".into();
    time.data_type.parameters = vec!["ns".into()];
    let mut volume = schema.fields[1].clone();
    volume.id = 4;
    volume.name = "volume".into();
    schema.fields.extend([time, volume]);
    schema.key_fields = vec![1, 3];
    profile
}

fn rows(ticks: &[Tick]) -> Vec<Row> {
    ticks
        .iter()
        .map(|&(id, price, time, volume)| {
            vec![
                Cell::U64(id),
                Cell::I64(price),
                Cell::I64(time),
                Cell::I64(volume),
            ]
        })
        .collect()
}

fn materialize(mut cursor: impl BatchCursor) -> Result<Vec<Tick>> {
    collect(&mut cursor)
}

fn collect(cursor: &mut impl BatchCursor) -> Result<Vec<Tick>> {
    let mut output = Vec::new();
    while let Some(batch) = cursor.next_batch()? {
        let cols = &batch.data.columns;
        let (Values::U64(id), Values::I64(price), Values::I64(time), Values::I64(volume)) = (
            &cols[0].values,
            &cols[1].values,
            &cols[2].values,
            &cols[3].values,
        ) else {
            return Err(Error::Corrupt);
        };
        assert!(batch.selection.is_none());
        for i in 0..batch.data.rows {
            output.push((id[i], price[i], time[i], volume[i]));
        }
    }
    Ok(output)
}

fn time<T>(name: &str, run: impl FnOnce() -> Result<T>) -> Result<T> {
    let start = Instant::now();
    let value = run()?;
    println!("{name} {}", start.elapsed().as_nanos());
    Ok(value)
}

fn queries(file: &Partition) -> (Query, Query) {
    let mut scan = Query::all(file.schema());
    scan.index = Some("pages".into());
    let mut sort = scan.clone();
    sort.order = Order::By(vec![SortKey {
        field: 3,
        direction: Direction::Ascending,
    }]);
    (scan, sort)
}

fn open(path: &Path) -> Result<Partition> {
    let mut profile = options();
    profile.storage.read_only = true;
    Local.open_file(path, &profile)
}

fn verify(path: &Path, ticks: &[Tick]) -> Result<()> {
    let file = open(path)?;
    assert_eq!(
        materialize(file.cursor(&file.snapshot()?, &queries(&file).0, &[])?)?,
        ticks
    );
    Ok(())
}

fn prefetch(file: &Partition, ticks: &[Tick], sorted: &[Tick], count: usize) -> Result<()> {
    let (scan, sort) = queries(file);
    let guard = file.snapshot()?;
    let mut requests = [0; 4];
    let mut reads = [0; 4];
    for round in 0..=count {
        for index in 0..4 {
            let mode = (index + round) % 4;
            let name = ["seq_off", "seq_on", "scatter_off", "scatter_on"][mode];
            let (query, expected) = if mode < 2 {
                (&scan, ticks)
            } else {
                (&sort, sorted)
            };
            let hints = [
                ScanHint::Parallel {
                    max_workers: NonZeroUsize::new(4).ok_or(Error::ContractMismatch)?,
                },
                ScanHint::Prefetch {
                    max_bytes: NonZeroUsize::new(if mode % 2 == 0 { 1 } else { 8 << 20 })
                        .ok_or(Error::ContractMismatch)?,
                },
            ];
            let start = Instant::now();
            let mut cursor = file.cursor(&guard, query, &hints)?;
            let output = collect(&mut cursor)?;
            let elapsed = start.elapsed().as_nanos();
            assert_eq!(output, expected);
            let ScanMetrics {
                prefetch_requests,
                prefetched_bytes,
                ..
            } = cursor.metrics().ok_or(Error::Unsupported)?;
            if round > 0 {
                println!("{name} {elapsed}");
                requests[mode] += prefetch_requests;
                reads[mode] += prefetched_bytes;
            }
        }
    }
    assert_eq!(requests[0], 0);
    assert!(requests[1] > 0);
    assert_eq!(requests[2], 0);
    eprintln!("prefetch seq_off/on scatter_off/on requests={requests:?} page_bytes={reads:?}");
    Ok(())
}

fn benchmark(root: &Path, ticks: &[Tick], count: usize, suite: &str) -> Result<()> {
    let mut sorted = ticks.to_vec();
    sorted.sort_by_key(|row| row.2);
    let profile = options();
    let partition = root.join("ticks.mpart");
    if suite == "prefetch" {
        // Multiple frames exercise independent page work, even beyond eight jobs.
        let writer = Local.create_file(&partition, &profile)?;
        for chunk in ticks.chunks(512) {
            writer.accept(Batch::durable(rows(chunk)))?;
        }
        drop(writer);
        return prefetch(&open(&partition)?, ticks, &sorted, count);
    }
    let shard_root = root.join("shard");
    fs::create_dir(&shard_root)?;
    let layout = ShardLayout::new(&[shard_root], [42; 16], &profile.schema, 3, &[1])?;
    layout.provision()?;
    let mut table = layout.open()?;
    for receipt in table.append(Batch::durable(rows(ticks)), NonZeroUsize::MIN)? {
        receipt.result?;
    }
    let day = ShardQuery::new(vec![19_700_101], NonZeroUsize::MIN);
    let prices = sorted.iter().map(|r| i128::from(r.1));
    let expected = (
        prices.clone().next(),
        prices.clone().max(),
        prices.clone().min(),
        prices.last(),
        Some(ticks.iter().map(|r| i128::from(r.3)).sum::<i128>()),
    );
    #[cfg(candidate)]
    if suite == "managed" {
        let budget = mpblaze_base::engine::MemoryBudget::new(512 << 20);
        let work = mpblaze_base::engine::ShardWork {
            budget: &budget,
            sort_bytes: 256 << 10,
            spill_directory: Some(root),
            max_spill_bytes: 256 << 20,
        };
        let ordered = rows(&sorted);
        Local
            .create_file(&partition, &profile)?
            .accept(Batch::durable(rows(ticks)))?;
        let file = open(&partition)?;
        let (scan, _) = queries(&file);
        let mut resident = 0;
        for _ in 0..count {
            let managed = file.managed_snapshot(&budget, 8 << 20)?;
            assert_eq!(
                time("managed_first", || materialize(managed.cursor(&scan, &[])?))?,
                ticks
            );
            let first = budget.stats();
            assert!(first.cached > 0 && first.used > first.cached);
            resident = resident.max(first.cached);
            assert_eq!(
                time("managed_warm", || materialize(managed.cursor(&scan, &[])?))?,
                ticks
            );
            assert!(budget.stats().hits > first.hits);
            drop(managed);
            assert_eq!(budget.used(), 0);
            let candle = time("bounded_ohlcv", || table.ohlcv_bounded(&day, 2, 4, &work))?;
            assert_eq!(
                (candle.rows, candle.prices),
                (ticks.len() as u64, ticks.len() as u64)
            );
            assert_eq!(
                (
                    candle.open,
                    candle.high,
                    candle.low,
                    candle.close,
                    candle.volume
                ),
                expected
            );
            assert_eq!(
                time("spill_sort", || table.read_bounded(&day, &work))?.rows,
                ordered
            );
            assert_eq!(budget.used(), 0);
        }
        let stats = budget.stats();
        assert!(budget.peak() <= 512 << 20);
        eprintln!(
            "managed_admission_peak_bytes={} cache_resident_bytes={resident} cache_hits={} cache_misses={} end_bytes=0",
            budget.peak(),
            stats.hits,
            stats.misses
        );
        return Ok(());
    }
    assert_eq!(suite, "common");
    for _ in 0..count {
        let writer = Local.create_file(&partition, &profile)?;
        let batch = Batch::durable(rows(ticks));
        time("ack", || writer.accept(batch))?;
        drop(writer);
        {
            let file = time("open", || open(&partition))?;
            let (scan, sort) = queries(&file);
            let (guard, output) = time("first", || {
                let guard = file.snapshot()?;
                let output = materialize(file.cursor(&guard, &scan, &[])?)?;
                Ok((guard, output))
            })?;
            assert_eq!(output, ticks);
            assert_eq!(
                time("warm", || materialize(file.cursor(&guard, &scan, &[])?))?,
                ticks
            );
            assert_eq!(
                time("sort", || materialize(file.cursor(&guard, &sort, &[])?))?,
                sorted
            );
        }
        let candle = time("ohlcv", || table.ohlcv(&day, 2, 4))?;
        assert_eq!(candle.rows, ticks.len() as u64);
        assert_eq!(candle.prices, candle.rows);
        assert_eq!(
            (
                candle.open,
                candle.high,
                candle.low,
                candle.close,
                candle.volume
            ),
            expected
        );
        fs::remove_file(&partition)?;
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args().collect();
    let bytes = fs::read(&args[1])?;
    let (records, tail) = bytes.as_chunks::<32>();
    assert!(tail.is_empty());
    let ticks: Vec<_> = records
        .iter()
        .map(|record| {
            let [id, price, time, volume] = record.as_chunks::<8>().0 else {
                unreachable!()
            };
            (
                u64::from_le_bytes(*id),
                i64::from_le_bytes(*price),
                i64::from_le_bytes(*time),
                i64::from_le_bytes(*volume),
            )
        })
        .collect();
    let path = Path::new(&args[2]);
    match args[3].as_str() {
        "create" => {
            Local
                .create_file(path, &options())?
                .accept(Batch::durable(rows(&ticks[..ticks.len() / 2])))?;
            Ok(())
        }
        "extend" => {
            verify(path, &ticks[..ticks.len() / 2])?;
            Local
                .open_file(path, &options())?
                .accept(Batch::durable(rows(&ticks[ticks.len() / 2..])))?;
            Ok(())
        }
        "verify" => verify(path, &ticks),
        count => benchmark(
            path,
            &ticks,
            count.parse().map_err(|_| Error::ContractMismatch)?,
            &args[4],
        ),
    }
}
