//! Bound each query to one UTC day and keep the full on-disk fixture until exit.
use super::{Cell, Error, Result, ShardLayout, ShardQuery, ShardedTable, schema, trade};
use mpblaze_base::{
    engine::{ShardPolicy, ShardWriter},
    write::Batch,
};
use std::{fs, num::NonZeroUsize, time::Instant};

const ROWS: u64 = 100_000;
const WORKERS: [usize; 4] = [1, 2, 4, 8];

fn lanes(n: usize) -> [usize; 8] {
    std::array::from_fn(|i| i % n)
}

fn populate(writer: &mut ShardWriter, days: usize) -> Result<Vec<(u64, bool)>> {
    let mut lease = writer.resume_after_recovery(&lanes(1))?;
    let mut partitions = Vec::with_capacity(days);
    let mut times: [[Vec<u128>; 4]; 2] =
        std::array::from_fn(|_| std::array::from_fn(|_| Vec::new()));
    for day in 0..days {
        let start = i64::try_from(day).map_err(|_| Error::Unsupported)? * 86_400_000_000_000;
        let hot = day % 2 == 1;
        let index = (day / 2) % WORKERS.len();
        let rows: Vec<_> = (0..ROWS)
            .map(|i| {
                let time = start + i64::try_from(i / 2).unwrap_or_default();
                let price = if i.is_multiple_of(10) {
                    Cell::Null
                } else {
                    Cell::I64(time)
                };
                let volume = if i.is_multiple_of(4) {
                    Cell::Null
                } else {
                    Cell::I128(10_000)
                };
                trade(if hot { 1 } else { (i / 2) % 128 }, time, 7, price, volume)
            })
            .collect();
        let partition = writer.table().route(&rows[0])?.partition;
        lease = writer.handoff(&lease, &lanes(WORKERS[index]))?;
        let clock = Instant::now();
        let outcomes = writer.append(&lease, Batch::durable(rows))?;
        times[usize::from(hot)][index].push(clock.elapsed().as_micros());
        assert_eq!(outcomes.len(), if hot { 1 } else { 8 });
        for outcome in outcomes {
            assert_eq!(outcome.route.partition, partition);
            assert_eq!(outcome.result?, 1);
        }
        partitions.push((partition, hot));
    }
    for (hot, group) in times.into_iter().enumerate() {
        for (workers, samples) in WORKERS.into_iter().zip(group) {
            report("durable_append", hot, workers, samples);
        }
    }
    Ok(partitions)
}

fn report(kind: &str, hot: usize, workers: usize, mut samples: Vec<u128>) {
    samples.sort_unstable();
    let n = samples.len();
    let pct = |p: usize| samples[(n * p).div_ceil(100) - 1];
    let total: u128 = samples.iter().sum();
    println!(
        "kind={kind} hot={hot} workers={workers} n={n} total_us={total} p50_us={}",
        pct(50)
    );
    if n >= 100 {
        println!(
            "kind={kind} hot={hot} workers={workers} n={n} p95_us={} p99_us={}",
            pct(95),
            pct(99)
        );
    }
}

fn verify(table: &ShardedTable, partitions: &[(u64, bool)]) -> Result<()> {
    for hot in [false, true] {
        let mut times: [Vec<u128>; 5] = std::array::from_fn(|_| Vec::new());
        for (day, &(partition, skew)) in partitions.iter().enumerate() {
            if hot != skew {
                continue;
            }
            let mut query = ShardQuery::new(vec![partition], NonZeroUsize::MIN);
            let start = i128::try_from(day).map_err(|_| Error::Unsupported)? * 86_400_000_000_000;
            let last = start + i128::from(ROWS / 2) - 1;
            // Rotate the reference and the four lane budgets on each new fixture.
            for step in 0..5 {
                let mode = (day / 2 + step) % 5;
                let n = WORKERS.get(mode).copied().unwrap_or(8);
                query.workers = NonZeroUsize::new(n).ok_or(Error::InvalidSchema)?;
                query.limit = (mode == 4).then_some(usize::MAX);
                let clock = Instant::now();
                let bar = table.ohlcv(&query, 4, 5)?;
                times[mode].push(clock.elapsed().as_micros());
                assert_eq!(bar.rows, ROWS);
                assert_eq!(bar.prices, ROWS * 9 / 10);
                assert_eq!((bar.open, bar.low), (Some(start), Some(start)));
                assert_eq!((bar.close, bar.high), (Some(last), Some(last)));
                assert_eq!(bar.volume, Some(i128::from(ROWS) * 7500));
                assert_eq!(bar.stats.opened, if hot { 1 } else { 8 });
                assert_eq!(bar.ordered_fallback, mode == 4);
                assert_eq!(
                    bar.stats.merge_rows,
                    if mode == 4 { bar.stats.scanned } else { 0 }
                );
            }
            query.equals = vec![(1, u64::MAX)];
            let missing = table.read(&query)?;
            assert_eq!(missing.rows.len(), 0);
            assert_eq!(missing.stats.candidates, 1);
        }
        for (mode, samples) in times.into_iter().enumerate() {
            report(
                if mode == 4 { "ordered" } else { "partial" },
                usize::from(hot),
                WORKERS.get(mode).copied().unwrap_or(8),
                samples,
            );
        }
    }
    Ok(())
}

pub(super) fn run(input: &str) -> Result<()> {
    let days = match input {
        "1000000" => 10,
        "10000000" => 100,
        "100000000" => 1000,
        _ => return Err(Error::Unsupported),
    };
    let dir = tempfile::tempdir()?;
    let roots = [0, 1, 2, 3, 4, 5, 6, 7].map(|i| dir.path().join(i.to_string()));
    for slot in &roots {
        fs::create_dir(slot)?;
    }
    let layout = ShardLayout::with_policy(
        &roots,
        [42; 16],
        &schema(),
        2,
        &[1],
        ShardPolicy::Range(vec![16, 32, 48, 64, 80, 96, 112]),
    )?;
    layout.provision()?;
    let partitions = populate(&mut layout.claim()?, days)?;
    let start = Instant::now();
    let table = layout.open()?;
    println!(
        "rows={input} days={days} rows_per_day={ROWS} reopen_roots_us={}",
        start.elapsed().as_micros()
    );
    verify(&table, &partitions)?;
    println!("verified_rows={input} reference=ordered cache=uncontrolled");
    Ok(())
}
