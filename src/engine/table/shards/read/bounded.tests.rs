use super::super::tests::{fixture, row};
use super::*;
use crate::{engine::ShardOhlcv, schema::Direction, write::Batch};
use std::num::NonZeroUsize;

fn seeded() -> Result<(tempfile::TempDir, ShardedTable)> {
    let (dir, mut table) = fixture()?;
    let rows = (0..49)
        .map(|i| {
            row(
                i % 5,
                i64::try_from(i % 3).unwrap() - 1,
                (i % 3 != 0).then_some(i64::try_from(i).unwrap()),
                (i % 4 != 0).then_some(i128::from(i) - 25),
            )
        })
        .collect();
    for outcome in table.append(Batch::durable(rows), NonZeroUsize::MAX)? {
        outcome.result?;
    }
    Ok((dir, table))
}

fn query() -> ShardQuery {
    ShardQuery::new(vec![19_700_101, 19_691_231], NonZeroUsize::MAX)
}

fn values(bar: &ShardOhlcv) -> (u64, u64, [Option<i128>; 5]) {
    (
        bar.rows,
        bar.prices,
        [bar.open, bar.high, bar.low, bar.close, bar.volume],
    )
}

#[test]
fn bounded_pages_and_candles_agree_across_memory_and_disk() -> Result<()> {
    let (_dir, table) = seeded()?;
    let scratch = tempfile::tempdir()?;
    let budget = MemoryBudget::new(1 << 20);
    let mut q = query();
    for sort_bytes in [1024, 1 << 20] {
        let work = ShardWork {
            budget: &budget,
            sort_bytes,
            spill_directory: Some(scratch.path()),
            max_spill_bytes: 1 << 20,
        };
        for direction in [Direction::Ascending, Direction::Descending] {
            q.direction = direction;
            for (offset, limit) in [
                (0, None),
                (6, Some(11)),
                (5, None),
                (0, Some(0)),
                (usize::MAX, None),
            ] {
                q.offset = offset;
                q.limit = limit;
                let selected = table.read_bounded(&q, &work)?;
                assert_eq!(selected.rows, table.read(&q)?.rows);
                assert_eq!(selected.stats.workers, 1);
                let bar = table.ohlcv_bounded(&q, 4, 5, &work)?;
                let reference = table.ohlcv(&q, 4, 5)?;
                assert_eq!(values(&bar), values(&reference));
                assert_eq!(bar.partial_count, reference.partial_count);
                assert_eq!(budget.used(), 0);
                assert_eq!(scratch.path().read_dir()?.count(), 0);
            }
        }
    }
    assert!(budget.peak() > 0);
    Ok(())
}

#[test]
fn shared_reservations_sort_and_disk_limits_fail_closed() -> Result<()> {
    let (_dir, table) = seeded()?;
    let scratch = tempfile::tempdir()?;
    let budget = MemoryBudget::new(1 << 20);
    let mut q = query();
    let mut work = ShardWork {
        budget: &budget,
        sort_bytes: 0,
        spill_directory: None,
        max_spill_bytes: 1 << 20,
    };
    assert!(matches!(
        table.read_bounded(&q, &work),
        Err(Error::Backpressure)
    ));
    let _bar = table.ohlcv_bounded(&q, 4, 5, &work)?;
    work.sort_bytes = 1024;
    q.limit = Some(1);
    assert_eq!(table.read_bounded(&q, &work)?.rows, table.read(&q)?.rows);
    q.limit = None;
    assert!(matches!(
        table.read_bounded(&q, &work),
        Err(Error::Backpressure)
    ));
    work.spill_directory = Some(scratch.path());
    work.max_spill_bytes = 5000;
    assert!(matches!(
        table.read_bounded(&q, &work),
        Err(Error::OutOfSpace)
    ));
    assert_eq!(scratch.path().read_dir()?.count(), 0);
    q.limit = Some(3);
    assert!(matches!(
        table.ohlcv_bounded(&q, 4, 5, &work),
        Err(Error::OutOfSpace)
    ));
    assert_eq!(budget.used(), 0);
    work.max_spill_bytes = 1 << 20;
    let held = budget.reserve(1 << 20)?;
    std::thread::scope(|scope| {
        let result = scope
            .spawn(|| table.read_bounded(&q, &work))
            .join()
            .unwrap();
        assert!(matches!(result, Err(Error::Backpressure)));
    });
    drop(held);
    q.max_work_bytes = 16;
    assert!(matches!(
        table.read_bounded(&q, &work),
        Err(Error::Backpressure)
    ));
    q.max_work_bytes = 1 << 20;
    assert_eq!(table.read_bounded(&q, &work)?.rows.len(), 3);
    assert_eq!(budget.used(), 0);
    Ok(())
}
