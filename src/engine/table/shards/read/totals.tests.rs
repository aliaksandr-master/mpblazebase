use super::super::tests::{fixture, row};
use super::*;
use crate::{engine::Row, schema::Direction, write::Batch};
use std::{io::ErrorKind, num::NonZeroUsize, sync::atomic::Ordering};

const DAY: u64 = 19_700_101;
const PREVIOUS: u64 = 19_691_231;

fn append(table: &mut ShardedTable, rows: Vec<Row>) -> Result<()> {
    for outcome in table.append(Batch::durable(rows), NonZeroUsize::MIN)? {
        outcome.result?;
    }
    Ok(())
}

fn check_bar(
    bar: &ShardOhlcv,
    counts: (u64, u64),
    prices: [Option<i128>; 4],
    volume: Option<i128>,
) {
    assert_eq!((bar.rows, bar.prices), counts);
    assert_eq!([bar.open, bar.high, bar.low, bar.close], prices);
    assert_eq!(bar.volume, volume);
    if bar.ordered_fallback {
        assert_eq!((bar.partial_count, bar.partial_bytes), (0, 0));
    } else {
        assert_eq!(bar.stats.merge_rows, 0);
        assert_eq!(bar.partial_count, bar.stats.opened);
        assert_eq!(
            bar.partial_bytes,
            bar.partial_count
                * (size_of::<Totals<Position>>()
                    + Measure::new(Metric::Sum, 4).unwrap().initial().bytes.len())
        );
    }
}

#[test]
fn extrema_and_ties_match_ordered_reads_across_worker_counts() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    append(
        &mut table,
        vec![
            row(0, -1, Some(9), None),
            row(1, -1, Some(3), Some(10)),
            row(1, -1, Some(4), Some(-2)),
            row(2, 0, Some(7), Some(5)),
            row(1, 0, None, Some(100)),
            row(1, 0, Some(-8), None),
            row(2, 0, Some(2), Some(0)),
        ],
    )?;
    for workers in [1, 2, 4] {
        let mut query = ShardQuery::new(vec![DAY, PREVIOUS], NonZeroUsize::new(workers).unwrap());
        query.equals.push((3, 7));
        for (direction, open, close) in
            [(Direction::Ascending, 3, 2), (Direction::Descending, -8, 9)]
        {
            query.direction = direction;
            for limit in [None, Some(usize::MAX)] {
                query.limit = limit;
                let bar = table.ohlcv(&query, 4, 5)?;
                assert_eq!(bar.ordered_fallback, limit.is_some());
                assert_eq!(bar.stats.opened, 4);
                assert_eq!(bar.stats.scanned, 7);
                assert_eq!(bar.stats.merge_rows, if limit.is_some() { 7 } else { 0 });
                check_bar(&bar, (7, 6), [open, 9, -8, close].map(Some), Some(113));
            }
        }
    }
    Ok(())
}

#[test]
fn complete_hash_filter_and_global_pagination_precede_reduction() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    append(
        &mut table,
        vec![
            row(3, -1, Some(11), Some(100)),
            row(1, -1, Some(1), Some(10)),
            row(2, 0, Some(22), Some(200)),
            row(1, 1, Some(3), Some(30)),
            row(1, 0, Some(2), Some(20)),
        ],
    )?;
    let mut query = ShardQuery::new(vec![DAY, PREVIOUS], NonZeroUsize::MAX);
    query.equals = vec![(1, 1), (3, 7)];
    let bar = table.ohlcv(&query, 5, 1)?;
    assert_eq!((bar.stats.candidates, bar.stats.scanned), (2, 4));
    check_bar(&bar, (3, 3), [10, 30, 10, 30].map(Some), Some(3));
    query.offset = 1;
    let bar = table.ohlcv(&query, 4, 5)?;
    assert!(bar.ordered_fallback);
    check_bar(&bar, (2, 2), [2, 3, 2, 3].map(Some), Some(50));
    query.limit = Some(1);
    check_bar(&table.ohlcv(&query, 4, 5)?, (1, 1), [Some(2); 4], Some(20));
    query.limit = Some(0);
    check_bar(&table.ohlcv(&query, 4, 5)?, (0, 0), [None; 4], None);
    Ok(())
}

#[test]
fn empty_files_nulls_and_independent_measures() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    let mut query = ShardQuery::new(vec![DAY], NonZeroUsize::MIN);
    check_bar(&table.ohlcv(&query, 4, 5)?, (0, 0), [None; 4], None);
    for (price, volume) in [(2, 5), (4, 2)] {
        assert!(matches!(
            table.ohlcv(&query, price, volume),
            Err(Error::Unsupported)
        ));
    }
    assert!(matches!(
        table.ohlcv(&query, 4, 99),
        Err(Error::InvalidSchema)
    ));
    append(&mut table, vec![row(2, 0, None, None)])?;
    check_bar(&table.ohlcv(&query, 4, 5)?, (1, 0), [None; 4], None);
    append(&mut table, vec![row(1, 0, None, Some(0))])?;
    check_bar(&table.ohlcv(&query, 4, 5)?, (2, 0), [None; 4], Some(0));
    query.equals = vec![(3, 8)];
    let bar = table.ohlcv(&query, 4, 5)?;
    assert_eq!(bar.partial_count, 2);
    check_bar(&bar, (0, 0), [None; 4], None);
    Ok(())
}

#[test]
fn finalize_only_after_combining_signed_magnitudes() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    append(
        &mut table,
        vec![row(1, 0, None, Some(i128::MAX)), row(2, 0, None, Some(1))],
    )?;
    for expected in [None, Some(i128::MAX)] {
        if expected.is_some() {
            append(&mut table, vec![row(0, 0, None, Some(-1))])?;
        }
        for workers in [1, 2, 4] {
            let mut query = ShardQuery::new(vec![DAY], NonZeroUsize::new(workers).unwrap());
            for limit in [None, Some(usize::MAX)] {
                query.limit = limit;
                let result = table.ohlcv(&query, 4, 5);
                if expected.is_some() {
                    check_bar(&result?, (3, 0), [None; 4], expected);
                } else {
                    assert!(matches!(result, Err(Error::OutOfSpace)));
                }
            }
        }
    }
    Ok(())
}

#[test]
fn skewed_file_can_exceed_i128_before_merge_but_not_u128() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    let mut rows = vec![row(1, 0, Some(1), Some(0)); 1024];
    rows.extend([
        row(1, 0, Some(2), Some(i128::MAX)),
        row(1, 0, Some(3), Some(1)),
        row(2, 0, Some(4), Some(-1)),
    ]);
    append(&mut table, rows)?;
    let mut query = ShardQuery::new(vec![DAY], NonZeroUsize::MAX);
    for limit in [None, Some(usize::MAX)] {
        query.limit = limit;
        check_bar(
            &table.ohlcv(&query, 4, 5)?,
            (1027, 1027),
            [1, 4, 1, 4].map(Some),
            Some(i128::MAX),
        );
    }
    // The net result still fits, but the positive contributions total 2^128.
    append(
        &mut table,
        vec![
            row(2, 0, None, Some(i128::MAX)),
            row(2, 0, None, Some(i128::MIN)),
            row(2, 0, None, Some(1)),
        ],
    )?;
    for limit in [None, Some(usize::MAX)] {
        query.limit = limit;
        assert!(matches!(table.ohlcv(&query, 4, 5), Err(Error::OutOfSpace)));
    }
    Ok(())
}

#[test]
fn selected_file_errors_and_cancellation_discard_the_result() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    let mut query = ShardQuery::new(vec![DAY], NonZeroUsize::MAX);
    append(
        &mut table,
        vec![row(1, 0, Some(1), Some(1)), row(0, 0, None, None)],
    )?;
    query.cancelled.store(true, Ordering::Release);
    assert!(
        matches!(table.ohlcv(&query, 4, 5), Err(Error::Io(e)) if e.kind() == ErrorKind::Interrupted)
    );
    query.cancelled.store(false, Ordering::Release);
    append(&mut table, vec![row(1, 1, None, None)])?;
    let path = table.slots[2].1.settings.root.join("1970/01/01.mpart");
    std::fs::write(path, b"broken")?;
    for limit in [None, Some(0)] {
        query.limit = limit;
        assert!(table.ohlcv(&query, 4, 5).is_err());
    }
    Ok(())
}

#[test]
fn exact_integer_conversions() -> Result<()> {
    for cell in [
        Cell::I8(7),
        Cell::I16(7),
        Cell::I32(7),
        Cell::I64(7),
        Cell::I128(7),
        Cell::U8(7),
        Cell::U16(7),
        Cell::U32(7),
        Cell::U64(7),
        Cell::U128(7),
    ] {
        assert_eq!(coefficient(&cell)?, Some(7));
    }
    assert!(matches!(
        coefficient(&Cell::U128(u128::MAX)),
        Err(Error::OutOfSpace)
    ));
    assert!(matches!(
        coefficient(&Cell::F32(1.0)),
        Err(Error::Unsupported)
    ));
    Ok(())
}
