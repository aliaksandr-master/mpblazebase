use super::super::tests::{fixture, row};
use super::*;
use crate::{schema::Direction, write::Batch};
use std::{io::ErrorKind, num::NonZeroUsize, sync::atomic::Ordering};

fn append(table: &mut ShardedTable, rows: Vec<Row>) -> Result<()> {
    for outcome in table.append(Batch::durable(rows), NonZeroUsize::MAX)? {
        outcome.result?;
    }
    Ok(())
}

#[test]
fn global_pages_match_a_serial_sort_in_both_directions() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    // Known v1 routes for venue 7. The input ordinal breaks ties within each
    // file, even when the same key appears again in a later submission.
    let mut reference = Vec::new();
    for batch in 0..2 {
        let mut rows = Vec::new();
        for (id, ns, shard) in [
            (0, 0, 2),
            (2, 0, 1),
            (3, 0, 0),
            (1, 0, 0),
            (0, -1, 2),
            (1, 42, 0),
            (0, 3, 2),
            (0, 0, 2),
        ] {
            let record = row(id, ns, Some(batch), None);
            reference.push((ns, shard, reference.len(), record.clone()));
            rows.push(record);
        }
        append(&mut table, rows)?;
    }
    for direction in [Direction::Ascending, Direction::Descending] {
        reference.sort_unstable_by(|a, b| {
            match direction {
                Direction::Ascending => a.0.cmp(&b.0),
                Direction::Descending => b.0.cmp(&a.0),
            }
            .then_with(|| (a.1, a.2).cmp(&(b.1, b.2)))
        });
        for workers in [1, 2, 8] {
            let mut query = ShardQuery::new(
                vec![19_700_101, 19_700_103, 19_691_231],
                NonZeroUsize::new(workers).unwrap(),
            );
            query.direction = direction.clone();
            query.equals.push((3, 7));
            for (offset, limit) in [
                (0, None),
                (0, Some(0)),
                (1, Some(2)),
                (4, Some(6)),
                (15, Some(usize::MAX)),
                (usize::MAX, Some(2)),
            ] {
                query.offset = offset;
                query.limit = limit;
                let expected: Vec<_> = reference
                    .iter()
                    .skip(offset)
                    .take(limit.unwrap_or(usize::MAX))
                    .map(|r| r.3.clone())
                    .collect();
                let actual = table.read(&query)?;
                assert_eq!(actual.rows, expected);
                assert_eq!(actual.stats.candidates, 9);
                assert_eq!(actual.stats.opened, 4);
                assert_eq!(actual.stats.scanned, reference.len());
                let prefix = offset.saturating_add(limit.unwrap_or(usize::MAX));
                let retained: usize = [6, 2, 6, 2].map(|n| prefix.min(n)).iter().sum();
                assert_eq!(actual.stats.merge_rows, retained);
            }
        }
    }
    Ok(())
}

#[test]
fn signed_timestamp_extremes_remain_ordered() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    let first = row(0, i64::MIN, None, None);
    let last = row(1, i64::MAX, None, None);
    append(&mut table, vec![last.clone(), first.clone()])?;
    let mut query = ShardQuery::new(vec![22_620_411, 16_770_921], NonZeroUsize::MAX);
    assert_eq!(table.read(&query)?.rows, [first.clone(), last.clone()]);
    query.direction = Direction::Descending;
    assert_eq!(table.read(&query)?.rows, [last, first]);
    Ok(())
}

#[test]
fn empty_missing_and_skewed_routes() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    let mut query = ShardQuery::new(vec![19_700_101], NonZeroUsize::MAX);
    let empty = table.read(&query)?;
    assert_eq!(empty.rows, Vec::<Row>::new());
    assert_eq!(empty.stats.opened, 0);
    let mut rows: Vec<_> = (0..1000).rev().map(|ns| row(0, ns, None, None)).collect();
    rows.push(row(2, 0, None, None));
    append(&mut table, rows)?;
    query.equals.push((1, 0));
    query.limit = Some(2);
    let page = table.read(&query)?;
    assert_eq!(page.rows, [row(0, 0, None, None), row(0, 1, None, None)]);
    assert_eq!(page.stats.scanned, 1001);
    assert_eq!(page.stats.merge_rows, 2);
    query.equals = vec![(3, 0)];
    let empty = table.read(&query)?;
    assert_eq!(empty.rows, Vec::<Row>::new());
    assert_eq!(empty.stats.merge_rows, 0);
    Ok(())
}

#[test]
fn cancellation_during_merge_discards_the_page_and_allows_append() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    let query = ShardQuery::new(vec![19_700_101], NonZeroUsize::MAX);
    let rows = vec![row(0, 1, None, None), row(1, 0, None, None)];
    append(&mut table, rows.clone())?;
    for (count, expected) in [(1, 2), (200, super::super::CHECK_INTERVAL)] {
        if count > 1 {
            append(&mut table, (0..count).flat_map(|_| rows.clone()).collect())?;
        }
        let (mut runs, _) = table.sorted_runs(&query, usize::MAX)?;
        let mut emitted = 0;
        let result = merge(&mut runs, &query, usize::MAX, |_| {
            emitted += 1;
            query.cancelled.store(true, Ordering::Release);
        });
        assert!(matches!(result, Err(Error::Io(e)) if e.kind() == ErrorKind::Interrupted));
        assert_eq!(emitted, expected);
        query.cancelled.store(false, Ordering::Release);
        append(&mut table, rows.clone())?;
    }
    assert_eq!(table.read(&query)?.rows.len(), 406);
    Ok(())
}

#[test]
fn corrupt_selected_file_fails_even_an_empty_page() -> Result<()> {
    let (_dir, mut table) = fixture()?;
    append(
        &mut table,
        vec![row(1, 0, None, None), row(0, 1, None, None)],
    )?;
    let path = table.slots[2].1.settings.root.join("1970/01/01.mpart");
    let mut bytes = std::fs::read(&path)?;
    *bytes.last_mut().unwrap() ^= 1;
    std::fs::write(path, bytes)?;
    let mut query = ShardQuery::new(vec![19_700_101], NonZeroUsize::MAX);
    for limit in [None, Some(0), Some(1)] {
        query.limit = limit;
        assert!(matches!(table.read(&query), Err(Error::Corrupt)));
    }
    query.equals = vec![(1, 1), (3, 7)];
    assert_eq!(table.read(&query)?.rows, [row(1, 0, None, None)]);
    Ok(())
}
