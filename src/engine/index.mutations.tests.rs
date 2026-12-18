use super::*;
use crate::engine::delta::{self, Mark};

fn mutable() -> FileOptions {
    FileOptions::mutable([42; 16], 7, options().schema)
}

fn append(file: &Partition, rows: &[Row], marks: &[Mark]) -> Result<()> {
    let payload = delta::encode(file.schema(), rows, marks)?;
    file.publish(rows.len(), payload.len(), || Ok(payload))?;
    Ok(())
}

fn range(end: u64) -> Mark {
    Mark::Range(vec![Cell::U64(end)])
}

#[test]
fn endpoints_include_point_ties_and_reveal_weaker_ranges_in_gaps() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &mutable())?;
    append(
        &file,
        &[
            row(10, 0, 7),
            row(12, 0, 8),
            row(12, 0, 8),
            row(14, 0, 9),
            row(14, 0, 6),
            row(18, 0, 10),
            row(25, 0, 99),
        ],
        &[
            range(20),
            range(14),
            range(14),
            Mark::Delete,
            Mark::Delete,
            range(22),
            range(25),
        ],
    )?;
    let guard = file.snapshot()?;
    let catalog = file.catalog(&guard)?;
    assert_eq!(catalog.by_sort, [] as [usize; 0]);
    let floor = |key| catalog.floor(&[Cell::U64(key)]);
    for (revision, op_index, keys) in [
        (7, 0, &[10, 11, 15, 17][..]),
        (8, 2, &[12, 13]),
        (9, 3, &[14]),
        (10, 5, &[18, 19, 20, 21]),
    ] {
        for &id in keys {
            assert_eq!(
                floor(id),
                Some(Version {
                    revision,
                    commit_seq: 1,
                    op_index
                })
            );
        }
    }
    for id in [0, 9, 22, 23, 25, 30] {
        assert_eq!(floor(id), None);
    }
    let query = Query::all(file.schema());
    check_reads(&file, &guard, &query, &[])?;
    file.accept(Batch::durable(vec![
        row(9, 1, 0),
        row(12, 1, 7),
        row(13, 1, 8),
        row(14, 1, 8),
        row(17, 1, 6),
        row(18, 1, 9),
        row(20, 1, 9),
        row(22, 1, 0),
        row(25, 1, 0),
    ]))?;
    check_reads(
        &file,
        &file.snapshot()?,
        &query,
        &[row(9, 1, 0), row(13, 1, 8), row(22, 1, 0), row(25, 1, 0)],
    )?;
    check_reads(&file, &guard, &query, &[])?;
    Ok(())
}

#[test]
fn delta_offsets_and_visibility_before_predicate_projection_and_limit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &mutable())?;
    file.accept(Batch::durable(vec![
        row(10, 110, 4),
        row(11, 110, 4),
        row(12, 110, 4),
        row(13, 110, 4),
    ]))?;
    let old = file.snapshot()?;
    append(
        &file,
        &[
            row(10, 90, 5),
            row(11, 0, 5),
            row(11, 130, 5),
            row(12, 120, 5),
            row(12, 0, 5),
            row(13, 0, 3),
        ],
        &[
            Mark::Patch(vec![2]),
            Mark::Delete,
            Mark::Put,
            Mark::Put,
            range(14),
            Mark::Delete,
        ],
    )?;
    let new = file.snapshot()?;
    let mut query = Query::all(file.schema());
    check_reads(&file, &new, &query, &[row(10, 90, 5), row(11, 130, 5)])?;
    query.filter = Some(price_over_100());
    query.limit = Some(1);
    query.projection = vec![1];
    check_reads(&file, &new, &query, &[vec![Cell::U64(11)]])?;
    check_reads(&file, &old, &query, &[vec![Cell::U64(10)]])?;
    let mut slots = file
        .multi_get(&new, &[key(10), key(11), key(12), key(13)])?
        .into_iter();
    assert_eq!(slots.next().unwrap()?.unwrap().row, row(10, 90, 5));
    let value = slots.next().unwrap()?.unwrap();
    assert_eq!(value.row, row(11, 130, 5));
    assert_eq!(
        value.version,
        Version {
            revision: 5,
            commit_seq: 2,
            op_index: 2
        }
    );
    assert!(slots.next().unwrap()?.is_none());
    assert!(slots.next().unwrap()?.is_none());
    Ok(())
}

#[test]
fn identity_bounds_use_decoded_order_and_preserve_endpoint_rows() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut spec = mutable();
    spec.schema.sort_key[0].field = 1;
    let file = Local.create_file(&dir.path().join("day"), &spec)?;
    file.accept(Batch::durable(vec![
        row(256, 1, 0),
        row(255, 2, 0),
        row(257, 3, 0),
        row(254, 4, 0),
    ]))?;
    append(&file, &[row(257, 0, 0)], &[Mark::Delete])?;
    let query = Query::all(file.schema());
    check_reads(
        &file,
        &file.snapshot()?,
        &query,
        &[row(254, 4, 0), row(255, 2, 0), row(256, 1, 0)],
    )?;
    append(&file, &[row(255, 0, 0)], &[range(256)])?;
    let guard = file.snapshot()?;
    check_reads(&file, &guard, &query, &[row(254, 4, 0), row(256, 1, 0)])?;
    let floor = |key| Ok::<_, Error>(file.catalog(&guard)?.floor(&[Cell::U64(key)]));
    assert_eq!(floor(255)?.unwrap().commit_seq, 3);
    assert_eq!(floor(256)?, None);
    assert_eq!(floor(257)?.unwrap().commit_seq, 2);
    Ok(())
}

#[test]
fn reversed_interval_is_corrupt_even_without_candidates() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &mutable())?;
    append(&file, &[row(20, 0, 1)], &[range(10)])?;
    let guard = file.snapshot()?;
    for index in ["full", "pages"] {
        let mut query = Query::all(file.schema());
        query.index = Some(index.into());
        query.limit = Some(0);
        assert!(matches!(file.read(&guard, &query), Err(Error::Corrupt)));
    }
    Ok(())
}

#[test]
fn mutable_snapshots_rebuild_after_deletes_and_replacements() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &mutable())?;
    file.accept(Batch::durable(vec![row(10, 110, 1), row(11, 120, 1)]))?;
    let (old, _) = file.indexed_snapshot(8192, None)?;
    assert!(matches!(file.index_hint(&old), Err(Error::Unsupported)));
    append(
        &file,
        &[row(10, 0, 2), row(11, 70, 2)],
        &[Mark::Delete, Mark::Put],
    )?;
    let (new, stats) = file.indexed_snapshot(8192, Some(&mut &b"bad"[..]))?;
    assert_eq!(stats.reused_rows, 0);
    assert!(!stats.hint_used);
    let query = Query {
        filter: Some(price_over_100()),
        ..Query::all(file.schema())
    };
    check_reads(&file, &new, &query, &[])?;
    check_reads(&file, &old, &query, &[row(10, 110, 1), row(11, 120, 1)])?;
    let (again, stats) = file.indexed_snapshot(8192, None)?;
    assert_eq!(stats.reused_rows, 4);
    check_reads(&file, &again, &Query::all(file.schema()), &[row(11, 70, 2)])
}
