use crate::{
    common::{options, trade},
    replacement::{expensive, row, spec},
};
use mpblaze_base::{
    Error, Result,
    accelerators::{
        BatchCursor, Capabilities, Capability, FileFactory, FileOptions, IndexedReader, ScanHint,
        Values,
    },
    compaction::{Control, Policy},
    concurrency::Snapshots,
    engine::{Cell, Guard, Local, Partition, Row},
    mutation::Range,
    query::{Order, Query, Reader},
    schema::{Direction, SortKey},
    write::{Batch, Operation, Patch, Writer},
};
use std::num::NonZeroUsize;

fn order() -> Vec<SortKey> {
    vec![
        SortKey {
            field: 2,
            direction: Direction::Descending,
        },
        SortKey {
            field: 1,
            direction: Direction::Ascending,
        },
    ]
}

fn prices(file: &Partition) -> Query {
    Query {
        order: Order::By(order()),
        projection: vec![1],
        limit: Some(2),
        index: Some("price".into()),
        ..Query::all(file.schema())
    }
}

fn run(file: &Partition, guard: &Guard<'_>, q: &Query) -> Result<Vec<Row>> {
    file.read(guard, q)?.collect()
}

fn cursor(
    file: &Partition,
    guard: &Guard<'_>,
    q: &Query,
    hints: &[ScanHint],
) -> Result<(Vec<u64>, String)> {
    let mut cursor = file.cursor(guard, q, hints)?;
    let report = cursor.diagnostics()[0].message.clone();
    let mut ids = Vec::new();
    while let Some(batch) = cursor.next_batch()? {
        let Values::U64(values) = batch.data.columns[0].values else {
            return Err(Error::Corrupt);
        };
        if let Some(selected) = batch.selection {
            ids.extend(selected.iter().map(|&i| values[i as usize]));
        } else {
            ids.extend_from_slice(values);
        }
    }
    Ok((ids, report))
}

fn compare(file: &Partition, guard: &Guard<'_>, q: &Query) -> Result<Vec<u64>> {
    let mut reference = q.clone();
    reference.index = Some("full".into());
    let expected = run(file, guard, &reference)?;
    assert_eq!(run(file, guard, q)?, expected);
    reference.index = Some("pages".into());
    assert_eq!(run(file, guard, &reference)?, expected);
    let hints = [
        ScanHint::TopN,
        ScanHint::SelectionVector,
        ScanHint::PageOffsetIndex,
    ];
    let (ids, _) = cursor(file, guard, q, &hints)?;
    assert_eq!(
        ids.iter()
            .map(|&id| vec![Cell::U64(id)])
            .collect::<Vec<_>>(),
        expected
    );
    assert_eq!(cursor(file, guard, &reference, &hints)?.0, ids);
    if q.filter.is_some() && q.limit != Some(0) {
        let cached = [
            ScanHint::TopN,
            ScanHint::ConditionCache {
                max_bytes: NonZeroUsize::MAX,
            },
        ];
        assert_eq!(cursor(file, guard, q, &cached)?.0, ids);
        let (again, diagnostics) = cursor(file, guard, q, &cached)?;
        assert_eq!(again, ids);
        assert!(
            diagnostics.contains("cache=hit") || diagnostics.contains("cache=negative-hit"),
            "{diagnostics}"
        );
    }
    Ok(ids)
}

#[test]
fn old_references_never_hide_a_patch_late_row_or_delete() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let source = spec();
    let mut opts = FileOptions::mutable(source.table_id, 7, source.schema);
    opts.enable_compaction()?;
    let file = Local.create_file(&path, &opts)?;
    file.negotiate(&[
        Capability::LightweightProjection,
        Capability::ConditionCache,
        Capability::TopN,
    ])?;
    file.accept(Batch::durable(vec![
        row(1, 105, 1),
        row(2, 110, 1),
        row(3, 90, 1),
    ]))?;
    let guard = file.snapshot()?;
    let mut q = prices(&file);
    assert_eq!(compare(&file, &guard, &q)?, [2, 1]);
    file.build_projection(&guard, "price", &order())?;
    drop(file);
    let file = Local.open_file(&path, &opts)?;
    let initial = file.snapshot()?;
    assert_eq!(file.indexes(&initial)?.projections.len(), 1);
    q.filter = Some(expensive());
    assert_eq!(compare(&file, &initial, &q)?, [2, 1]);
    let key = 3u64.to_le_bytes().to_vec();
    let base = file.get(&initial, &key)?.unwrap().version;
    let correction = Patch {
        base,
        field_mask: vec![2],
        value: file.encode_patch(&[2], &[Cell::I64(115)])?,
    };
    file.mutate(Batch::durable(vec![Operation::Patch {
        key: key.clone(),
        revision: 2,
        patch: correction,
    }]))?;
    let updated = file.snapshot()?;
    assert!(file.indexes(&updated)?.projections.is_empty());
    assert_eq!(compare(&file, &updated, &q)?, [3, 2]);
    file.build_projection(&updated, "price", &order())?;
    file.accept(Batch::durable(vec![row(0, 110, 1)]))?;
    assert_eq!(compare(&file, &file.snapshot()?, &q)?, [3, 0]);
    file.mutate(Batch::durable(vec![Operation::Delete {
        key,
        revision: 3,
        expected: None,
    }]))?;
    let before = file.snapshot()?;
    file.build_projection(&before, "price", &order())?;
    assert_eq!(compare(&file, &before, &q)?, [0, 2]);
    file.compact(7, Policy::Manual)?;
    assert_eq!(compare(&file, &before, &q)?, [0, 2]);
    assert_eq!(compare(&file, &initial, &q)?, [2, 1]);
    assert_eq!(compare(&file, &updated, &q)?, [3, 2]);
    let packed = file.snapshot()?;
    assert!(file.indexes(&packed)?.projections.is_empty());
    assert_eq!(compare(&file, &packed, &q)?, [0, 2]);
    Ok(())
}

#[test]
fn exact_bounds_skip_the_remaining_predicate_groups_and_cache_only_complete_results() -> Result<()>
{
    let dir = tempfile::tempdir()?;
    let mut opts = options();
    opts.enable_compaction()?;
    let file = Local.create_file(&dir.path().join("day"), &opts)?;
    for page in 0..5 {
        let n = if page == 4 { 3 } else { 512 };
        file.accept(Batch::durable(
            (0..n)
                .map(|i| trade(512 * page + i, 120 - i64::try_from(page).unwrap()))
                .collect(),
        ))?;
    }
    let guard = file.snapshot()?;
    file.build_projection(&guard, "price", &order())?;
    let mut q = prices(&file);
    q.index = None;
    q.filter = Some(expensive());
    let named = || ScanHint::LightweightProjection {
        name: "price".into(),
    };
    let (ids, report) = cursor(&file, &guard, &q, &[named(), ScanHint::TopN])?;
    assert_eq!(ids, [0, 1]);
    assert!(report.contains("groups_skipped=4"), "{report}");
    assert!(report.contains("bound=complete"), "{report}");
    assert!(report.contains("evaluated=64"), "{report}");
    let hints = [
        named(),
        ScanHint::ConditionCache {
            max_bytes: NonZeroUsize::new(8192).unwrap(),
        },
        ScanHint::SelectionVector,
        ScanHint::TopN,
    ];
    let (ids, report) = cursor(&file, &guard, &q, &hints)?;
    assert_eq!(ids, [0, 1]);
    assert!(report.contains("cache=miss"), "{report}");
    q.limit = None;
    q.projection.push(2);
    let (ids, report) = cursor(&file, &guard, &q, &hints)?;
    assert!(report.contains("cache=hit"), "{report}");
    assert_eq!(ids, (0..2051).collect::<Vec<_>>());
    q.projection.pop();
    q.index = Some("price".into());
    for direction in [Direction::Ascending, Direction::Descending] {
        let mut keys = order();
        keys[0].direction = direction;
        q.order = Order::By(keys);
        for limit in [None, Some(0), Some(1), Some(513), Some(3000)] {
            q.limit = limit;
            q.range = Some(Range {
                start: 511u64.to_le_bytes().to_vec(),
                end: 2051u64.to_le_bytes().to_vec(),
            });
            compare(&file, &guard, &q)?;
        }
    }
    Ok(())
}

#[test]
fn a_negative_selection_is_local_to_the_guard_and_predicate() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    file.accept(Batch::durable(vec![trade(3, 95), trade(4, 98)]))?;
    let guard = file.snapshot()?;
    let mut q = prices(&file);
    q.filter = Some(expensive());
    let hints = [ScanHint::ConditionCache {
        max_bytes: NonZeroUsize::new(1024).unwrap(),
    }];
    assert_eq!(cursor(&file, &guard, &q, &hints)?.0, Vec::<u64>::new());
    assert!(
        cursor(&file, &guard, &q, &hints)?
            .1
            .contains("negative-hit")
    );
    file.accept(Batch::durable(vec![trade(5, 110)]))?;
    assert_eq!(cursor(&file, &file.snapshot()?, &q, &hints)?.0, [5]);
    assert_eq!(cursor(&file, &guard, &q, &hints)?.0, Vec::<u64>::new());
    if let Some(mpblaze_base::views::Expr::Call { args, .. }) = &mut q.filter
        && let mpblaze_base::views::Expr::Literal { value, .. } = &mut args[1]
    {
        *value = 96i64.to_le_bytes().to_vec();
    }
    assert_eq!(cursor(&file, &guard, &q, &hints)?.0, [4]);
    Ok(())
}

#[test]
fn explicit_order_handles_nulls_identity_and_original_positions_after_seal() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let source = spec();
    let mut schema = source.schema;
    schema.revision_field = None;
    schema.fields[1].nullable = true;
    schema.sort_key[0].field = 3;
    let mut opts = FileOptions::append_only(source.table_id, 7, schema);
    opts.enable_sealing()?;
    let file = Local.create_file(&dir.path().join("day"), &opts)?;
    let null = vec![Cell::U64(9), Cell::Null, Cell::U64(5)];
    file.accept(Batch::durable(vec![
        row(7, 50, 4),
        row(5, 50, 2),
        null.clone(),
        row(7, 50, 1),
    ]))?;
    file.accept(Batch::durable(vec![row(7, 50, 3)]))?;
    let mut q = Query::all(file.schema());
    q.order = Order::By(vec![order()[0].clone()]);
    let before = file.snapshot()?;
    file.seal(7)?;
    let expected = [
        row(5, 50, 2),
        row(7, 50, 4),
        row(7, 50, 1),
        row(7, 50, 3),
        null.clone(),
    ];
    for guard in [&before, &file.snapshot()?] {
        for index in ["full", "pages", "missing"] {
            q.index = Some(index.into());
            assert_eq!(run(&file, guard, &q)?, expected);
        }
    }
    q.order = Order::By(vec![SortKey {
        field: 2,
        direction: Direction::Ascending,
    }]);
    assert_eq!(run(&file, &file.snapshot()?, &q)?[0], null);
    Ok(())
}

#[test]
fn sparse_top_n_and_grouped_winners_match_the_full_sort() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = spec();
    opts.schema.fields[1].codecs = vec!["lz4".into()];
    opts.enable_page_codecs()?;
    let file = Local.create_file(&dir.path().join("day"), &opts)?;
    let mut input: Vec<_> = (0..2050).map(|i| row(i, 95, 1)).collect();
    input.extend([row(0, 120, 0), row(2049, 190, 2), row(2048, 180, 3)]);
    file.accept(Batch::durable(input))?;
    let guard = file.snapshot()?;
    let mut q = prices(&file);
    assert_eq!(compare(&file, &guard, &q)?, [2049, 2048]);
    q.filter = Some(expensive());
    q.order = Order::Ascending;
    assert_eq!(compare(&file, &guard, &q)?, [2048, 2049]);
    q.order = Order::Descending;
    assert_eq!(compare(&file, &guard, &q)?, [2049, 2048]);
    q.order = Order::By(order());
    q.limit = Some(0);
    q.filter = None;
    assert_eq!(compare(&file, &guard, &q)?, Vec::<u64>::new());
    Ok(())
}

#[test]
fn a_late_predicate_error_does_not_become_a_cached_miss() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("groups");
    let file = Local.create_file(&path, &options())?;
    file.accept(Batch::durable((0..64).map(|id| trade(id, 90)).collect()))?;
    let end = path.metadata()?.len();
    file.accept(Batch::durable(vec![trade(64, 101)]))?;
    let guard = file.snapshot()?;
    let mut query = prices(&file);
    query.order = Order::Ascending;
    query.limit = Some(1);
    query.filter = Some(expensive());
    assert_eq!(cursor(&file, &guard, &query, &[ScanHint::TopN])?.0, [64]);
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(end)?;
    assert!(file.cursor(&guard, &query, &[ScanHint::TopN]).is_err());
    for _ in 0..2 {
        assert!(
            file.cursor(
                &guard,
                &query,
                &[ScanHint::ConditionCache {
                    max_bytes: NonZeroUsize::MAX
                }]
            )
            .is_err()
        );
    }
    Ok(())
}
