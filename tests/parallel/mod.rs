use crate::{
    common::{options, trade},
    replacement::{expensive, row, spec},
};
use mpblaze_base::{
    Error, Result,
    accelerators::{
        BatchCursor, Capabilities, Capability, FileFactory, IndexedReader, ScanHint, Values,
    },
    compaction::{Control, Policy},
    concurrency::Snapshots,
    engine::{Cell, Guard, Local, Partition, ScanMetrics},
    mutation::Range,
    query::{Order, Query, Reader},
    schema::{DataType, Direction, SortKey},
    views::Expr,
    write::{Batch, Writer},
};
use std::num::NonZeroUsize;

fn parallel(n: usize) -> ScanHint {
    ScanHint::Parallel {
        max_workers: NonZeroUsize::new(n).unwrap(),
    }
}
fn prefetch(n: usize) -> ScanHint {
    ScanHint::Prefetch {
        max_bytes: NonZeroUsize::new(n).unwrap(),
    }
}

fn compare(
    file: &Partition,
    guard: &Guard<'_>,
    q: &Query,
    hints: &[ScanHint],
) -> Result<(ScanMetrics, String)> {
    let mut reference = q.clone();
    reference.index = Some("full".into());
    let expected = file.read(guard, &reference)?.collect::<Result<Vec<_>>>()?;
    let mut cursor = file.cursor(guard, q, hints)?;
    let mut rows = Vec::new();
    while let Some(batch) = cursor.next_batch()? {
        assert!(batch.selection.is_none());
        let Values::U64(ids) = batch.data.columns[0].values else {
            return Err(Error::Corrupt);
        };
        let prices = &batch.data.columns[1];
        let Values::I64(values) = prices.values else {
            return Err(Error::Corrupt);
        };
        for (i, &id) in ids.iter().enumerate() {
            let mut r = trade(id, values[i]);
            if prices
                .validity
                .is_some_and(|mask| mask[i / 8] & (1 << (i % 8)) == 0)
            {
                r[1] = Cell::Null;
            }
            rows.push(r);
        }
    }
    assert!(cursor.next_batch()?.is_none());
    assert_eq!(rows, expected);
    Ok((
        cursor.metrics().unwrap(),
        cursor.diagnostics()[0].message.clone(),
    ))
}

fn venue(literal: u64) -> Expr {
    let ty = |name: &str| DataType {
        name: name.into(),
        parameters: vec![],
    };
    Expr::Call {
        function: "eq".into(),
        data_type: ty("bool"),
        args: vec![
            Expr::Field {
                id: 3,
                data_type: ty("u64"),
            },
            Expr::Literal {
                data_type: ty("u64"),
                value: literal.to_le_bytes().to_vec(),
            },
        ],
    }
}

#[test]
fn dictionary_codes_are_local_to_each_page_and_nulls_never_match() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let mut opts = options();
    let mut field = opts.schema.fields[0].clone();
    field.id = 3;
    field.name = "venue".into();
    field.nullable = true;
    field.codecs = vec!["dictionary".into()];
    opts.schema.fields.push(field);
    opts.schema.fields[1].nullable = true;
    opts.enable_page_codecs()?;
    let file = Local.create_file(&path, &opts)?;
    file.negotiate(&[
        Capability::ParallelScan,
        Capability::CompressedExecution,
        Capability::Prefetch,
    ])?;
    for group in 0..4 {
        let rows = (0..1025)
            .map(|i| {
                let mut r = trade(group * 1025 + i, 105);
                if i % 7 == 0 {
                    r[1] = Cell::Null;
                }
                r.push(if i % 11 == 0 {
                    Cell::Null
                } else {
                    Cell::U64((i + group) % 2)
                });
                r
            })
            .collect();
        file.accept(Batch::durable(rows))?;
    }
    // More than 256 values force a raw page under the same MPD1 contract.
    file.accept(Batch::durable(
        (4100..4500)
            .map(|id| vec![Cell::U64(id), Cell::I64(90), Cell::U64(id)])
            .collect(),
    ))?;
    drop(file);
    let file = Local.open_file(&path, &opts)?;
    let guard = file.snapshot()?;
    let mut q = Query {
        projection: vec![1, 2],
        ..Query::all(file.schema())
    };
    for literal in [0, 1, 7, 4200] {
        q.filter = Some(venue(literal));
        for workers in [1, 4] {
            let (metrics, report) = compare(
                &file,
                &guard,
                &q,
                &[parallel(workers), ScanHint::CompressedExecution],
            )?;
            assert_eq!(metrics.workers, workers);
            assert!(!report.contains("dictionary_groups=0"), "{report}");
            assert!(metrics.peak_prefetch_bytes <= 8 * 1024 * 1024);
        }
        compare(&file, &guard, &q, &[parallel(3)])?;
    }
    q.filter = Some(expensive());
    q.range = Some(Range {
        start: 1u64.to_le_bytes().to_vec(),
        end: 4098u64.to_le_bytes().to_vec(),
    });
    let (_, report) = compare(&file, &guard, &q, &[parallel(2)])?;
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    if std::arch::is_aarch64_feature_detected!("neon") {
        assert!(!report.contains("vector_groups=0"), "{report}");
    }
    assert!(report.contains("workers=2"));
    Ok(())
}

#[test]
fn compare_reverse_and_alternate_order_with_duplicates_and_short_limits() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    for group in 0..8 {
        file.accept(Batch::durable(
            (0..1024)
                .map(|i| trade(group * 512 + i / 2, i64::try_from(i).unwrap()))
                .collect(),
        ))?;
    }
    let guard = file.snapshot()?;
    let mut q = Query::all(file.schema());
    for order in [
        Order::Ascending,
        Order::Descending,
        Order::By(vec![SortKey {
            field: 2,
            direction: Direction::Descending,
        }]),
    ] {
        q.order = order;
        for limit in [None, Some(0), Some(1), Some(1025)] {
            q.limit = limit;
            q.filter = Some(expensive());
            let (metrics, _) = compare(
                &file,
                &guard,
                &q,
                &[parallel(8), prefetch(512 * 1024), ScanHint::TopN],
            )?;
            assert!(metrics.peak_prefetch_bytes <= 512 * 1024);
            assert_eq!(
                metrics.prefetched_bytes,
                metrics.useful_bytes + metrics.wasted_bytes
            );
            if limit == Some(0) {
                assert_eq!(metrics.completed, 0);
            }
            if limit == Some(1) {
                assert!(metrics.cancelled);
            }
        }
    }
    let q = Query::all(file.schema());
    let (metrics, _) = compare(&file, &guard, &q, &[prefetch(1024)])?;
    assert_eq!(metrics.peak_prefetch_bytes, 0);
    let (metrics, _) = compare(&file, &guard, &q, &[prefetch(4 * 1024 * 1024)])?;
    assert!(metrics.useful_bytes > 0);
    assert_eq!(metrics.completed, 8);
    assert!(!metrics.cancelled);
    Ok(())
}

#[test]
fn resolve_overlaps_before_parallel_filtering_and_use_one_global_limit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &spec())?;
    file.accept(Batch::durable((0..5000).map(|i| row(i, 110, 1)).collect()))?;
    let old = file.snapshot()?;
    file.accept(Batch::durable((0..4000).map(|i| row(i, 40, 2)).collect()))?;
    let new = file.snapshot()?;
    let mut q = Query {
        projection: vec![1, 2],
        filter: Some(expensive()),
        limit: Some(7),
        ..Query::all(file.schema())
    };
    for guard in [&new, &old] {
        compare(&file, guard, &q, &[parallel(4)])?;
    }
    assert_eq!(file.read(&new, &q)?.next().unwrap()?, trade(4000, 110));
    q.filter = Some(Expr::Call {
        function: "and".into(),
        data_type: DataType {
            name: "bool".into(),
            parameters: vec![],
        },
        args: vec![expensive(), expensive()],
    });
    let (_, report) = compare(&file, &new, &q, &[parallel(2)])?;
    assert!(!report.contains("scalar_groups=0"));
    Ok(())
}

#[test]
fn cancellation_releases_a_retired_bank_while_the_cursor_is_alive() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut opts = options();
    opts.enable_compaction()?;
    let file = Local.create_file(&dir.path().join("day"), &opts)?;
    for group in 0..7 {
        file.accept(Batch::durable(
            (0..1024).map(|i| trade(group * 1024 + i, 120)).collect(),
        ))?;
    }
    let guard = file.snapshot()?;
    let mut q = Query::all(file.schema());
    let mut cursor = file.cursor(&guard, &q, &[parallel(4), prefetch(2 * 1024 * 1024)])?;
    drop(guard);
    assert!(cursor.next_batch()?.is_some());
    std::thread::sleep(std::time::Duration::from_millis(5));
    let metrics = cursor.metrics().unwrap();
    assert!(metrics.peak_prefetch_bytes > 0 && metrics.peak_prefetch_bytes <= 2 * 1024 * 1024);
    file.compact(7, Policy::Manual)?;
    file.accept(Batch::durable(vec![trade(20_000, 42)]))?;
    assert!(matches!(
        file.compact(7, Policy::Manual),
        Err(Error::Backpressure)
    ));
    cursor.cancel();
    cursor.cancel();
    assert!(cursor.next_batch()?.is_none());
    let metrics = cursor.metrics().unwrap();
    assert!(metrics.cancelled);
    assert_eq!(metrics.prefetched_bytes, metrics.wasted_bytes);
    file.compact(7, Policy::Manual)?;
    q.limit = Some(1);
    compare(&file, &file.snapshot()?, &q, &[parallel(3)])?;
    q.limit = None;
    compare(&file, &file.snapshot()?, &q, &[parallel(3)])?;
    Ok(())
}

#[test]
fn failed_demand_cannot_become_eof_and_ignored_hints_remain_visible() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &options())?;
    for group in 0..2 {
        file.accept(Batch::durable(
            (0..1024).map(|i| trade(group * 1024 + i, 5)).collect(),
        ))?;
    }
    let guard = file.snapshot()?;
    let mut q = Query::all(file.schema());
    q.index = Some("full".into());
    let mut serial = file.cursor(&guard, &q, &[parallel(3)])?;
    assert!(serial.metrics().is_none());
    assert!(serial.diagnostics()[1].message.contains("ignored Parallel"));
    serial.cancel();
    assert!(serial.next_batch()?.is_none());
    q.index = None;
    let end = file.indexes(&guard)?.pages[2].block.offset;
    let mut cursor = file.cursor(&guard, &q, &[parallel(1), prefetch(1)])?;
    assert!(cursor.next_batch()?.is_some());
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(end)?;
    assert!(cursor.next_batch().is_err());
    assert!(cursor.next_batch()?.is_none());
    Ok(())
}

#[test]
fn raw_equality_falls_back_and_reports_unavailable_indexes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    file.accept(Batch::durable(vec![trade(1, 21), trade(2, 22)]))?;
    let guard = file.snapshot()?;
    let mut q = Query::all(file.schema());
    let mut predicate = venue(2);
    if let Expr::Call { args, .. } = &mut predicate
        && let Expr::Field { id, .. } = &mut args[0]
    {
        *id = 1;
    }
    q.filter = Some(predicate);
    q.index = Some("unbuilt".into());
    let (metrics, report) = compare(&file, &guard, &q, &[ScanHint::CompressedExecution])?;
    assert_eq!(metrics.workers, 1);
    assert!(report.contains("scalar_groups=1"), "{report}");
    assert!(report.contains("encoded=false"));
    let plain = file.cursor(
        &guard,
        &Query::all(file.schema()),
        &[parallel(2), ScanHint::CompressedExecution],
    )?;
    assert!(
        plain.diagnostics()[1]
            .message
            .contains("ignored CompressedExecution")
    );
    let cursor = file.cursor(&guard, &q, &[parallel(2)])?;
    assert!(
        cursor
            .diagnostics()
            .iter()
            .any(|d| d.message.contains("ignored index"))
    );
    q.projection = vec![99];
    assert!(file.cursor(&guard, &q, &[parallel(2)]).is_err());
    Ok(())
}

#[test]
fn cap_repeated_page_reads_without_changing_cursor_traits() -> Result<()> {
    fn traits<T: Send + Sync + std::panic::UnwindSafe + std::panic::RefUnwindSafe>() {}
    traits::<mpblaze_base::engine::Cursor<'static>>();
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    file.accept(Batch::durable(
        (0..32_768).map(|id| trade(id, 111)).collect(),
    ))?;
    let guard = file.snapshot()?;
    let mut q = Query::all(file.schema());
    q.order = Order::Descending;
    q.limit = Some(8192);
    compare(&file, &guard, &q, &[parallel(4)])?;
    q.limit = None;
    let mut cursor = file.cursor(&guard, &q, &[parallel(4)])?;
    assert!(cursor.metrics().is_none());
    assert!(
        cursor.diagnostics()[0]
            .message
            .contains("serial=page_reuse")
    );
    let mut expected = (0..32_768).rev();
    while let Some(batch) = cursor.next_batch()? {
        let Values::U64(ids) = batch.data.columns[0].values else {
            return Err(Error::Corrupt);
        };
        for &id in ids {
            assert_eq!(Some(id), expected.next());
        }
    }
    assert_eq!(expected.next(), None);
    Ok(())
}
