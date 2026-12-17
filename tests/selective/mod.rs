use crate::common::{options, trade};
use mpblaze_base::{
    Error, Key, Result,
    accelerators::{BatchCursor, FileFactory, IndexedReader, MultiGet, ScanHint, Values},
    concurrency::Snapshots,
    engine::{Cell, Local, Partition},
    mutation::Range,
    query::{Order, Query, Reader},
    schema::DataType,
    views::Expr,
    write::{Batch, Writer},
};
use std::fs;

fn key(i: u64) -> Key {
    i.to_le_bytes().to_vec()
}

fn range(a: u64, b: u64) -> Range {
    Range {
        start: key(a),
        end: key(b),
    }
}

fn prices_above(price: i64) -> Expr {
    let ty = |name: &str| DataType {
        name: name.into(),
        parameters: vec![],
    };
    Expr::Call {
        function: "gt".into(),
        data_type: ty("bool"),
        args: vec![
            Expr::Field {
                id: 2,
                data_type: ty("i64"),
            },
            Expr::Literal {
                data_type: ty("i64"),
                value: price.to_le_bytes().to_vec(),
            },
        ],
    }
}

fn example() -> Result<(tempfile::TempDir, Partition)> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    for rows in [
        vec![trade(41, 150), trade(42, 120)],
        vec![trade(43, 110), trade(45, 180), trade(255, 1), trade(256, 2)],
        vec![trade(42, 90)],
    ] {
        file.accept(Batch::durable(rows))?;
    }
    Ok((dir, file))
}

#[test]
fn old_snapshot_versions_and_mixed_per_key_results() -> Result<()> {
    let (_dir, file) = example()?;
    let guard = file.snapshot()?;
    let lookup = |k| file.get(&guard, &key(k));
    assert!(matches!(lookup(42), Err(Error::Conflict)));
    assert!(lookup(44)?.is_none());
    let unique = lookup(45)?.unwrap();
    assert_eq!(unique.row, trade(45, 180));
    assert_eq!(
        (
            unique.version.revision,
            unique.version.commit_seq,
            unique.version.op_index
        ),
        (0, 2, 1)
    );
    file.accept(Batch::durable(vec![trade(45, 19)]))?;
    assert!(file.multi_get(&guard, &[])?.is_empty());
    let mut result = file
        .multi_get(
            &guard,
            &[key(45), key(44), key(45), key(42), vec![0], key(42)],
        )?
        .into_iter();
    for i in 0..6 {
        let slot = result.next().unwrap();
        match i {
            0 | 2 => {
                let found = slot?.unwrap();
                assert_eq!(found.row, unique.row);
                assert_eq!((found.version.commit_seq, found.version.op_index), (2, 1));
            }
            1 => assert!(slot?.is_none()),
            4 => assert!(matches!(slot, Err(Error::ContractMismatch))),
            _ => assert!(matches!(slot, Err(Error::Conflict))),
        }
    }
    assert!(result.next().is_none());
    assert!(matches!(
        file.get(&file.snapshot()?, &key(45)),
        Err(Error::Conflict)
    ));
    let (_other_dir, other) = example()?;
    assert!(matches!(other.indexes(&guard), Err(Error::InvalidSnapshot)));
    assert!(matches!(
        other.multi_get(&guard, &[]),
        Err(Error::InvalidSnapshot)
    ));
    Ok(())
}

#[test]
fn indexed_and_reference_match_across_boundaries_and_limits() -> Result<()> {
    let (_dir, file) = example()?;
    let guard = file.snapshot()?;
    let run = |q: &Query| file.read(&guard, q)?.collect::<Result<Vec<_>>>();
    let mut q = Query::all(file.schema());
    q.projection = vec![2, 1];
    q.range = Some(range(42, 45));
    assert_eq!(
        run(&q)?,
        [120, 90, 110].map(|p| vec![Cell::I64(p), Cell::U64(if p == 110 { 43 } else { 42 })])
    );
    for (lo, hi) in [
        (0, 42),
        (42, 42),
        (42, 45),
        (4, 5),
        (255, 256),
        (256, 257),
        (0, u64::MAX),
    ] {
        for reverse in [true, false] {
            for limit in [None, Some(0), Some(1), Some(3)] {
                q.range = Some(range(lo, hi));
                q.order = if reverse {
                    Order::Descending
                } else {
                    Order::Ascending
                };
                q.limit = limit;
                for with_filter in [true, false] {
                    q.filter = with_filter.then(|| prices_above(100));
                    q.index = Some("pages".into());
                    let indexed = run(&q)?;
                    q.index = Some("full".into());
                    assert_eq!(indexed, run(&q)?);
                }
            }
        }
    }
    q.range = Some(range(256, 255));
    assert!(matches!(run(&q), Err(Error::ContractMismatch)));
    q.range = None;
    q.limit = None;
    q.index = Some("missing".into());
    q.projection = vec![2];
    let cursor = file.cursor(&guard, &q, &[ScanHint::CompressedExecution])?;
    assert_eq!(cursor.diagnostics().len(), 3);
    q.projection = vec![999];
    assert!(matches!(run(&q), Err(Error::ContractMismatch)));
    Ok(())
}

#[test]
fn snapshot_directory_is_scoped_and_only_the_requested_page_is_read_again() -> Result<()> {
    let (dir, file) = example()?;
    let guard = file.snapshot()?;
    let mut q = Query::all(file.schema());
    q.range = Some(range(255, 256));
    q.projection = vec![2];
    let cursor = file.cursor(&guard, &q, &[ScanHint::PageOffsetIndex])?;
    assert_eq!(
        cursor.diagnostics()[0].message,
        "index_build=true candidate_groups=1 pages_read=1 pages_skipped=5 columns_decoded=1"
    );
    let mut directory = file.indexes(&guard)?;
    assert_eq!(directory.scope.table_id, [42; 16]);
    assert_eq!(directory.scope.partition, 7);
    assert_eq!(directory.scope.generation, 3);
    assert_eq!(directory.scope.visible_through, 3);
    assert_eq!(directory.scope.contract_hash, file.schema().contract_hash);
    assert_eq!(directory.scope.schema_hash, file.schema().schema_hash);
    assert!(directory.projections.is_empty());
    assert_eq!(directory.pages.len(), 6);
    let p = &directory.pages[3];
    assert_eq!((p.run, p.field, p.first_row, p.rows.get()), (2, 2, 2, 4));
    let offset = p.block.offset;
    directory.pages[3].block.offset = u64::MAX;
    let mut warm = file.cursor(&guard, &q, &[])?;
    assert!(warm.diagnostics()[0].message.contains("index_build=false"));
    let batch = warm.next_batch()?.unwrap();
    assert_eq!(batch.data.columns[0].field, 2);
    assert!(matches!(batch.data.columns[0].values, Values::I64(&[1])));
    assert!(warm.next_batch()?.is_none());
    // Simulate post-validation media damage, bypassing cooperative locking.
    let path = dir.path().join("day");
    let flip = |offset: u64| -> Result<()> {
        use std::os::unix::fs::FileExt;
        let fd = fs::OpenOptions::new().read(true).write(true).open(&path)?;
        let mut b = [0];
        fd.read_exact_at(&mut b, offset)?;
        fd.write_all_at(&[b[0] ^ 1], offset)?;
        Ok(())
    };
    flip(directory.pages[1].block.offset)?;
    let damaged = file.multi_get(&guard, &[key(41), key(45), key(41)])?;
    assert!(matches!(
        damaged.as_slice(),
        [Err(Error::Corrupt), Ok(Some(_)), Err(Error::Corrupt)]
    ));
    assert!(matches!(file.get(&guard, &key(41)), Err(Error::Corrupt)));
    let mut full = Query::all(file.schema());
    full.index = Some("full".into());
    assert!(matches!(file.read(&guard, &full), Err(Error::Corrupt)));
    assert_eq!(file.read(&guard, &q)?.next().unwrap()?, [Cell::I64(1)]);
    assert!(matches!(
        file.read(&guard, &Query::all(file.schema())),
        Err(Error::Corrupt)
    ));
    flip(offset)?;
    assert!(matches!(file.read(&guard, &q), Err(Error::Corrupt)));
    q.filter = Some(prices_above(0));
    assert!(matches!(file.cursor(&guard, &q, &[]), Err(Error::Corrupt)));
    let fresh = file.snapshot()?;
    assert!(matches!(
        file.multi_get(&fresh, &[key(45)]),
        Err(Error::Corrupt)
    ));
    assert!(matches!(file.get(&fresh, &key(45)), Err(Error::Corrupt)));
    assert!(matches!(file.read(&fresh, &q), Err(Error::Corrupt)));
    assert!(matches!(
        file.indexes(&file.snapshot()?),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn selection_positions_restart_at_batch_boundaries_and_exclude_nulls() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut spec = options();
    spec.schema.fields[1].nullable = true;
    let file = Local.create_file(&dir.path().join("nullable"), &spec)?;
    let rows = (0..1029)
        .map(|id| match id % 4 {
            0 => trade(id, 90),
            2 => vec![Cell::U64(id), Cell::Null],
            _ => trade(id, 120),
        })
        .collect();
    file.accept(Batch::durable(rows))?;
    let guard = file.snapshot()?;
    let mut q = Query::all(file.schema());
    q.projection = vec![1];
    q.filter = Some(prices_above(100));
    let mut cursor = file.cursor(&guard, &q, &[ScanHint::SelectionVector])?;
    let mut selected = Vec::new();
    while let Some(batch) = cursor.next_batch()? {
        let positions = batch.selection.unwrap();
        assert_eq!(&positions[..2], &[1, 3]);
        let Values::U64(ids) = batch.data.columns[0].values else {
            panic!()
        };
        selected.extend(positions.iter().map(|&i| vec![Cell::U64(ids[i as usize])]));
    }
    assert_eq!(selected.len(), 514);
    assert_eq!(
        selected,
        file.read(&guard, &q)?.collect::<Result<Vec<_>>>()?
    );
    q.index = Some("full".into());
    let mut full = file.cursor(&guard, &q, &[ScanHint::PageOffsetIndex])?;
    assert_eq!(full.next_batch()?.unwrap().data.rows, 514);
    Ok(())
}

#[test]
fn composite_identity_order_is_independent_of_sort_and_wire_bytes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut spec = options();
    spec.schema.fields[0].data_type.name = "utf8".into();
    spec.schema.key_fields = vec![1, 2];
    spec.schema.sort_key[0].field = 2;
    let file = Local.create_file(&dir.path().join("mixed"), &spec)?;
    let row = |s: &str, i| vec![Cell::Utf8(s.into()), Cell::I64(i)];
    file.accept(Batch::durable(vec![
        row("z", -1),
        row("aa", 7),
        row("ab", -5),
        row("aa", -3),
    ]))?;
    let guard = file.snapshot()?;
    let mut q = Query::all(file.schema());
    let start = file.encode_key(&row("aa", -3))?;
    let end = file.encode_key(&row("z", 0))?;
    assert_eq!(
        file.multi_get(&guard, std::slice::from_ref(&start))?
            .pop()
            .unwrap()?
            .unwrap()
            .row,
        row("aa", -3)
    );
    q.range = Some(Range { start, end });
    let expected = [row("ab", -5), row("aa", -3), row("z", -1), row("aa", 7)];
    assert_eq!(
        file.read(&guard, &q)?.collect::<Result<Vec<_>>>()?,
        expected
    );
    q.index = Some("full".into());
    assert_eq!(
        file.read(&guard, &q)?.collect::<Result<Vec<_>>>()?,
        expected
    );
    Ok(())
}

#[test]
fn full_scan_hints_preserve_frame_verification() -> Result<()> {
    use std::os::unix::fs::FileExt;
    let (dir, file) = example()?;
    let guard = file.snapshot()?;
    let directory = file.indexes(&guard)?;
    let block = &directory.pages[1].block;
    let offset = block.offset + block.length;
    let all = Query::all(file.schema());
    let hints = [ScanHint::SelectionVector, ScanHint::PageOffsetIndex];
    let cursor = file.cursor(&guard, &all, &hints)?;
    assert_eq!(cursor.diagnostics().len(), 2);
    assert!(
        cursor
            .diagnostics()
            .iter()
            .all(|d| d.message.contains("ignored"))
    );
    let fd = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(dir.path().join("day"))?;
    let mut b = [0];
    fd.read_exact_at(&mut b, offset)?;
    fd.write_all_at(&[b[0] ^ 1], offset)?;
    for hints in [&hints[..0], &hints[..1], &hints[1..], &hints[..]] {
        assert!(matches!(
            file.cursor(&guard, &all, hints),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}
