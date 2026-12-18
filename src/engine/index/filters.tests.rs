use super::*;
use crate::{
    accelerators::{BatchCursor, FileFactory, ScanHint},
    engine::{Local, tests::trades},
    query::{Query, Reader},
    schema::DataType,
    views::Expr,
    write::{Batch, Writer},
};
use std::num::NonZeroUsize;

fn term(name: &str, value: i64) -> Expr {
    let ty = |name: &str| DataType {
        name: name.into(),
        parameters: vec![],
    };
    Expr::Call {
        function: name.into(),
        data_type: ty("bool"),
        args: vec![
            Expr::Field {
                id: 2,
                data_type: ty("i64"),
            },
            Expr::Literal {
                value: value.to_le_bytes().to_vec(),
                data_type: ty("i64"),
            },
        ],
    }
}

#[test]
fn bounds_match_full_scans_for_nulls_extremes_and_all_comparisons() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut options = trades::options();
    options.schema.fields[1].nullable = true;
    let file = Local.create_file(&dir.path().join("day"), &options)?;
    for (id, value) in [None, Some(i64::MAX), Some(7), Some(i64::MIN)]
        .into_iter()
        .enumerate()
    {
        file.accept(Batch::durable(vec![vec![
            Cell::U64(id as u64),
            value.map_or(Cell::Null, Cell::I64),
        ]]))?;
    }
    let (guard, stats) = file.indexed_snapshot(8192, None)?;
    assert!(stats.filter_bytes <= 8192);
    assert_eq!(stats.bloom_bytes, 8 * size_of::<Bloom>());
    for op in ["eq", "ne", "ge", "gt", "le", "lt"] {
        for value in [i64::MIN, 6, 7, 8, i64::MAX] {
            let mut query = Query {
                filter: Some(term(op, value)),
                ..Query::all(file.schema())
            };
            let rows = file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?;
            query.index = Some("full".into());
            assert_eq!(
                rows,
                file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?
            );
        }
    }
    Ok(())
}

#[test]
fn collision_counters_use_complete_pages_on_serial_and_parallel_reads() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    let rows = (0_u16..1024)
        .map(|id| trades::trade(u64::from(id), i64::from(id) * 2))
        .collect();
    file.accept(Batch::durable(rows))?;
    file.accept(Batch::durable(vec![trades::trade(1024, 4000)]))?;
    let (guard, _) = file.indexed_snapshot(8192, None)?;
    let summary = &file.catalog(&guard)?.filters.pages[1];
    let absent = (1..2046)
        .step_by(2)
        .find(|&v| summary.possible(Operator::Eq, &Cell::I64(v), &OnceLock::new()))
        .unwrap();
    let query = Query {
        filter: Some(term("eq", absent)),
        ..Query::all(file.schema())
    };
    for hints in [
        vec![],
        vec![ScanHint::Parallel {
            max_workers: NonZeroUsize::MIN,
        }],
    ] {
        let mut cursor = file.cursor(&guard, &query, &hints)?;
        assert!(cursor.next_batch()?.is_none());
        let report = &cursor.diagnostics()[0].message;
        assert!(report.contains("predicate_pages_pruned=1"), "{report}");
        assert!(report.contains("bloom_false_positives=1"), "{report}");
    }
    Ok(())
}

#[test]
fn wide_values_and_incomplete_summaries_do_not_reject_candidates() -> Result<()> {
    for cell in [Cell::Binary(vec![1; 100]), Cell::Utf8("z".repeat(100))] {
        let summary = Summary::new(&[Cell::Null, cell.clone()]);
        let seeds = OnceLock::new();
        assert!(summary.possible(Operator::Ne, &cell, &seeds));
        assert!(seeds.get().is_none());
        assert!(summary.possible(Operator::Eq, &cell, &seeds));
        assert_eq!(seeds.get(), Some(&positions(&cell)));
        assert!(summary.possible(Operator::Eq, &cell, &seeds));
        assert!(matches!(summary.min, Cell::Null));
    }
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    for id in 0..3 {
        file.accept(Batch::durable(vec![
            trades::trade(id, 1),
            trades::trade(id, 5),
        ]))?;
    }
    let (guard, stats) = file.indexed_snapshot(3 * SLOT, None)?;
    assert_eq!(stats.bloom_bytes, 3 * size_of::<Bloom>());
    let predicate = Query {
        filter: Some(term("eq", 3)),
        ..Query::all(file.schema())
    };
    let hints = [ScanHint::ConditionCache {
        max_bytes: NonZeroUsize::MAX,
    }];
    for status in ["cache=miss", "cache=negative-hit"] {
        let mut cursor = file.cursor(&guard, &predicate, &hints)?;
        assert!(cursor.next_batch()?.is_none());
        let report = &cursor.diagnostics()[0].message;
        assert!(report.contains(status), "{report}");
        if status == "cache=miss" {
            assert!(report.contains("predicate_pages_pruned=1"), "{report}");
            assert!(report.contains("pages_read=2"), "{report}");
        } else {
            assert!(report.contains("predicate_pages_pruned=0"), "{report}");
        }
    }
    let query = Query {
        filter: Some(Expr::Call {
            function: "and".into(),
            args: vec![term("ge", 1), term("le", 1)],
            data_type: DataType {
                name: "bool".into(),
                parameters: vec![],
            },
        }),
        ..Query::all(file.schema())
    };
    assert_eq!(
        file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
        (0..3).map(|id| trades::trade(id, 1)).collect::<Vec<_>>()
    );
    Ok(())
}

#[test]
fn grouped_utf8_page_filters_preserve_nulls_and_selection_vectors() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut options = trades::options();
    options.schema.fields[1].nullable = true;
    options.schema.fields[1].data_type.name = "utf8".into();
    options.schema.fields[0].codecs.push("lz4".into());
    options.enable_page_codecs()?;
    let file = Local.create_file(&dir.path().join("day"), &options)?;
    for (id, value) in [
        Cell::Null,
        Cell::Utf8("eth".into()),
        Cell::Utf8("btc".into()),
    ]
    .into_iter()
    .enumerate()
    {
        file.accept(Batch::durable(vec![vec![Cell::U64(id as u64), value]]))?;
    }
    let (guard, stats) = file.indexed_snapshot(usize::MAX, None)?;
    assert!(stats.filter_bytes <= 8 * 1024 * 1024);
    let ty = file.schema().fields[1].data_type.clone();
    let mut query = Query {
        filter: Some(Expr::Call {
            function: "eq".into(),
            data_type: DataType {
                name: "bool".into(),
                parameters: vec![],
            },
            args: vec![
                Expr::Field {
                    id: 2,
                    data_type: ty.clone(),
                },
                Expr::Literal {
                    value: b"btc".to_vec(),
                    data_type: ty,
                },
            ],
        }),
        ..Query::all(file.schema())
    };
    let mut cursor = file.cursor(&guard, &query, &[ScanHint::SelectionVector])?;
    assert_eq!(cursor.next_batch()?.unwrap().selection, Some(&[2][..]));
    assert!(
        cursor.diagnostics()[0]
            .message
            .contains("predicate_pages_pruned=2")
    );
    let rows = file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?;
    query.index = Some("full".into());
    assert_eq!(
        file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
        rows
    );
    Ok(())
}

#[test]
fn damaged_extents_and_checksums_cannot_create_negative_evidence() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(2, 3)]))?;
    let (guard, _) = file.indexed_snapshot(0, None)?;
    let mut frames = file.frames(&guard)?;
    let (offset, payload) = frames.next_payload()?.unwrap();
    let mut page = file.catalog(&guard)?.pages[0].clone();
    page.block.checksum[4] ^= 1;
    let mut filters = Filters::new(2048);
    for start in [offset, u64::MAX] {
        assert!(matches!(
            filters.add_group(
                file.schema(),
                std::slice::from_ref(&page),
                &[vec![]],
                &[0],
                payload,
                start
            ),
            Err(crate::Error::Corrupt)
        ));
        assert!(filters.pages.is_empty());
    }
    Ok(())
}

#[test]
fn changed_file_does_not_prune_an_impossible_but_damaged_page() -> Result<()> {
    use std::{
        fs,
        io::{Seek, SeekFrom, Write},
    };
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(1, 5)]))?;
    let (guard, _) = file.indexed_snapshot(8192, None)?;
    let query = Query {
        filter: Some(term("gt", 100)),
        ..Query::all(file.schema())
    };
    let scan = file.cursor(&guard, &query, &[])?;
    assert!(
        scan.diagnostics()[0]
            .message
            .contains("predicate_pages_pruned=1")
    );
    file.accept(Batch::durable(vec![trades::trade(2, 6)]))?;
    let mut writer = fs::OpenOptions::new().write(true).open(path)?;
    writer.seek(SeekFrom::Start(file.catalog(&guard)?.pages[1].block.offset))?;
    writer.write_all(&[0])?;
    assert!(matches!(
        file.read(&guard, &query),
        Err(crate::Error::Corrupt)
    ));
    assert!(matches!(
        file.indexed_snapshot(8192, None),
        Err(crate::Error::Corrupt)
    ));
    Ok(())
}
