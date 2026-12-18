use super::*;
use crate::{
    accelerators::{
        BatchCursor, Column, ColumnarWriter, FileFactory, FileOptions, IngestOrder, InsertOptions,
        LayoutHint, RetryPolicy, ScanHint, Values,
    },
    concurrency::Snapshots,
    engine::{
        Local,
        buffered::{QueueOptions, Submission},
        journal,
        tests::trades,
    },
    mutation::Range,
    query::{Order, Query, Reader},
    schema::{DataType, Field},
    views::Expr,
    write::{Batch, Writer},
};
use std::num::NonZeroUsize;

#[path = "index.mutations.tests.rs"]
mod mutations;

fn options() -> FileOptions {
    let mut schema = trades::options().schema;
    schema.fields.push(Field {
        id: 8,
        name: "revision".into(),
        ..schema.fields[0].clone()
    });
    schema.sort_key[0].field = 2;
    schema.revision_field = Some(8);
    FileOptions::versioned([42; 16], 7, schema)
}

fn row(id: u64, price: i64, rev: u64) -> Row {
    vec![Cell::U64(id), Cell::I64(price), Cell::U64(rev)]
}

fn key(id: u64) -> Key {
    id.to_le_bytes().to_vec()
}

fn check_reads(file: &Partition, guard: &Guard<'_>, query: &Query, expected: &[Row]) -> Result<()> {
    for index in [None, Some("full"), Some("pages")] {
        let mut query = query.clone();
        query.index = index.map(str::to_owned);
        assert_eq!(
            file.read(guard, &query)?.collect::<Result<Vec<_>>>()?,
            expected
        );
    }
    Ok(())
}

fn price_over_100() -> Expr {
    let field = trades::options().schema.fields[1].clone();
    Expr::Call {
        function: "gt".into(),
        args: vec![
            Expr::Field {
                id: field.id,
                data_type: field.data_type.clone(),
            },
            Expr::Literal {
                data_type: field.data_type,
                value: 100_i64.to_le_bytes().to_vec(),
            },
        ],
        data_type: DataType {
            name: "bool".into(),
            parameters: vec![],
        },
    }
}

#[test]
fn identity_resolution_precedes_sort_filter_projection_and_limit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    let query = Query::all(file.schema());
    let empty = file.snapshot()?;
    file.accept(Batch::durable(vec![
        row(42, 120, 8),
        row(43, 110, 0),
        row(42, 140, 7),
    ]))?;
    let old = file.snapshot()?;
    file.accept(Batch::durable(vec![
        row(44, 110, 1),
        row(42, 130, 8),
        row(42, 90, 8),
    ]))?;
    let new = file.snapshot()?;
    for guard in [&empty, &new] {
        assert!(matches!(
            file.prepare_ordered(guard),
            Err(Error::Unsupported)
        ));
        assert!(matches!(
            file.stream_batches(guard, &query),
            Err(Error::Unsupported)
        ));
    }
    check_reads(&file, &empty, &query, &[])?;
    check_reads(&file, &old, &query, &[row(43, 110, 0), row(42, 120, 8)])?;
    check_reads(
        &file,
        &new,
        &query,
        &[row(42, 90, 8), row(43, 110, 0), row(44, 110, 1)],
    )?;
    let mut filtered = query.clone();
    filtered.range = Some(Range {
        start: key(42),
        end: key(44),
    });
    filtered.filter = Some(price_over_100());
    filtered.projection = vec![1];
    check_reads(&file, &new, &filtered, &[vec![Cell::U64(43)]])?;
    filtered.limit = Some(1);
    check_reads(&file, &new, &filtered, &[vec![Cell::U64(43)]])?;
    let mut cursor = file.cursor(&new, &filtered, &[ScanHint::SelectionVector])?;
    let batch = cursor.next_batch()?.unwrap();
    assert_eq!(batch.selection, Some(&[1][..]));
    assert!(matches!(
        batch.data.columns[0].values,
        Values::U64(&[42, 43])
    ));
    assert!(cursor.next_batch()?.is_none());
    filtered.range = None;
    filtered.order = Order::Descending;
    check_reads(&file, &new, &filtered, &[vec![Cell::U64(44)]])?;
    Ok(())
}

#[test]
fn tied_and_empty_sort_keys_preserve_physical_winner_order() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut spec = options();
    for name in ["tied", "empty"] {
        let file = Local.create_file(&dir.path().join(name), &spec)?;
        file.accept(Batch::durable(vec![
            row(1, 10, 0),
            row(3, 10, 2),
            row(2, 10, 0),
            row(1, 10, 1),
            row(3, 10, 1),
        ]))?;
        let guard = file.snapshot()?;
        let mut query = Query::all(file.schema());
        let expected = [row(3, 10, 2), row(2, 10, 0), row(1, 10, 1)];
        check_reads(&file, &guard, &query, &expected)?;
        let mut cursor = file.cursor(&guard, &query, &[])?;
        let batch = cursor.next_batch()?.unwrap();
        assert!(matches!(
            batch.data.columns[0].values,
            Values::U64(&[3, 2, 1])
        ));
        assert!(cursor.next_batch()?.is_none());
        query.range = Some(Range {
            start: key(2),
            end: key(4),
        });
        check_reads(&file, &guard, &query, &expected[..2])?;
        query.order = Order::Descending;
        query.limit = Some(1);
        check_reads(&file, &guard, &query, &expected[1..2])?;
        spec.schema.sort_key.clear();
    }
    Ok(())
}

#[test]
fn journal_uses_admission_positions_after_reorder_and_recovery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("queue");
    let spec = options();
    let file = journal::create(&path, &spec)?;
    let submit = |ticket, rows| Submission {
        admitted_at: 0,
        hash: None,
        ticket,
        retry_id: None,
        rows,
    };
    let config = QueueOptions {
        reorder: true,
        ..QueueOptions::default()
    };
    journal::publish(
        &file,
        vec![
            submit(1, vec![row(42, 120, 8), row(43, 110, 1)]),
            submit(2, vec![row(42, 90, 8)]),
        ],
        config,
    )?;
    journal::publish(
        &file,
        vec![submit(3, vec![row(42, 150, 7), row(43, 90, 1)])],
        config,
    )?;
    drop(file);
    let (file, _) = journal::open(&path, &spec)?;
    let guard = file.snapshot()?;
    check_reads(
        &file,
        &guard,
        &Query::all(file.schema()),
        &[row(42, 90, 8), row(43, 90, 1)],
    )?;
    let slots = file.multi_get(&guard, &[key(43), key(42), key(43)])?;
    assert_eq!(slots.len(), 3);
    for (slot, (id, rev, commit, op)) in
        slots
            .into_iter()
            .zip([(43, 1, 2, 1), (42, 8, 1, 2), (43, 1, 2, 1)])
    {
        for found in [slot?.unwrap(), file.get(&guard, &key(id))?.unwrap()] {
            assert_eq!(found.row, row(id, 90, rev));
            let v = found.version;
            assert_eq!((v.revision, v.commit_seq, v.op_index), (rev, commit, op));
        }
    }
    Ok(())
}

#[test]
fn grouped_pages_share_publication_and_operation_numbers() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut spec = options();
    spec.schema.sort_key[0].field = 1;
    spec.schema.fields[2].codecs.push("lz4".into());
    spec.enable_page_codecs()?;
    let file = Local.create_file(&dir.path().join("grouped"), &spec)?;
    let mut input = trades::columns(&[42, 43, 42], &[120, 110, 90]);
    input.columns.push(Column {
        field: 8,
        values: Values::U64(&[u64::MAX, 1, u64::MAX]),
        validity: None,
    });
    file.insert_columns(
        Batch::durable(vec![input]),
        &InsertOptions {
            order: IngestOrder::General,
            reorder: None,
            retry: RetryPolicy::Disabled,
            layout: vec![LayoutHint::AdaptiveGranularity {
                max_rows: NonZeroUsize::MIN,
                target_bytes: NonZeroUsize::MAX,
            }],
        },
    )?;
    file.accept(Batch::durable(vec![row(43, 95, 1)]))?;
    let guard = file.snapshot()?;
    assert_eq!(file.indexes(&guard)?.pages.len(), 12);
    check_reads(
        &file,
        &guard,
        &Query::all(file.schema()),
        &[row(42, 90, u64::MAX), row(43, 95, 1)],
    )?;
    for (id, rev, commit, op) in [(42, u64::MAX, 1, 2), (43, 1, 2, 0)] {
        let v = file.get(&guard, &key(id))?.unwrap().version;
        assert_eq!((v.revision, v.commit_seq, v.op_index), (rev, commit, op));
    }
    Ok(())
}

#[test]
fn an_invalid_revision_cannot_supply_a_winner_or_alternate_order_token() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    file.accept(Batch::durable(vec![row(2, 80, 1), row(2, 90, 2)]))?;
    for bad in [0, 1] {
        let guard = file.snapshot()?;
        let mut catalog = Catalog::build(&file.header, guard.usage, file.frames(&guard)?)?;
        let revision = catalog.revision.ok_or(Error::Corrupt)?;
        catalog.columns[revision][bad] = Cell::Null;
        catalog.by_key = vec![0, 1];
        assert!(matches!(catalog.resolve(), Err(Error::Corrupt)));
        catalog.by_key = vec![bad];
        catalog.by_sort = vec![bad];
        guard
            .cache
            .index
            .set(catalog.into())
            .map_err(|_| Error::Corrupt)?;
        assert!(matches!(file.get(&guard, &key(2)), Err(Error::Corrupt)));
        assert!(matches!(
            file.multi_get(&guard, &[key(2)]),
            Err(Error::Corrupt)
        ));
        let query = Query {
            order: Order::By(file.schema().sort_key.clone()),
            ..Query::all(file.schema())
        };
        assert!(matches!(file.read(&guard, &query), Err(Error::Corrupt)));
    }
    Ok(())
}
