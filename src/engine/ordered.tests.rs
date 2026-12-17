use super::super::{
    Local, Partition,
    tests::trades::{columns, options, trade},
};
use crate::{
    Error, Result, Ticket,
    accelerators::{
        Capabilities, Capability, ColumnarBatch, ColumnarWriter, FileFactory, IngestOrder,
        InsertOptions, LayoutHint, Values,
    },
    concurrency::Snapshots,
    query::{Query, Reader},
    schema::{Direction, SortKey},
    write::{Batch, Writer},
};

fn insert(file: &Partition, order: IngestOrder, chunks: Vec<ColumnarBatch<'_>>) -> Result<Ticket> {
    file.insert_columns(
        Batch::durable(chunks),
        &InsertOptions {
            order,
            layout: vec![LayoutHint::PageOffsetIndex],
            ..InsertOptions::default()
        },
    )
}

fn append(file: &Partition, id: u64) -> Result<Ticket> {
    insert(file, IngestOrder::OrderedAppend, vec![columns(&[id], &[1])])
}

#[test]
fn check_adjacent_rows_and_fragment_boundaries_before_publication() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("equal-keys"), &options())?;
    for order in [IngestOrder::Presorted, IngestOrder::OrderedAppend] {
        for invalid in [
            vec![columns(&[1, 3, 2], &[1, 2, 3])],
            vec![columns(&[1, 3], &[1, 2]), columns(&[2, 4], &[3, 4])],
        ] {
            assert!(matches!(
                insert(&file, order, invalid),
                Err(Error::ContractMismatch)
            ));
        }
    }
    assert_eq!(file.last_ingest_order()?, None);
    assert_eq!(append(&file, 1)?, 1);
    assert_eq!(
        insert(
            &file,
            IngestOrder::Presorted,
            vec![columns(&[1], &[2]), columns(&[1, 1], &[3, 4])],
        )?,
        2
    );
    assert_eq!(file.last_ingest_order()?, Some(IngestOrder::Presorted));
    let guard = file.snapshot()?;
    let rows = file
        .read(&guard, &Query::all(file.schema()))?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(rows, [1, 2, 3, 4].map(|price| trade(1, price)));
    Ok(())
}

#[test]
fn maximum_survives_overlap_invalidation_and_reopen() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("overlap");
    let descriptor = options();
    let file = Local.create_file(&path, &descriptor)?;
    assert_eq!(append(&file, 10)?, 1);
    let mut ids = vec![2; 2050];
    ids[1025] = 100;
    insert(&file, IngestOrder::General, vec![columns(&ids, &[0; 2050])])?;
    assert!(matches!(append(&file, 99), Err(Error::ContractMismatch)));
    assert_eq!(file.last_ingest_order()?, Some(IngestOrder::General));
    assert!(matches!(append(&file, 100), Err(Error::ContractMismatch)));
    assert!(matches!(
        insert(
            &file,
            IngestOrder::OrderedAppend,
            vec![columns(&[99, 101], &[0, 0])]
        ),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(append(&file, 101)?, 3);
    assert_eq!(file.last_ingest_order()?, Some(IngestOrder::OrderedAppend));
    file.accept(Batch::durable(vec![trade(110, 0), trade(9, 0)]))?;
    assert_eq!(file.last_ingest_order()?, Some(IngestOrder::General));
    assert!(matches!(append(&file, 102), Err(Error::ContractMismatch)));
    insert(&file, IngestOrder::Presorted, vec![columns(&[9], &[0])])?;
    assert!(matches!(append(&file, 109), Err(Error::ContractMismatch)));
    assert_eq!(append(&file, 111)?, 6);
    file.sync_all()?;
    drop(file);
    let file = Local.open_file(&path, &descriptor)?;
    assert_eq!(file.last_ingest_order()?, None);
    assert!(matches!(append(&file, 111), Err(Error::ContractMismatch)));
    assert_eq!(append(&file, 112)?, 7);
    Ok(())
}

#[test]
fn variable_key_maximum_uses_bytes_and_secondary_field() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mut descriptor = options();
    descriptor.schema.fields[0].data_type.name = "utf8".into();
    descriptor.schema.sort_key.push(SortKey {
        field: 2,
        direction: Direction::Ascending,
    });
    let file = Local.create_file(&temp.path().join("text"), &descriptor)?;
    let insert_pair = |order, data, prices| {
        let mut batch = columns(&[0, 0], prices);
        batch.columns[0].values = Values::Utf8 {
            offsets: &[0, 1, 2],
            data,
        };
        insert(&file, order, vec![batch])
    };
    insert_pair(IngestOrder::OrderedAppend, "ab", &[9, 0])?;
    insert_pair(IngestOrder::Presorted, "ac", &[9, -1])?;
    assert!(matches!(
        insert_pair(IngestOrder::OrderedAppend, "cd", &[-1, 0]),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(insert_pair(IngestOrder::OrderedAppend, "cc", &[0, 0])?, 3);
    assert!(matches!(
        insert_pair(IngestOrder::OrderedAppend, "dc", &[1, 2]),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}

#[test]
fn nullable_sort_order_is_independent_of_identity_and_column_order() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("composite");
    let mut descriptor = options();
    descriptor.schema.fields[1].nullable = true;
    descriptor.schema.sort_key.insert(
        0,
        SortKey {
            field: 2,
            direction: Direction::Ascending,
        },
    );
    let file = Local.create_file(&path, &descriptor)?;
    let mut chunk = columns(&[8, 9, 1], &[99, 42, -7]);
    chunk.columns[1].validity = Some(&[0b100]);
    chunk.columns.reverse();
    insert(&file, IngestOrder::OrderedAppend, vec![chunk])?;
    let mut null = columns(&[10], &[999]);
    null.columns[1].validity = Some(&[0]);
    assert!(matches!(
        insert(&file, IngestOrder::OrderedAppend, vec![null]),
        Err(Error::ContractMismatch)
    ));
    drop(file);
    let file = Local.open_file(&path, &descriptor)?;
    assert!(matches!(
        insert(
            &file,
            IngestOrder::OrderedAppend,
            vec![columns(&[1], &[-7])]
        ),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        insert(
            &file,
            IngestOrder::Presorted,
            vec![columns(&[3], &[0]), columns(&[2], &[0])]
        ),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(
        insert(
            &file,
            IngestOrder::OrderedAppend,
            vec![columns(&[2, 0], &[-7, -6])]
        )?,
        2
    );
    Ok(())
}

#[test]
fn parallel_appends_cannot_both_claim_one_interval() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("race"), &options())?;
    append(&file, 1)?;
    let barrier = std::sync::Barrier::new(2);
    let contender = || {
        barrier.wait();
        append(&file, 2)
    };
    let results = std::thread::scope(|scope| {
        let other = scope.spawn(contender);
        [contender(), other.join().unwrap()]
    });
    assert!(matches!(
        results,
        [Ok(2), Err(Error::ContractMismatch)] | [Err(Error::ContractMismatch), Ok(2)]
    ));
    assert_eq!(file.force_sync()?.durable, 2);
    Ok(())
}

#[test]
fn order_and_lookup_require_respective_keys() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let mut descriptor = options();
    descriptor.schema.key_fields.clear();
    let file = Local.create_file(&temp.path().join("no-identity"), &descriptor)?;
    file.negotiate(&[Capability::Presorted, Capability::OrderedAppend])?;
    for capability in [Capability::PointGet, Capability::MultiGet] {
        assert!(matches!(
            file.negotiate(&[capability]),
            Err(Error::Unsupported)
        ));
    }
    descriptor.schema.sort_key.clear();
    let file = Local.create_file(&temp.path().join("no-order"), &descriptor)?;
    for capability in [Capability::Presorted, Capability::OrderedAppend] {
        assert!(matches!(
            file.negotiate(&[capability]),
            Err(Error::Unsupported)
        ));
    }
    for order in [IngestOrder::Presorted, IngestOrder::OrderedAppend] {
        assert!(matches!(
            insert(&file, order, vec![columns(&[9], &[1])]),
            Err(Error::Unsupported)
        ));
    }
    assert_eq!(
        insert(&file, IngestOrder::General, vec![columns(&[9], &[1])])?,
        1
    );
    Ok(())
}

#[test]
fn corrupt_history_blocks_ordered_admission_without_scanning_on_open() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("bad-page");
    let descriptor = options();
    let file = Local.create_file(&path, &descriptor)?;
    append(&file, 1)?;
    file.state()?.disk.append(b"invalid page", 1)?;
    drop(file);
    let file = Local.open_file(&path, &descriptor)?;
    assert_eq!(file.accept(Batch::durable(vec![trade(2, 0)]))?, 3);
    assert!(matches!(append(&file, 4), Err(Error::Corrupt)));
    assert!(matches!(append(&file, 4), Err(Error::Corrupt)));
    assert_eq!(file.force_sync()?.durable, 3);
    Ok(())
}
