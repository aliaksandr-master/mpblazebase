use crate::common::{options, trade};
use mpblaze_base::{
    Error, Result,
    accelerators::{
        BatchCursor, Capabilities, Capability, Column, ColumnarBatch, ColumnarWriter, FileFactory,
        FileMode, FileOptions, InsertOptions, MultiGet, ScanHint, Values,
    },
    concurrency::{Snapshot, Snapshots},
    engine::{Buffered, Cell, Inspector, Local, QueueOptions, Row},
    maintenance::{Command, CommandControl, Mode},
    mutation::Range,
    query::{Order, Query, Reader},
    schema::{DataType, Direction, SortKey},
    views::Expr,
    write::{Batch, Writer},
};
use std::{collections::BTreeMap, time::Duration};

pub(super) fn spec() -> FileOptions {
    let descriptor = options();
    let mut schema = descriptor.schema;
    let mut field = schema.fields[0].clone();
    field.id = 3;
    field.name = "revision".into();
    schema.fields.push(field);
    schema.revision_field = Some(3);
    FileOptions::versioned(descriptor.table_id, descriptor.partition, schema)
}

pub(super) fn row(id: u64, price: i64, revision: u64) -> Row {
    let mut row = trade(id, price);
    row.push(Cell::U64(revision));
    row
}

pub(super) fn expensive() -> Expr {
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
                value: 100_i64.to_le_bytes().to_vec(),
            },
        ],
    }
}

#[test]
fn visibility_precedes_mutable_predicates_and_limit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("prices");
    let file = Local.create_file(&path, &spec())?;
    file.negotiate(&[Capability::Versioned, Capability::MultiGet])?;
    assert!(matches!(
        file.negotiate(&[Capability::AppendOnly]),
        Err(Error::Unsupported)
    ));
    let key = 42u64.to_le_bytes().to_vec();
    file.accept(Batch::durable(vec![
        row(42, 120, 8),
        row(42, 150, 7),
        row(43, 110, 3),
    ]))?;
    let old = file.snapshot()?;
    file.accept(Batch::durable(vec![row(42, 170, 8), row(42, 90, 8)]))?;
    let now = file.snapshot()?;
    let before = file.get(&old, &key)?.ok_or(Error::Corrupt)?;
    assert_eq!(before.row, row(42, 120, 8));
    assert_eq!(
        (
            before.version.revision,
            before.version.commit_seq,
            before.version.op_index
        ),
        (8, 1, 0)
    );
    let after = file.get(&now, &key)?.ok_or(Error::Corrupt)?;
    assert_eq!(after.row, row(42, 90, 8));
    assert_eq!(
        (
            after.version.revision,
            after.version.commit_seq,
            after.version.op_index
        ),
        (8, 2, 1)
    );
    let mut query = Query::all(file.schema());
    assert_eq!(
        file.read(&now, &query)?.collect::<Result<Vec<_>>>()?,
        [row(42, 90, 8), row(43, 110, 3)]
    );
    assert!(matches!(
        file.stream_batches(&now, &query),
        Err(Error::Unsupported)
    ));
    query.filter = Some(expensive());
    query.projection = vec![2];
    query.limit = Some(1);
    query.range = Some(Range {
        start: key.clone(),
        end: 44u64.to_le_bytes().to_vec(),
    });
    for plan in [None, Some("full")] {
        query.index = plan.map(str::to_owned);
        assert_eq!(
            file.read(&old, &query)?.collect::<Result<Vec<_>>>()?,
            [vec![Cell::I64(120)]]
        );
        assert_eq!(
            file.read(&now, &query)?.collect::<Result<Vec<_>>>()?,
            [vec![Cell::I64(110)]]
        );
    }
    query.index = None;
    let mut cursor = file.cursor(&now, &query, &[ScanHint::SelectionVector])?;
    let batch = cursor.next_batch()?.ok_or(Error::Corrupt)?;
    assert_eq!(batch.selection, Some([1].as_slice()));
    assert!(matches!(
        batch.data.columns[0].values,
        Values::I64(&[90, 110])
    ));
    assert!(cursor.next_batch()?.is_none());
    drop(cursor);
    drop(file);
    let inspect = Inspector::open(&path)?;
    let brief = inspect.execute(Command::Inspect, Mode::ReadOnly, false)?;
    assert!(brief.iter().any(|d| d.message.contains("mode=versioned")));
    assert!(!brief.iter().any(|d| d.component == "visibility"));
    let checked = inspect.execute(Command::Check, Mode::ReadOnly, false)?;
    assert!(
        checked
            .iter()
            .any(|d| d.message == "physical_rows=5 visible_keys=2")
    );
    drop(inspect);
    let reopened = Local.open_file(&path, &spec())?;
    let last = reopened
        .get(&reopened.snapshot()?, &key)?
        .ok_or(Error::Corrupt)?;
    assert_eq!(
        (
            last.version.revision,
            last.version.commit_seq,
            last.version.op_index
        ),
        (8, 2, 1)
    );
    Ok(())
}

#[test]
fn revision_token_survives_physical_reorder_and_replay() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("journal");
    let mut opts = spec();
    opts.schema.sort_key = vec![SortKey {
        field: 2,
        direction: Direction::Ascending,
    }];
    let config = QueueOptions {
        reorder: true,
        retention: Some(Duration::from_secs(60)),
        ..QueueOptions::default()
    };
    let batch = || Batch {
        retry_id: Some([7; 16]),
        ..Batch::durable(vec![row(2, 300, 9), row(2, 10, 9), row(3, 40, 1)])
    };
    let owner = Buffered::create(&path, &opts, config)?;
    let ticket = owner.accept(batch())?;
    owner.shutdown()?;
    drop(owner);
    let owner = Buffered::open(&path, &opts, config)?;
    owner.negotiate(&[Capability::Versioned, Capability::RetryDeduplication])?;
    assert_eq!(owner.accept(batch())?, ticket);
    let snap = owner.snapshot()?;
    assert_eq!(snap.generation(), 1);
    let found = owner
        .get(&snap, &2u64.to_le_bytes().to_vec())?
        .ok_or(Error::Corrupt)?;
    assert_eq!(found.row, row(2, 10, 9));
    assert_eq!(found.version.op_index, 1);
    for plan in [None, Some("full")] {
        let mut query = Query::all(owner.schema());
        query.index = plan.map(str::to_owned);
        assert_eq!(
            owner.read(&snap, &query)?.collect::<Result<Vec<_>>>()?,
            [row(2, 10, 9), row(3, 40, 1)]
        );
    }
    Ok(())
}

#[test]
fn reference_map_matches_every_prefix_and_grouped_column_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("groups");
    let mut opts = spec();
    opts.schema.fields[2].codecs = vec!["lz4".into()];
    opts.enable_page_codecs()?;
    let file = Local.create_file(&path, &opts)?;
    let mut expected = BTreeMap::new();
    for commit in 1..=4u64 {
        let ids: Vec<_> = (0..2050u64).map(|p| (p * 13 + commit) % 47).collect();
        let prices: Vec<_> = (0..2050i64).map(|p| p - 100).collect();
        let revisions: Vec<_> = (0..2050u64).map(|p| (p + commit * 9) % 11).collect();
        let batch = ColumnarBatch {
            rows: ids.len(),
            columns: vec![
                Column {
                    field: 1,
                    values: Values::U64(&ids),
                    validity: None,
                },
                Column {
                    field: 2,
                    values: Values::I64(&prices),
                    validity: None,
                },
                Column {
                    field: 3,
                    values: Values::U64(&revisions),
                    validity: None,
                },
            ],
        };
        assert_eq!(
            file.insert_columns(Batch::durable(vec![batch]), &InsertOptions::default())?,
            commit
        );
        for (i, &id) in ids.iter().enumerate() {
            let token = (revisions[i], commit, u32::try_from(i).unwrap());
            if expected.get(&id).is_none_or(|&(old, _)| token > old) {
                expected.insert(id, (token, prices[i]));
            }
        }
        let guard = file.snapshot()?;
        let keys: Vec<_> = expected.keys().map(|k| k.to_le_bytes().to_vec()).collect();
        let actual = file.multi_get(&guard, &keys)?;
        assert_eq!(actual.len(), keys.len());
        let mut reference = Vec::new();
        for ((&id, &(token, price)), entry) in expected.iter().zip(actual) {
            let versioned = entry?.ok_or(Error::Corrupt)?;
            let version = versioned.version;
            assert_eq!(
                token,
                (version.revision, version.commit_seq, version.op_index)
            );
            assert_eq!(versioned.row, row(id, price, token.0));
            reference.push(versioned.row);
        }
        reference.reverse();
        for plan in [None, Some("full")] {
            let mut query = Query::all(file.schema());
            query.index = plan.map(str::to_owned);
            query.order = Order::Descending;
            assert_eq!(
                file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
                reference
            );
        }
    }
    Ok(())
}

#[test]
fn replacement_is_never_an_implicit_upgrade() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("ledger");
    let mut append = spec();
    append.mode = FileMode::AppendOnly;
    append.schema.revision_field = None;
    append.profile = options().profile;
    let strict = Local.create_file(&path, &append)?;
    let both = vec![row(1, 2, u64::MAX), row(1, 3, 0)];
    strict.accept(Batch::durable(both.clone()))?;
    drop(strict);
    let bytes = std::fs::read(&path)?;
    assert!(matches!(
        Local.open_file(&path, &spec()),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(bytes, std::fs::read(&path)?);
    let old = Local.open_file(&path, &append)?;
    assert_eq!(
        old.read(&old.snapshot()?, &Query::all(old.schema()))?
            .collect::<Result<Vec<_>>>()?,
        both
    );
    let path = dir.path().join("versions");
    let file = Local.create_file(&path, &spec())?;
    file.accept(Batch::durable(both))?;
    drop(file);
    assert!(matches!(
        Local.open_file(&path, &append),
        Err(Error::ContractMismatch)
    ));
    let file = Local.open_file(&path, &spec())?;
    assert_eq!(
        file.read(&file.snapshot()?, &Query::all(file.schema()))?
            .collect::<Result<Vec<_>>>()?,
        [row(1, 2, u64::MAX)]
    );
    Ok(())
}
