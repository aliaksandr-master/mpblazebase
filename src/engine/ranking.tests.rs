use super::*;
use crate::{
    accelerators::FileFactory,
    compaction::Control,
    concurrency::Snapshots,
    engine::{
        Local,
        buffered::{QueueOptions, Submission},
        journal,
        tests::trades::{options, trade},
    },
    query::{Order, Query, Reader},
    schema::Direction::{Ascending, Descending},
    write::{Batch, Writer},
};

fn key(field: u32, direction: Direction) -> SortKey {
    SortKey { field, direction }
}

#[test]
fn bind_validates_every_component_and_preserves_explicit_identity_order() -> Result<()> {
    let mut schema = options().schema;
    let order = [key(2, Ascending), key(1, Descending)];
    let bound = OrderKey::bind(&schema, &order)?;
    assert_eq!(bound.indices(), [1, 0]);
    let mut rows = [(trade(1, 3), (1, 0)), (trade(2, 3), (1, 1))];
    bound.sort_rows(&mut rows);
    assert_eq!(rows[0].0, trade(2, 3));
    assert!(matches!(
        OrderKey::bind(&schema, &[]),
        Err(Error::Unsupported)
    ));
    for id in [1, 999] {
        assert!(matches!(
            OrderKey::bind(&schema, &[key(1, Ascending), key(id, Descending)]),
            Err(Error::ContractMismatch)
        ));
    }
    for ty in ["f32", "f64"] {
        schema.fields[1].data_type.name = ty.into();
        assert!(matches!(
            OrderKey::bind(&schema, &order),
            Err(Error::Unsupported)
        ));
    }
    Ok(())
}

#[test]
fn identity_suffix_keeps_schema_key_order_after_partial_overlap() -> Result<()> {
    let mut schema = options().schema;
    for (id, name) in [(7, "venue"), (9, "account")] {
        schema.fields.push(crate::schema::Field {
            id,
            name: name.into(),
            ..schema.fields[0].clone()
        });
    }
    schema.key_fields = vec![9, 7, 1];
    let order = OrderKey::bind(&schema, &[key(2, Descending), key(7, Descending)])?;
    assert_eq!(order.indices(), [1, 2, 3, 0]);
    let row = |id, venue, account| {
        vec![
            Cell::U64(id),
            Cell::I64(5),
            Cell::U64(venue),
            Cell::U64(account),
        ]
    };
    let mut rows = [
        (row(1, 5, 2), (1, 0)),
        (row(9, 5, 1), (1, 1)),
        (row(3, 5, 1), (1, 2)),
        (row(8, 6, 9), (1, 3)),
    ];
    order.sort_rows(&mut rows);
    assert_eq!(rows.map(|(_, (_, op))| op), [3, 2, 1, 0]);
    Ok(())
}

#[test]
fn projected_and_full_order_agree_on_nulls_identity_and_origin() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut spec = options();
    spec.schema.fields[1].nullable = true;
    let file = Local.create_file(&dir.path().join("nullable"), &spec)?;
    let missing = vec![Cell::U64(9), Cell::Null];
    let input = [
        trade(2, -3),
        trade(1, -3),
        missing,
        trade(2, -3),
        trade(7, 0),
    ];
    file.accept(Batch::durable(input[..3].to_vec()))?;
    file.accept(Batch::durable(input[3..].to_vec()))?;
    let guard = file.snapshot()?;
    let origins = [(1, 0), (1, 1), (1, 2), (2, 0), (2, 1)];
    for (direction, expected) in [(Ascending, [2, 1, 0, 3, 4]), (Descending, [4, 1, 0, 3, 2])] {
        let bound = OrderKey::bind(file.schema(), &[key(2, direction)])?;
        assert_eq!(bound.indices(), [1, 0]);
        let positions = [3, 0, 1, 4, 2];
        let mut ranks = bound.ranked(&file, &guard, &positions)?;
        assert_eq!(ranks.len(), positions.len());
        for (rank, i) in ranks.iter().zip(positions) {
            assert_eq!(rank.position, i);
            assert_eq!(rank.values, [input[i][1].clone(), input[i][0].clone()]);
            assert_eq!(rank.origin, origins[i]);
        }
        ranks.sort_by(|a, b| bound.compare(a, b));
        let mut full = positions.map(|i| (input[i].clone(), origins[i]));
        bound.sort_rows(&mut full);
        assert_eq!(full, expected.map(|i| (input[i].clone(), origins[i])));
        assert_eq!(
            ranks.iter().map(|rank| rank.position).collect::<Vec<_>>(),
            expected
        );
        assert!(matches!(
            bound.ranked(&file, &guard, &[input.len()]),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn keyless_projection_orders_typed_values_and_omits_payload_fields() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for (name, parameters, low, high) in [
        ("bool", vec![], Cell::Bool(false), Cell::Bool(true)),
        (
            "utf8",
            vec![],
            Cell::Utf8("aa".into()),
            Cell::Utf8("z".into()),
        ),
        (
            "binary",
            vec![],
            Cell::Binary(vec![0, 255]),
            Cell::Binary(vec![1]),
        ),
        (
            "decimal",
            vec!["2".into()],
            Cell::I128(i128::MIN),
            Cell::I128(i128::MAX),
        ),
        ("timestamp", vec!["ns".into()], Cell::I64(-1), Cell::I64(0)),
    ] {
        let mut spec = options();
        spec.schema.key_fields.clear();
        let ty = &mut spec.schema.fields[1].data_type;
        ty.name = name.into();
        ty.parameters = parameters;
        let file = Local.create_file(&dir.path().join(name), &spec)?;
        file.accept(Batch::durable(vec![
            vec![Cell::U64(9), high.clone()],
            vec![Cell::U64(1), high.clone()],
            vec![Cell::U64(2), low.clone()],
        ]))?;
        let guard = file.snapshot()?;
        let order = OrderKey::bind(file.schema(), &[key(2, Ascending)])?;
        assert_eq!(order.indices(), [1]);
        let mut ranks = order.ranked(&file, &guard, &[1, 0, 2])?;
        ranks.sort_by(|a, b| order.compare(a, b));
        assert_eq!(ranks[0].values, [low]);
        assert_eq!(ranks[1].values, [high]);
        assert_eq!(
            ranks.iter().map(|rank| rank.position).collect::<Vec<_>>(),
            [2, 0, 1]
        );
    }
    Ok(())
}

#[test]
fn projection_requires_matching_guard_and_intact_pages_even_with_a_warm_catalog() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &options())?;
    let other = Local.create_file(&dir.path().join("other"), &options())?;
    let bound = OrderKey::bind(file.schema(), &[key(2, Ascending)])?;
    assert!(matches!(
        bound.ranked(&file, &other.snapshot()?, &[]),
        Err(Error::InvalidSnapshot)
    ));
    let empty = file.snapshot()?;
    file.accept(Batch::durable(vec![trade(1, 10)]))?;
    assert!(bound.ranked(&file, &empty, &[])?.is_empty());
    assert!(matches!(
        bound.ranked(&file, &empty, &[0]),
        Err(Error::Corrupt)
    ));
    let guard = file.snapshot()?;
    file.catalog(&guard)?;
    std::fs::OpenOptions::new()
        .write(true)
        .open(path)?
        .set_len(0)?;
    assert!(bound.ranked(&file, &guard, &[0]).is_err());
    Ok(())
}

#[test]
fn archive_and_journal_ties_use_original_operation_numbers_after_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut spec = options();
    spec.schema.sort_key[0].field = 2;
    let input = vec![trade(42, 120), trade(42, 90), trade(42, 110)];
    let queue = dir.path().join("queue");
    let file = journal::create(&queue, &spec)?;
    journal::publish(
        &file,
        vec![Submission {
            admitted_at: 0,
            hash: None,
            ticket: 1,
            retry_id: None,
            rows: input.clone(),
        }],
        QueueOptions {
            reorder: true,
            ..QueueOptions::default()
        },
    )?;
    drop(file);
    let (journal, _) = journal::open(&queue, &spec)?;
    spec.enable_sealing()?;
    let path = dir.path().join("archive");
    let file = Local.create_file(&path, &spec)?;
    file.accept(Batch::durable(input.clone()))?;
    file.seal(7)?;
    drop(file);
    spec.storage.read_only = true;
    for file in [journal, Local.open_file(&path, &spec)?] {
        let guard = file.snapshot()?;
        for name in ["full", "pages"] {
            let query = Query {
                order: Order::By(vec![key(1, Descending)]),
                index: Some(name.into()),
                ..Query::all(file.schema())
            };
            assert_eq!(
                file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
                input
            );
        }
        let bound = OrderKey::bind(file.schema(), &[key(1, Descending)])?;
        let mut ranks = bound.ranked(&file, &guard, &[0, 1, 2])?;
        ranks.sort_by(|a, b| bound.compare(a, b));
        assert_eq!(
            ranks.iter().map(|r| r.position).collect::<Vec<_>>(),
            [2, 0, 1]
        );
        assert_eq!(
            ranks.iter().map(|r| r.origin).collect::<Vec<_>>(),
            [(1, 0), (1, 1), (1, 2)]
        );
    }
    Ok(())
}
