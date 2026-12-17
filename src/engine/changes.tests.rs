use super::*;
use crate::{
    accelerators::{FileFactory, FileOptions},
    engine::{Local, tests::trades},
    mutation::Range,
    query::Reader,
    schema::{DataType, Field},
    write::{Patch, Writer},
};
use std::{sync::Barrier, time::Duration};

fn options() -> FileOptions {
    let mut schema = trades::options().schema;
    schema.fields.push(Field {
        id: 8,
        name: "revision".into(),
        ..schema.fields[0].clone()
    });
    schema.fields.push(Field {
        id: 9,
        name: "label".into(),
        data_type: DataType {
            name: "utf8".into(),
            parameters: vec![],
        },
        nullable: true,
        ..schema.fields[1].clone()
    });
    schema.revision_field = Some(8);
    FileOptions::mutable([42; 16], 7, schema)
}

fn row(revision: u64) -> Row {
    vec![
        Cell::U64(7),
        Cell::I64(100),
        Cell::U64(revision),
        Cell::Null,
    ]
}

fn token(revision: u64, commit_seq: u64, op_index: u32) -> Version {
    Version {
        revision,
        commit_seq,
        op_index,
    }
}

fn key() -> Key {
    7_u64.to_le_bytes().to_vec()
}

fn put(value: Value, revision: u64, expected: Option<Version>) -> Operation {
    Operation::Put {
        key: key(),
        value,
        revision,
        expected,
    }
}

fn delete(revision: u64, expected: Option<Version>) -> Operation {
    Operation::Delete {
        key: key(),
        revision,
        expected,
    }
}

fn patch(file: &Partition, revision: u64, base: Version) -> Result<Operation> {
    Ok(Operation::Patch {
        key: key(),
        revision,
        patch: Patch {
            base,
            field_mask: vec![9, 2],
            value: file.encode_patch(&[9, 2], &[Cell::Utf8("ok".into()), Cell::I64(90)])?,
        },
    })
}

fn interval(start: u64, end: u64, revision: u64) -> RangeDelete {
    RangeDelete {
        range: Range {
            start: start.to_le_bytes().to_vec(),
            end: end.to_le_bytes().to_vec(),
        },
        revision,
    }
}

#[test]
fn conditional_batch_observes_winners_and_tombstones_in_order() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("day"), &options())?;
    let put_at = |r, base| Ok::<_, Error>(put(file.encode_put(&row(r))?, r, base));
    let first = token(4, 1, 0);
    assert_eq!(
        file.mutate(Batch::durable(vec![
            put_at(4, None)?,
            delete(3, None),
            patch(&file, 4, first)?,
            put_at(5, Some(token(4, 1, 2)))?,
            patch(&file, 6, token(5, 1, 3))?,
        ]))?,
        1
    );
    let old = file.snapshot()?;
    let winner = file.get(&old, &key())?.ok_or(Error::Conflict)?;
    assert_eq!(winner.version, token(6, 1, 4));
    let mut result = row(6);
    result[1] = Cell::I64(90);
    result[3] = Cell::Utf8("ok".into());
    assert_eq!(winner.row, result);
    let tombstone = token(8, 2, 0);
    for rejected in [
        vec![patch(&file, 5, winner.version)?],
        vec![put_at(7, None)?, patch(&file, 7, winner.version)?],
        vec![delete(8, Some(winner.version)), patch(&file, 9, tombstone)?],
        vec![
            delete(8, None),
            put_at(7, None)?,
            delete(9, Some(token(7, 2, 1))),
        ],
        vec![delete(8, Some(first))],
        vec![put_at(8, Some(first))?],
    ] {
        assert!(matches!(
            file.mutate(Batch::durable(rejected)),
            Err(Error::Conflict)
        ));
        assert_eq!(file.force_sync()?.durable, 1);
    }
    file.mutate(Batch::durable(vec![delete(8, Some(winner.version))]))?;
    assert!(matches!(
        file.mutate(Batch::durable(vec![
            put_at(7, None)?,
            patch(&file, 9, token(7, 3, 0))?
        ])),
        Err(Error::Conflict)
    ));
    assert!(file.get(&file.snapshot()?, &key())?.is_none());
    assert_eq!(file.get(&old, &key())?.ok_or(Error::Conflict)?.row, result);
    Ok(())
}

#[test]
fn a_gap_has_a_floor_and_range_order_is_typed() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("day"), &options())?;
    let ranges = |a, b| Batch::durable(vec![interval(a, b, 5)]);
    let retry = RetryPolicy::Deduplicate {
        retention: Duration::from_secs(1),
    };
    assert!(matches!(
        file.delete_ranges(ranges(6, 8), &retry),
        Err(Error::Unsupported)
    ));
    let off = RetryPolicy::Disabled;
    assert!(matches!(
        file.delete_ranges(ranges(256, 7), &off),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(file.delete_ranges(ranges(7, 256), &off)?, 1);
    let change = |r| {
        Ok::<_, Error>(vec![
            put(file.encode_put(&row(r))?, r, None),
            patch(&file, 6, token(r, 2, 0))?,
        ])
    };
    assert!(matches!(
        file.mutate(Batch::durable(change(4)?)),
        Err(Error::Conflict)
    ));
    assert_eq!(file.mutate(Batch::durable(change(5)?))?, 2);
    file.delete_ranges(Batch::durable(vec![interval(7, 7, 7)]), &off)?;
    let live = file
        .get(&file.snapshot()?, &key())?
        .ok_or(Error::Conflict)?;
    assert_eq!(live.version, token(6, 2, 1));
    Ok(())
}

#[test]
fn two_prepared_patches_racing_on_one_base_recheck_the_winner() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("day"), &options())?;
    file.accept(Batch::durable(vec![row(1)]))?;
    let gate = Barrier::new(2);
    let updates = [patch(&file, 2, token(1, 1, 0))?];
    let race = || {
        file.publish_changes(1, |guard, group| {
            file.points(guard, group, &updates)?;
            if guard.generation() == 1 {
                gate.wait();
            }
            Ok(())
        })
    };
    let results = std::thread::scope(|scope| {
        let other = scope.spawn(race);
        (race(), other.join().unwrap())
    });
    assert!(matches!(
        results,
        (Ok(2), Err(Error::Conflict)) | (Err(Error::Conflict), Ok(2))
    ));
    assert_eq!(file.force_sync()?.durable, 2);
    Ok(())
}

#[test]
fn malformed_application_values_are_atomic_contract_errors() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("day"), &options())?;
    for (fields, cells) in [
        (vec![], vec![]),
        (vec![8], vec![Cell::U64(9)]),
        (vec![1], vec![Cell::U64(1)]),
        (vec![2, 2], vec![Cell::I64(0), Cell::I64(1)]),
        (vec![17], vec![Cell::Null]),
        (vec![2], vec![]),
        (vec![2], vec![Cell::Null]),
        (vec![9], vec![Cell::Binary(vec![])]),
    ] {
        assert!(matches!(
            file.encode_patch(&fields, &cells),
            Err(Error::ContractMismatch)
        ));
    }
    file.accept(Batch::durable(vec![row(2)]))?;
    let mut other = row(3);
    other[0] = Cell::U64(8);
    let mut corrupted = file.encode_put(&row(3))?;
    corrupted[24] ^= 1;
    let base = token(2, 1, 0);
    let masked = |field_mask, value| Operation::Patch {
        key: key(),
        revision: 3,
        patch: Patch {
            base,
            field_mask,
            value,
        },
    };
    for invalid in [
        put(corrupted, 3, None),
        put(file.encode_put(&other)?, 3, None),
        put(file.encode_put(&row(3))?, 4, None),
        put(data::encode(file.schema(), &[row(3), row(3)])?, 3, None),
        Operation::Delete {
            key: vec![],
            revision: 3,
            expected: None,
        },
        masked(vec![2], file.encode_patch(&[9], &[Cell::Null])?),
        masked(
            vec![2, 9],
            file.encode_patch(&[9, 2], &[Cell::Null, Cell::I64(9)])?,
        ),
        masked(vec![2], vec![]),
        masked(vec![8], file.encode_put(&row(3))?),
    ] {
        let batch = Batch::durable(vec![delete(1, None), invalid]);
        assert!(matches!(file.mutate(batch), Err(Error::ContractMismatch)));
        assert_eq!(file.force_sync()?.durable, 1);
    }
    Ok(())
}

#[test]
fn mutation_requires_opt_in_strict_admission_and_an_active_owner() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let legacy = Local.create_file(&temp.path().join("old"), &trades::options())?;
    let batch = || Batch::durable(vec![delete(1, None)]);
    assert!(matches!(legacy.mutate(batch()), Err(Error::Unsupported)));
    assert!(matches!(
        legacy.encode_put(&row(1)),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        legacy.encode_patch(&[], &[]),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        legacy.delete_ranges(
            Batch::durable(vec![interval(7, 9, 1)]),
            &RetryPolicy::Disabled
        ),
        Err(Error::Unsupported)
    ));
    let path = temp.path().join("day");
    let mut profile = options();
    let file = Local.create_file(&path, &profile)?;
    let mut retry = batch();
    retry.retry_id = Some([5; 16]);
    assert!(matches!(file.mutate(retry), Err(Error::Unsupported)));
    assert!(matches!(
        file.mutate(Batch::durable(vec![])),
        Err(Error::ContractMismatch)
    ));
    file.shutdown()?;
    assert!(matches!(file.mutate(batch()), Err(Error::StaleOwner)));
    drop(file);
    profile.storage.read_only = true;
    let reader = Local.open_file(&path, &profile)?;
    assert!(matches!(reader.mutate(batch()), Err(Error::Unsupported)));
    Ok(())
}

#[test]
fn patch_budget_counts_inherited_bytes_but_releases_replaced_cells() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let file = Local.create_file(&temp.path().join("day"), &options())?;
    let mut base = row(1);
    base[3] = Cell::Utf8("abc".into());
    let price = Patch {
        base: token(1, 1, 0),
        field_mask: vec![2],
        value: file.encode_patch(&[2], &[Cell::I64(90)])?,
    };
    assert!(matches!(
        values::apply(file.schema(), Cow::Borrowed(&base), &price, 2),
        Err(Error::ContractMismatch)
    ));
    let result = values::apply(file.schema(), Cow::Borrowed(&base), &price, 3)?;
    assert_eq!(result[3], base[3]);
    let clear = Patch {
        base: price.base,
        field_mask: vec![9],
        value: file.encode_patch(&[9], &[Cell::Null])?,
    };
    assert_eq!(
        values::apply(file.schema(), Cow::Owned(base), &clear, 0)?,
        row(1)
    );
    assert_eq!(values::remaining(3, &[Cell::Binary(vec![1, 2, 3])])?, 0);
    Ok(())
}

#[test]
fn conditional_checks_reject_malformed_keys_and_foreign_guards() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    let other = Local.create_file(&dir.path().join("other"), &trades::options())?;
    let bounds = interval(1, 8, 1).range;
    let foreign = other.snapshot()?;
    assert!(matches!(
        file.mutation_coverage(&foreign, &bounds),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        other.mutation_coverage(&foreign, &bounds),
        Err(Error::Unsupported)
    ));
    let snap = file.snapshot()?;
    let remove = |ops| file.delete_ranges(Batch::durable(ops), &RetryPolicy::Disabled);
    assert!(matches!(remove(vec![]), Err(Error::ContractMismatch)));
    for start in [true, false] {
        let mut bad = interval(1, 8, 2);
        if start {
            bad.range.start.pop();
        } else {
            bad.range.end.clear();
        }
        assert!(matches!(
            file.mutation_coverage(&snap, &bad.range),
            Err(Error::ContractMismatch)
        ));
        assert!(matches!(
            remove(vec![interval(0, 100, 2), bad]),
            Err(Error::ContractMismatch)
        ));
    }
    let invalid = Operation::Delete {
        key: vec![],
        revision: 3,
        expected: Some(token(1, 1, 0)),
    };
    assert!(matches!(
        file.mutate(Batch::durable(vec![invalid])),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(file.snapshot()?.generation(), 0);
    assert!(matches!(
        file.publish_changes(data::MAX_CELLS, |_, _| Ok(())),
        Err(Error::ContractMismatch)
    ));
    Ok(())
}

#[test]
fn inner_corruption_is_detected_even_with_valid_frame_checksums() -> Result<()> {
    use crate::{
        engine::Inspector,
        maintenance::{Command, CommandControl, Mode},
    };
    let dir = tempfile::tempdir()?;
    for case in ["prefix", "page", "reversed"] {
        let path = dir.path().join(case);
        let file = Local.create_file(&path, &options())?;
        let mut payload =
            delta::encode(file.schema(), &[row(1)], &[Mark::Range(vec![Cell::U64(6)])])?;
        match case {
            "prefix" => payload[12] = 255,
            "page" => *payload.last_mut().ok_or(Error::Corrupt)? ^= 128,
            _ => {}
        }
        file.publish(1, payload.len(), || Ok(payload))?;
        let guard = file.snapshot()?;
        assert!(matches!(
            file.mutation_coverage(&guard, &interval(0, 9, 1).range),
            Err(Error::Corrupt)
        ));
        let op = patch(&file, 2, token(1, 1, 0))?;
        assert!(matches!(
            file.mutate(Batch::durable(vec![op])),
            Err(Error::Corrupt)
        ));
        assert_eq!(file.snapshot()?.generation(), 1);
        drop(file);
        let inspector = Inspector::open(&path)?;
        assert!(matches!(
            inspector.execute(Command::Check, Mode::ReadOnly, false),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn summaries_check_counts_and_publication_rechecks_owner_state() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    file.accept(Batch::durable(vec![row(1)]))?;
    let mut snap = file.snapshot()?;
    snap.usage.rows += 1;
    assert!(matches!(
        file.mutation_coverage(&snap, &interval(0, 8, 1).range),
        Err(Error::Corrupt)
    ));
    let result = file.publish_changes(1, |_, group| {
        group.push(row(2), 2, Mark::Put)?;
        file.shutdown()
    });
    assert!(matches!(result, Err(Error::StaleOwner)));
    Ok(())
}

#[test]
fn multiple_patches_read_distinct_pages_and_keep_the_requested_key_order() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    for id in 1..=4 {
        let mut record = row(1);
        record[0] = Cell::U64(id);
        record[3] = Cell::Utf8(format!("label-{id}"));
        file.accept(Batch::durable(vec![record]))?;
    }
    let mut updates = vec![];
    for id in [4_u64, 1, 3, 2] {
        updates.push(Operation::Patch {
            key: id.to_le_bytes().to_vec(),
            revision: 2,
            patch: Patch {
                base: token(1, id, 0),
                field_mask: vec![2],
                value: file.encode_patch(&[2], &[Cell::I64(90)])?,
            },
        });
    }
    file.mutate(Batch::durable(updates))?;
    let guard = file.snapshot()?;
    for (op, id) in [4_u64, 1, 3, 2].into_iter().enumerate() {
        let result = file
            .get(&guard, &id.to_le_bytes().to_vec())?
            .ok_or(Error::Corrupt)?;
        assert_eq!(
            result.row,
            [
                Cell::U64(id),
                Cell::I64(90),
                Cell::U64(2),
                Cell::Utf8(format!("label-{id}"))
            ]
        );
        assert_eq!(result.version.op_index as usize, op);
    }
    Ok(())
}
