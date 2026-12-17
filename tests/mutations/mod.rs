use crate::replacement::{expensive, row, spec};
use mpblaze_base::{
    Error, Key, Result,
    accelerators::{
        Capabilities, Capability, FileFactory, FileOptions, MultiGet, RangeDelete, RangeWriter,
        RetryPolicy,
    },
    concurrency::{Snapshot, Snapshots},
    engine::{Cell, Inspector, Local, Partition},
    maintenance::{Command, CommandControl, Mode},
    mutation::{Range, Version},
    query::{Query, Reader},
    write::{Batch, Operation, Patch, Writer},
};

fn options() -> FileOptions {
    let source = spec();
    FileOptions::mutable(source.table_id, source.partition, source.schema)
}

fn key(id: u64) -> Key {
    id.to_le_bytes().to_vec()
}

fn interval(a: u64, b: u64) -> Range {
    Range {
        start: key(a),
        end: key(b),
    }
}

fn remove(file: &Partition, a: u64, b: u64, revision: u64) -> Result<u64> {
    file.delete_ranges(
        Batch::durable(vec![RangeDelete {
            range: interval(a, b),
            revision,
        }]),
        &RetryPolicy::Disabled,
    )
}

fn change(
    file: &Partition,
    id: u64,
    base: Version,
    revision: u64,
    price: i64,
) -> Result<Operation> {
    Ok(Operation::Patch {
        key: key(id),
        revision,
        patch: Patch {
            base,
            field_mask: vec![2],
            value: file.encode_patch(&[2], &[Cell::I64(price)])?,
        },
    })
}

#[test]
fn scoped_watermarks_and_visibility_survive_restart() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("quotes");
    let file = Local.create_file(&path, &options())?;
    file.negotiate(&[Capability::ConditionalMutations, Capability::RangeDelete])?;
    assert!(matches!(
        file.negotiate(&[Capability::OrderedAppend]),
        Err(Error::Unsupported)
    ));
    file.accept(Batch::durable(vec![
        row(7, 70, 1),
        row(8, 80, 1),
        row(9, 110, 1),
    ]))?;
    let before = file.snapshot()?;
    let base = file.get(&before, &key(7))?.ok_or(Error::Corrupt)?.version;
    let bounds = interval(7, 9);
    let initial = file.mutation_coverage(&before, &bounds)?;
    assert_eq!(initial.watermark, Some(1));
    assert_eq!(initial.groups[0].fields, [1, 2, 3]);
    assert_eq!(initial.groups[0].puts, 2);
    file.mutate(Batch::durable(vec![change(&file, 7, base, 2, 140)?]))?;
    let during = file.snapshot()?;
    let mut query = Query::all(file.schema());
    query.filter = Some(expensive());
    query.projection = vec![2];
    let fetch = |file: &Partition, guard: &mpblaze_base::engine::Guard<'_>, q: &Query| {
        file.read(guard, q)?.collect::<Result<Vec<_>>>()
    };
    assert_eq!(
        fetch(&file, &during, &query)?,
        [vec![Cell::I64(140)], vec![Cell::I64(110)]]
    );
    assert_eq!(remove(&file, 7, 9, 3)?, 3);
    assert_eq!(remove(&file, 7, 7, 20)?, 4);
    assert!(matches!(
        remove(&file, 9, 7, 3),
        Err(Error::ContractMismatch)
    ));
    file.accept(Batch::durable(vec![row(8, 899, 2)]))?;
    assert_eq!(file.mutation_coverage(&before, &bounds)?, initial);
    let after = file.snapshot()?;
    assert_eq!(after.generation(), 5);
    assert_eq!(
        file.mutation_coverage(&after, &interval(7, 7))?.watermark,
        None
    );
    assert!(matches!(
        file.mutation_coverage(&after, &interval(9, 8)),
        Err(Error::ContractMismatch)
    ));
    let coverage = file.mutation_coverage(&after, &interval(7, 8))?;
    assert_eq!(coverage.through, 5);
    assert_eq!(coverage.watermark, Some(3));
    let commits = |summary: &mpblaze_base::engine::MutationCoverage| {
        summary.groups.iter().map(|g| g.commit).collect::<Vec<_>>()
    };
    assert_eq!(commits(&coverage), [1, 2, 3]);
    assert_eq!(
        commits(&file.mutation_coverage(&after, &interval(8, 9))?),
        [1, 3, 5]
    );
    assert_eq!(coverage.groups[1].patches, 1);
    assert_eq!(coverage.groups[1].fields, [2, 3]);
    assert_eq!(coverage.groups[2].ranges, 1);
    assert_eq!(coverage.groups[2].fields, [1, 2, 3]);
    assert_eq!(
        file.mutation_coverage(&after, &interval(9, 10))?.watermark,
        Some(1)
    );
    let current = fetch(&file, &after, &query)?;
    assert_eq!(current, [vec![Cell::I64(110)]]);
    assert_eq!(
        file.get(&during, &key(7))?.ok_or(Error::Corrupt)?.row,
        row(7, 140, 2)
    );
    assert_eq!(
        file.get(&before, &key(7))?.ok_or(Error::Corrupt)?.row,
        row(7, 70, 1)
    );
    drop(file);
    let inspector = Inspector::open(&path)?;
    let report = inspector.execute(Command::Check, Mode::ReadOnly, false)?;
    assert!(
        report.iter().any(|d| d
            .message
            .contains("delta_groups=3 puts=4 patches=1 deletes=0 deleted_ranges=2 clean_groups=0"))
    );
    drop(inspector);
    let reopened = Local.open_file(&path, &options())?;
    let guard = reopened.snapshot()?;
    assert_eq!(
        reopened.mutation_coverage(&guard, &interval(7, 8))?,
        coverage
    );
    assert_eq!(fetch(&reopened, &guard, &query)?, current);
    query.index = Some("full".into());
    assert_eq!(fetch(&reopened, &guard, &query)?, current);
    Ok(())
}

#[test]
fn deletion_floor_applies_inside_a_batch_even_in_a_gap() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("quotes"), &options())?;
    remove(&file, 255, 260, 5)?;
    let late = Operation::Put {
        key: key(256),
        value: file.encode_put(&row(256, 30, 4))?,
        revision: 4,
        expected: None,
    };
    let hidden = Version {
        revision: 4,
        commit_seq: 2,
        op_index: 0,
    };
    assert!(matches!(
        file.mutate(Batch::durable(vec![
            late,
            change(&file, 256, hidden, 6, 90)?
        ])),
        Err(Error::Conflict)
    ));
    assert_eq!(file.snapshot()?.generation(), 1);
    file.accept(Batch::durable(vec![
        row(256, 30, 4),
        row(255, 60, 5),
        row(260, 120, 1),
    ]))?;
    let snap = file.snapshot()?;
    let items = file
        .multi_get(&snap, &[key(255), key(256), key(259), key(260)])?
        .into_iter()
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        items.iter().map(Option::is_some).collect::<Vec<_>>(),
        [true, false, false, true]
    );
    let cov = file.mutation_coverage(&snap, &interval(257, 258))?;
    assert_eq!(cov.watermark, Some(1));
    let base = items[0].as_ref().ok_or(Error::Corrupt)?.version;
    file.mutate(Batch::durable(vec![
        Operation::Delete {
            key: key(255),
            revision: 6,
            expected: Some(base),
        },
        Operation::Put {
            key: key(255),
            revision: 6,
            expected: None,
            value: file.encode_put(&row(255, 99, 6))?,
        },
        change(
            &file,
            255,
            Version {
                revision: 6,
                commit_seq: 3,
                op_index: 1,
            },
            7,
            88,
        )?,
    ]))?;
    let updated = file.snapshot()?;
    let winner = file.get(&updated, &key(255))?.ok_or(Error::Corrupt)?;
    assert_eq!(winner.row, row(255, 88, 7));
    assert_eq!(winner.version.op_index, 2);
    let cov = file.mutation_coverage(&updated, &interval(255, 256))?;
    assert_eq!(cov.groups[2].deletes, 1);
    Ok(())
}

#[test]
fn fast_open_defers_mutation_damage_to_reads_and_check() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("quotes");
    let file = Local.create_file(&path, &options())?;
    file.accept(Batch::durable(vec![row(1, 110, 1)]))?;
    remove(&file, 0, 3, 2)?;
    drop(file);
    let mut bytes = std::fs::read(&path)?;
    let marker = bytes
        .windows(4)
        .rposition(|window| window == b"MPM1")
        .ok_or(Error::Corrupt)?;
    bytes[marker + 12] ^= 1;
    std::fs::write(&path, bytes)?;
    let inspector = Inspector::open(&path)?;
    inspector.execute(Command::Inspect, Mode::ReadOnly, false)?;
    assert!(matches!(
        inspector.execute(Command::Check, Mode::ReadOnly, false),
        Err(Error::Corrupt)
    ));
    drop(inspector);
    let reopened = Local.open_file(&path, &options())?;
    let guard = reopened.snapshot()?;
    assert!(matches!(
        reopened.mutation_coverage(&guard, &interval(0, 1)),
        Err(Error::Corrupt)
    ));
    assert!(matches!(reopened.get(&guard, &key(1)), Err(Error::Corrupt)));
    let mut query = Query::all(reopened.schema());
    query.index = Some("full".into());
    assert!(matches!(reopened.read(&guard, &query), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn mixed_history_matches_an_eager_map_after_every_commit() -> Result<()> {
    use std::collections::BTreeMap;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("reference");
    let mut file = Local.create_file(&path, &options())?;
    let mut state = 0x879a_5689_9f30_12a1_u64;
    let mut draw = |bound| {
        state = state
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (state >> 32) % bound
    };
    let mut model: BTreeMap<u64, (Version, Option<i64>)> = BTreeMap::new();
    let mut patches = 0;
    for commit_seq in 1..=64 {
        let start = draw(16);
        let mut end = start + 1;
        let mut revision = draw(8);
        let mut price = None;
        match draw(6) {
            0 => {
                end = start + draw(17 - start);
                assert_eq!(remove(&file, start, end, revision)?, commit_seq);
            }
            1 => {
                let op = Operation::Delete {
                    key: key(start),
                    revision,
                    expected: None,
                };
                assert_eq!(file.mutate(Batch::durable(vec![op]))?, commit_seq);
            }
            2 if model.get(&start).is_some_and(|(_, v)| v.is_some()) => {
                let base = model[&start].0;
                revision = revision.max(base.revision);
                price = Some(141);
                file.mutate(Batch::durable(vec![change(
                    &file, start, base, revision, 141,
                )?]))?;
                patches += 1;
            }
            _ => {
                price = Some(99);
                file.accept(Batch::durable(vec![row(start, 99, revision)]))?;
            }
        }
        let token = Version {
            commit_seq,
            op_index: 0,
            revision,
        };
        for id in start..end {
            if model
                .get(&id)
                .is_none_or(|(prev, _)| prev.revision <= revision)
            {
                model.insert(id, (token, price));
            }
        }
        if commit_seq % 8 == 0 {
            drop(file);
            file = Local.open_file(&path, &options())?;
        }
        let guard = file.snapshot()?;
        let expected = model
            .iter()
            .filter_map(|(&id, (v, p))| p.map(|n| row(id, n, v.revision)))
            .collect::<Vec<_>>();
        let mut query = Query::all(file.schema());
        for plan in ["pages", "full"] {
            query.index = Some(plan.into());
            assert_eq!(
                file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
                expected,
                "{plan} at {commit_seq}"
            );
        }
        for id in 0..16 {
            let got = file.get(&guard, &key(id))?.map(|v| (v.version, v.row));
            let expected = model
                .get(&id)
                .and_then(|(v, p)| p.map(|n| (*v, row(id, n, v.revision))));
            assert_eq!(got, expected, "key {id} at {commit_seq}");
        }
    }
    assert!(patches > 0);
    Ok(())
}

#[test]
fn exactly_one_optimistic_patch_publishes_and_failed_put_is_absent() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("race");
    let file = Local.create_file(&path, &options())?;
    file.accept(Batch::durable(vec![row(7, 70, 1)]))?;
    let base = file
        .get(&file.snapshot()?, &key(7))?
        .ok_or(Error::Corrupt)?
        .version;
    let barrier = std::sync::Barrier::new(2);
    let race = |id| {
        let put = Operation::Put {
            key: key(id),
            value: file.encode_put(&row(id, 50, 1))?,
            revision: 1,
            expected: None,
        };
        let correction = change(&file, 7, base, 2, if id == 8 { 80 } else { 90 })?;
        barrier.wait();
        file.mutate(Batch::durable(vec![put, correction]))
    };
    let (a, b) = std::thread::scope(|scope| {
        let a = scope.spawn(|| race(8));
        let b = race(9);
        (a.join(), b)
    });
    let first = a.map_err(|_| Error::UnknownOutcome)?;
    let (ok, bad, price) = match (first, b) {
        (Ok(2), Err(Error::Conflict)) => (8, 9, 80),
        (Err(Error::Conflict), Ok(2)) => (9, 8, 90),
        _ => return Err(Error::Corrupt),
    };
    drop(file);
    let file = Local.open_file(&path, &options())?;
    let guard = file.snapshot()?;
    assert_eq!(guard.generation(), 2);
    assert_eq!(
        file.get(&guard, &key(7))?.ok_or(Error::Corrupt)?.row,
        row(7, price, 2)
    );
    assert!(file.get(&guard, &key(ok))?.is_some());
    assert!(file.get(&guard, &key(bad))?.is_none());
    Ok(())
}

#[test]
fn ordered_column_hints_fail_before_publication() -> Result<()> {
    use mpblaze_base::accelerators::{Column, ColumnarWriter, IngestOrder, InsertOptions, Values};
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options())?;
    for order in [IngestOrder::Presorted, IngestOrder::OrderedAppend] {
        let mut batch = crate::common::columns(&[7], &[120]);
        batch.columns.push(Column {
            field: 3,
            values: Values::U64(&[1]),
            validity: None,
        });
        let result = file.insert_columns(
            Batch::durable(vec![batch]),
            &InsertOptions {
                order,
                ..InsertOptions::default()
            },
        );
        assert!(matches!(result, Err(Error::Unsupported)));
        assert_eq!(file.snapshot()?.generation(), 0);
    }
    Ok(())
}
