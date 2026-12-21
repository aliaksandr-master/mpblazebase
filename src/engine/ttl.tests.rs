use super::*;
use crate::{
    accelerators::{FileFactory, FileOptions, RangeDelete, RangeWriter, RetryPolicy},
    compaction::{
        self,
        ttl::{
            Control as TtlControl, TableRules,
            recovery::{RecoveryControl, RestoreTarget},
        },
    },
    config::Settings,
    engine::{Cell, tests::trades},
    mutation::Range,
    query::Reader,
    schema::Field,
    write::{Batch, Operation, Writer},
};
use std::num::NonZeroUsize;

pub(super) fn options() -> Result<FileOptions> {
    let mut schema = trades::options().schema;
    schema.fields.push(Field {
        id: 8,
        name: "revision".into(),
        ..schema.fields[0].clone()
    });
    schema.revision_field = Some(8);
    let mut options = FileOptions::mutable([42; 16], 7, schema);
    options.enable_ttl()?;
    Ok(options)
}

fn key(id: u64) -> Vec<u8> {
    id.to_le_bytes().to_vec()
}

pub(super) fn row(id: u64, price: i64, revision: u64) -> Row {
    vec![Cell::U64(id), Cell::I64(price), Cell::U64(revision)]
}

fn put(
    file: &Partition,
    id: u64,
    price: i64,
    revision: u64,
    expected: Option<Version>,
) -> Result<Operation> {
    Ok(Operation::Put {
        key: key(id),
        value: file.encode_put(&row(id, price, revision))?,
        revision,
        expected,
    })
}

fn bind(file: &Partition, toml: &str) -> Result<Vec<Rule>> {
    let settings = Settings {
        root: ".".into(),
        version: 1,
        toml: toml.into(),
    };
    Local
        .bind_ttl(&settings, file.schema())?
        .ok_or(Error::ContractMismatch)
}

#[test]
fn versioned_recovery_preserves_conflicts_floors_tokens_and_protection() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("versioned-ttl");
    let options = options()?;
    let file = Local.create_file(&path, &options)?;
    file.accept(Batch::durable((1..=5).map(|id| row(id, -10, 10)).collect()))?;
    let before_policy = file.snapshot()?;
    let original = file
        .get(&before_policy, &key(1))?
        .ok_or(Error::Conflict)?
        .version;
    let rules = bind(
        &file,
        "[[ttl]]\nname='negative'\ncondition='price_ticks < 0'\nrecoverable=true\nrecovery_period='1d'",
    )?;
    assert_eq!(TtlControl::replace(&file, 7, 0, rules)?, 1);
    assert!(matches!(file.run_ttl(), Err(Error::Backpressure)));
    drop(before_policy);
    let pinned = file.snapshot()?;
    assert_eq!(TtlControl::preview(&file, 7, 0)?.deletion_candidates, 5);
    assert_eq!(file.run_ttl()?.ttl_deleted, 5);
    assert!(file.get(&file.snapshot()?, &key(1))?.is_none());
    assert!(file.get(&pinned, &key(1))?.is_some());
    drop(pinned);
    let event = file
        .history(7, None, NonZeroUsize::new(10).unwrap())?
        .remove(0);
    assert_eq!(event.deleted_rows, 5);
    let operation = event.operation;
    file.mutate(Batch::durable(vec![
        put(&file, 2, 20, 11, None)?,
        Operation::Delete {
            key: key(3),
            revision: 11,
            expected: None,
        },
        put(&file, 5, -99, 9, None)?,
    ]))?;
    file.delete_ranges(
        Batch::durable(vec![RangeDelete {
            range: Range {
                start: key(4),
                end: key(5),
            },
            revision: 11,
        }]),
        &RetryPolicy::Disabled,
    )?;
    assert!(file.get(&file.snapshot()?, &key(5))?.is_none());
    compaction::Control::compact(&file, 7, compaction::Policy::Manual)?;
    drop(file);
    let file = Local.open_file(&path, &options)?;
    let restored = file.restore(7, RestoreTarget::Operation(operation))?;
    assert_eq!(restored.restored, 2);
    assert_eq!(restored.skipped_conflict, 3);
    let current = file
        .get(&file.snapshot()?, &key(1))?
        .ok_or(Error::Conflict)?;
    assert_eq!(current.row, row(1, -10, 10));
    assert_ne!(current.version, original);
    assert_eq!(current.version.revision, 10);
    assert_eq!(
        file.get(&file.snapshot()?, &key(2))?
            .ok_or(Error::Conflict)?
            .row,
        row(2, 20, 11)
    );
    for id in [3, 4] {
        assert!(file.get(&file.snapshot()?, &key(id))?.is_none());
    }
    assert_eq!(
        file.get(&file.snapshot()?, &key(5))?
            .ok_or(Error::Conflict)?
            .row,
        row(5, -10, 10)
    );
    assert!(matches!(
        file.mutate(Batch::durable(vec![put(&file, 1, 1, 11, Some(original))?])),
        Err(Error::Conflict)
    ));
    file.mutate(Batch::durable(vec![put(&file, 5, -99, 9, None)?]))?;
    assert_eq!(
        file.get(&file.snapshot()?, &key(5))?
            .ok_or(Error::Conflict)?
            .row,
        row(5, -10, 10)
    );
    let repeated = file.restore(7, RestoreTarget::Operation(operation))?;
    assert_eq!(repeated.restored, 0);
    assert_eq!(repeated.skipped_already_restored, 2);
    assert_eq!(file.run_ttl()?.ttl_deleted, 0);
    compaction::Control::compact(&file, 7, compaction::Policy::Manual)?;
    drop(file);
    let file = Local.open_file(&path, &options)?;
    assert_eq!(file.run_ttl()?.ttl_deleted, 0);
    file.release_protection(7, operation)?;
    file.release_protection(7, operation)?;
    assert_eq!(file.run_ttl()?.ttl_deleted, 2);
    Ok(())
}

#[test]
fn empty_checkpoint_occurrences_and_independent_recovery_windows() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("append-ttl");
    let mut options = trades::options();
    options.enable_ttl()?;
    let file = Local.create_file(&path, &options)?;
    let rules = bind(
        &file,
        r"
        [[ttl]]
        name = 'short'
        condition = 'price_ticks < 0'
        recoverable = true
        recovery_period = '1d'
        [[ttl]]
        name = 'long'
        condition = 'price_ticks < 0'
        recoverable = true
        recovery_period = '1w'
        [[ttl]]
        name = 'all'
        condition = 'trade_id > 0'
    ",
    )?;
    assert_eq!(file.replace(7, 0, rules)?, 1);
    assert!(matches!(file.replace(7, 0, vec![]), Err(Error::Conflict)));
    drop(file);
    let file = Local.open_file(&path, &options)?;
    assert_eq!(file.revision(7)?, 1);
    file.accept(Batch::durable(vec![
        trades::trade(1, -1),
        trades::trade(1, -1),
        trades::trade(2, 1),
    ]))?;
    let original = file.snapshot()?.visible_through();
    let limit = NonZeroUsize::new(1).unwrap();
    assert_eq!(file.preview(7, 0)?.deletion_candidates, 3);
    assert_eq!(file.history(7, None, limit)?.len(), 0);
    assert_eq!(file.run_ttl()?.ttl_deleted, 3);
    let event = file.history(7, None, limit)?.remove(0);
    assert_eq!(event.deleted_rows, 3);
    assert_eq!(
        event
            .rules
            .iter()
            .map(|r| r.matched_rows)
            .collect::<Vec<_>>(),
        [2, 2, 3]
    );
    let operation = event.operation;
    assert_eq!(file.history(7, Some(operation), limit)?.len(), 0);
    let until = event.rules[0].restore_until_utc_ns.unwrap();
    file.modify_ledger(7, |ledger, _, _, _| {
        Ok((Change::metadata(ledger.purge(until)), ()))
    })?;
    drop(file);
    let file = Local.open_file(&path, &options)?;
    assert_eq!(file.snapshot()?.usage.rows, 0);
    file.accept(Batch::durable(vec![trades::trade(3, 3)]))?;
    assert_eq!(file.replace(7, 1, vec![])?, 2);
    let rule = |name: &str| RestoreTarget::Rule {
        name: name.into(),
        policy_revision: 1,
        through: operation,
    };
    assert_eq!(file.restore(7, rule("short"))?.skipped_expired, 2);
    assert_eq!(file.restore(7, rule("all"))?.skipped_unrecoverable, 3);
    let one = || RestoreTarget::Occurrence {
        operation,
        commit_seq: original,
        op_index: 1,
    };
    assert_eq!(file.restore(7, one())?.restored, 1);
    assert_eq!(file.restore(7, one())?.skipped_already_restored, 1);
    let result = file.restore(7, rule("long"))?;
    assert_eq!((result.restored, result.skipped_already_restored), (1, 1));
    assert_eq!(file.snapshot()?.usage.rows, 3);
    assert_eq!(file.history(7, None, limit)?[0].retained_bytes, 0);
    Ok(())
}

#[test]
fn reset_column_preserves_rows_and_delete_recovers_original_values() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("reset");
    let mut options = trades::options();
    let mut time = options.schema.fields[1].clone();
    time.id = 3;
    time.name = "created_at".into();
    time.data_type.name = "timestamp".into();
    time.data_type.parameters = vec!["ns".into()];
    options.schema.fields.push(time);
    options.enable_ttl()?;
    let file = Local.create_file(&path, &options)?;
    let rules = bind(
        &file,
        r"
        [[ttl]]
        action='reset_column'
        field='price_ticks'
        deadline='created_at'
        [[ttl]]
        name='negative'
        condition='price_ticks < 0'
        recoverable=true
        recovery_period='1d'
    ",
    )?;
    let row = |id, price| vec![Cell::U64(id), Cell::I64(price), Cell::I64(0)];
    file.accept(Batch::durable(vec![row(1, 10), row(2, -10)]))?;
    file.replace(7, 0, rules)?;
    assert_eq!(file.run_ttl()?.ttl_deleted, 1);
    let operation = file.history(7, None, NonZeroUsize::MIN)?[0].operation;
    file.restore(7, RestoreTarget::Operation(operation))?;
    let guard = file.snapshot()?;
    let image = Image::read(&file, &guard, file.catalog(&guard)?)?;
    assert_eq!(image.rows, [row(1, 0), row(2, -10)]);
    Ok(())
}

#[test]
fn interrupted_mirror_allows_restore_without_append() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("mirror");
    let mut options = trades::options();
    options.enable_ttl()?;
    let file = Local.create_file(&path, &options)?;
    file.accept(Batch::durable(vec![trades::trade(1, 1)]))?;
    let rules = bind(
        &file,
        "[[ttl]]\nname='one'\ncondition='trade_id = 1'\nrecoverable=true\nrecovery_period='1d'",
    )?;
    file.replace(7, 0, rules)?;
    let guard = file.snapshot()?;
    let mut ledger = file.ledger(&guard)?;
    let mut image = Image::read(&file, &guard, file.catalog(&guard)?)?;
    let seq = guard.visible_through() + 1;
    let change = ledger.expire(file.schema(), &mut image, seq, now()?)?;
    assert_eq!(change.deleted, 1);
    let payload = image.encode(&file, &ledger)?;
    let reservation = file
        .state()?
        .disk
        .reserve_ttl(guard.generation(), payload.len(), 0, true)?;
    let prepared = reservation.write(&payload)?;
    // Stop immediately after committing the first slot.
    file.state()?.disk.switch(prepared)?;
    drop(guard);
    drop(file);
    let file = Local.open_file(&path, &options)?;
    assert_eq!(file.snapshot()?.visible_through(), seq);
    let op = file.history(7, None, NonZeroUsize::MIN)?[0].operation;
    assert_eq!(file.restore(7, RestoreTarget::Operation(op))?.restored, 1);
    assert_eq!(file.snapshot()?.usage.rows, 1);
    Ok(())
}

#[test]
fn expired_candidate_and_small_rewrite_budget_leave_the_old_view() -> Result<()> {
    use crate::accelerators::CompactionStrategy;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("delay");
    let mut options = trades::options();
    options.enable_ttl()?;
    let file = Local.create_file(&path, &options)?;
    file.accept(Batch::durable(vec![trades::trade(1, 1)]))?;
    let mut job = CompactionOptions::default();
    job.budget.max_amplification_milli = std::num::NonZeroU32::new(5000).unwrap();
    assert!(matches!(
        file.rewrite(&job, false),
        Err(Error::Backpressure)
    ));
    job.strategy = CompactionStrategy::Vertical {
        fields_per_pass: NonZeroUsize::MIN,
    };
    assert!(matches!(file.rewrite(&job, false), Err(Error::Unsupported)));
    let rules = bind(
        &file,
        "[[ttl]]\nname='one'\ncondition='trade_id = 1'\nrecoverable=true\nrecovery_period='1s'",
    )?;
    file.replace(7, 0, rules)?;
    let guard = file.snapshot()?;
    let mut ledger = file.ledger(&guard)?;
    let mut image = Image::read(&file, &guard, file.catalog(&guard)?)?;
    let change = ledger.expire(
        file.schema(),
        &mut image,
        guard.visible_through() + 1,
        now()?,
    )?;
    assert_eq!(
        change.valid_until,
        Some(ledger.events[0].published + 1_000_000_000)
    );
    let payload = image.encode(&file, &ledger)?;
    std::thread::sleep(std::time::Duration::from_millis(1010));
    assert!(matches!(
        file.publish_image(&guard, &payload, 0, &change),
        Err(Error::Conflict)
    ));
    assert_eq!(file.snapshot()?.usage.rows, 1);
    assert_eq!(file.history(7, None, NonZeroUsize::MIN)?.len(), 0);
    Ok(())
}

#[test]
fn equivalent_unnamed_rules_cannot_remove_restore_protection() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("canonical");
    let mut options = trades::options();
    options.enable_ttl()?;
    let file = Local.create_file(&path, &options)?;
    file.accept(Batch::durable(vec![trades::trade(1, 1)]))?;
    let mut rules = bind(
        &file,
        "[[ttl]]\ncondition='trade_id = 1'\n[[ttl]]\nname='one'\ncondition='trade_id = 1'\nrecoverable=true\nrecovery_period='1d'",
    )?;
    file.replace(7, 0, rules.clone())?;
    file.run_ttl()?;
    let op = file.history(7, None, NonZeroUsize::MIN)?[0].operation;
    assert_eq!(file.restore(7, RestoreTarget::Operation(op))?.restored, 1);
    for (revision, alias) in [(1, "="), (2, "EQ")] {
        if let Rule::DeleteWhere(crate::views::Expr::Call { function, .. }) = &mut rules[0] {
            *function = alias.into();
        }
        file.replace(7, revision, rules.clone())?;
        assert_eq!(file.run_ttl()?.ttl_deleted, 0);
    }
    file.release_protection(7, op)?;
    assert_eq!(file.run_ttl()?.ttl_deleted, 1);
    Ok(())
}

#[test]
fn versioned_restore_replaces_its_barrier_at_the_cell_limit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("full");
    let file = Local.create_file(&path, &options()?)?;
    let rules = bind(
        &file,
        "[[ttl]]\nname='one'\ncondition='trade_id = 1'\nrecoverable=true\nrecovery_period='1d'",
    )?;
    file.replace(7, 0, rules)?;
    let count = data::MAX_CELLS / file.schema().fields.len();
    let rows = (0..count).map(|id| row(id as u64, 1, 1)).collect();
    file.accept(Batch::durable(rows))?;
    assert_eq!(file.run_ttl()?.ttl_deleted, 1);
    let operation = file.history(7, None, NonZeroUsize::MIN)?[0].operation;
    let report = file.restore(
        7,
        RestoreTarget::Key {
            operation,
            key: key(1),
        },
    )?;
    assert_eq!(report.restored, 1);
    assert_eq!(file.snapshot()?.usage.rows, count);
    assert!(file.get(&file.snapshot()?, &key(1))?.is_some());
    Ok(())
}

#[test]
fn purge_retires_the_last_copy_and_cannot_reopen_after_clock_rollback() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("purge");
    let mut options = trades::options();
    options.enable_ttl()?;
    let file = Local.create_file(&path, &options)?;
    file.accept(Batch::durable(vec![trades::trade(1, 1)]))?;
    let rules = bind(
        &file,
        "[[ttl]]\nname='one'\ncondition='trade_id = 1'\nrecoverable=true\nrecovery_period='1d'",
    )?;
    file.replace(7, 0, rules)?;
    file.run_ttl()?;
    file.purge_expired(7)?;
    let event = file.history(7, None, NonZeroUsize::MIN)?.remove(0);
    assert!(event.retained_bytes > 0);
    let deadline = event.rules[0].restore_until_utc_ns.unwrap();
    file.modify_ledger(7, |ledger, _, _, _| {
        Ok((Change::metadata(ledger.purge(deadline)), ()))
    })?;
    drop(file);
    let file = Local.open_file(&path, &options)?;
    assert_eq!(
        file.history(7, None, NonZeroUsize::MIN)?[0].retained_bytes,
        0
    );
    assert_eq!(
        file.restore(7, RestoreTarget::Operation(event.operation))?
            .skipped_expired,
        1
    );
    assert!(matches!(
        file.rewrite(&CompactionOptions::default(), false),
        Err(Error::Backpressure)
    ));
    Ok(())
}

#[test]
fn ttl_control_rejects_mismatched_profiles_and_unknown_history() -> Result<()> {
    use crate::compaction::ttl::recovery::OperationId;
    let dir = tempfile::tempdir()?;
    let plain = Local.create_file(&dir.path().join("plain"), &trades::options())?;
    assert!(matches!(plain.run_ttl(), Err(Error::Unsupported)));
    assert!(matches!(plain.preview(7, 0), Err(Error::Unsupported)));
    assert!(matches!(
        plain.replace(7, 0, vec![]),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        plain.state()?.disk.reserve_ttl(0, 0, 0, true),
        Err(Error::Unsupported)
    ));
    let mut owned = trades::options();
    owned.enable_table_ttl()?;
    let orphan = Local.create_file(&dir.path().join("owned"), &owned)?;
    assert!(matches!(orphan.revision(7), Err(Error::Conflict)));
    let file = Local.create_file(&dir.path().join("file"), &options()?)?;
    assert!(matches!(file.revision(8), Err(Error::ContractMismatch)));
    assert!(matches!(
        file.history(8, None, NonZeroUsize::MIN),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        file.history(7, Some(OperationId(1)), NonZeroUsize::MIN),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        file.release_protection(7, OperationId(1)),
        Err(Error::ContractMismatch)
    ));
    for target in [
        RestoreTarget::Operation(OperationId(1)),
        RestoreTarget::Key {
            operation: OperationId(1),
            key: vec![],
        },
        RestoreTarget::Occurrence {
            operation: OperationId(1),
            commit_seq: 1,
            op_index: 0,
        },
    ] {
        assert!(matches!(
            file.restore(7, target),
            Err(Error::ContractMismatch)
        ));
    }
    let job = file.rewrite.lock().unwrap();
    assert!(matches!(file.run_ttl(), Err(Error::Conflict)));
    assert!(matches!(file.purge_expired(7), Err(Error::Conflict)));
    drop(job);
    assert!(!file.run_ttl()?.published);
    assert!(
        !file
            .rewrite_ttl(&CompactionOptions::default(), true, false, true)?
            .published
    );
    compaction::Control::defragment(&file, 7)?;
    assert_eq!(file.revision(7)?, 0);
    Ok(())
}

#[test]
fn preview_and_defrag_never_publish_deletions() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("defrag");
    let mut spec = trades::options();
    spec.enable_ttl()?;
    let file = Local.create_file(&path, &spec)?;
    file.accept(Batch::durable(vec![
        trades::trade(1, 1),
        trades::trade(2, 2),
    ]))?;
    let rules = bind(&file, "[[ttl]]\ncondition='trade_id = 1'")?;
    file.replace(7, 0, rules)?;
    let mut job = CompactionOptions::default();
    let preview = file.rewrite(&job, true)?;
    assert_eq!(preview.ttl_deleted, 1);
    assert!(!preview.published);
    job.max_input_bytes = 1;
    assert!(matches!(
        file.rewrite(&job, false),
        Err(Error::Backpressure)
    ));
    job.max_input_bytes = usize::MAX;
    job.max_scratch_bytes = 1;
    assert!(matches!(file.rewrite(&job, true), Err(Error::Backpressure)));
    compaction::Control::defragment(&file, 7)?;
    compaction::Control::defragment(&file, 7)?;
    assert_eq!(file.snapshot()?.usage.rows, 2);
    assert_eq!(file.history(7, None, NonZeroUsize::MIN)?.len(), 0);
    let stale = file.snapshot()?;
    let ledger = file.ledger(&stale)?;
    let image = Image::read(&file, &stale, file.catalog(&stale)?)?;
    file.accept(Batch::durable(vec![trades::trade(3, 3)]))?;
    assert!(matches!(
        file.publish_image(
            &stale,
            &image.encode(&file, &ledger)?,
            2,
            &Change::metadata(true)
        ),
        Err(Error::Conflict)
    ));
    drop(stale);
    assert_eq!(file.run_ttl()?.ttl_deleted, 1);
    drop(file);
    spec.storage.read_only = true;
    let reader = Local.open_file(&path, &spec)?;
    assert_eq!(reader.preview(7, 0)?.deletion_candidates, 0);
    assert!(reader.run_ttl().is_err());
    assert!(reader.replace(7, 1, vec![]).is_err());
    assert_eq!(reader.snapshot()?.usage.rows, 2);
    Ok(())
}

#[test]
fn invalid_ledger_and_future_events_cannot_drive_maintenance() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for (name, expected) in [
        ("managed", Error::Conflict),
        ("future", Error::Corrupt),
        ("broken", Error::Corrupt),
    ] {
        let file = Local.create_file(&dir.path().join(name), &options()?)?;
        file.accept(Batch::durable(vec![row(1, 12, 1)]))?;
        let guard = file.snapshot()?;
        let mut ledger = file.ledger(&guard)?;
        let mut image = Image::read(&file, &guard, file.catalog(&guard)?)?;
        ledger.managed = name == "managed";
        if name == "future" {
            ledger.rules = bind(&file, "[[ttl]]\ncondition='trade_id = 1'")?;
            ledger.expire(file.schema(), &mut image, 2, now()?)?;
            ledger.events[0].sequence = 3;
        }
        let mut payload = image.encode(&file, &ledger)?;
        if name == "broken" {
            payload[8] = 2;
        }
        let mut change = Change::metadata(true);
        change.logical = true;
        file.publish_image(&guard, &payload, image.rows.len(), &change)?;
        drop(guard);
        let epoch = file.snapshot()?.generation();
        assert_eq!(
            std::mem::discriminant(&file.run_ttl().unwrap_err()),
            std::mem::discriminant(&expected)
        );
        assert!(file.preview(7, 0).is_err());
        assert!(file.purge_expired(7).is_err());
        assert!(file.revision(7).is_err());
        assert!(file.history(7, None, NonZeroUsize::MIN).is_err());
        if name == "broken" {
            assert!(checkpoint::verify(&file.state()?.disk, &file.header).is_err());
        }
        assert_eq!(file.snapshot()?.generation(), epoch);
    }
    Ok(())
}

#[test]
fn invalid_policy_or_image_cannot_replace_the_last_commit() -> Result<()> {
    use crate::{compaction::ttl::Recovery, views::Expr};
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("invalid"), &options()?)?;
    file.accept(Batch::durable(vec![row(1, 12, 1)]))?;
    let guard = file.snapshot()?;
    let catalog = file.catalog(&guard)?;
    let mut image = Image::read(&file, &guard, catalog)?;
    let mut ledger = file.ledger(&guard)?;
    ledger
        .rules
        .push(Rule::DeleteWhere(Expr::Parameter("missing".into())));
    assert!(file.replace(7, 0, ledger.rules.clone()).is_err());
    assert!(ledger.preview(file.schema(), &image, 0).is_err());
    assert!(ledger.expire(file.schema(), &mut image, 2, 0).is_err());
    assert!(image.encode(&file, &ledger).is_err());
    assert!(
        file.modify_ledger(7, |l, _, _, _| {
            l.rules.clone_from(&ledger.rules);
            Ok((Change::metadata(true), ()))
        })
        .is_err()
    );

    ledger.rules = bind(&file, "[[ttl]]\nname='test'\ncondition='trade_id = 1'")?;
    if let Rule::NamedDelete { recovery, .. } = &mut ledger.rules[0] {
        *recovery = Recovery::RetainFor(std::num::NonZeroU64::MAX);
    }
    assert!(matches!(
        ledger.expire(file.schema(), &mut image, 2, 0),
        Err(Error::ContractMismatch)
    ));
    ledger.rules = bind(&file, "[[ttl]]\ncondition='trade_id = 1'")?;
    let mut image = Image::read(&file, &guard, catalog)?;
    image.rows[0][2] = Cell::I64(0);
    assert!(matches!(
        ledger.expire(file.schema(), &mut image, 2, 0),
        Err(Error::Corrupt)
    ));
    let mut image = Image::read(&file, &guard, catalog)?;
    image.rows[0].clear();
    assert!(image.live_input(&file, &ledger).is_err());
    assert!(image.encode(&file, &ledger).is_err());
    assert_eq!(file.snapshot()?.generation(), guard.generation());
    assert_eq!(file.revision(7)?, 0);
    Ok(())
}

#[test]
fn date_overflow_aborts_the_whole_expiry() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut spec = trades::options();
    spec.enable_ttl()?;
    let field = &mut spec.schema.fields[1];
    field.data_type.name = "timestamp".into();
    field.data_type.parameters = vec!["ns".into()];
    let file = Local.create_file(&dir.path().join("overflow"), &spec)?;
    file.accept(Batch::durable(vec![
        trades::trade(1, 0),
        trades::trade(2, i64::MAX),
    ]))?;
    file.replace(
        7,
        0,
        bind(&file, "[[ttl]]\ndeadline='price_ticks + INTERVAL 1 DAY'")?,
    )?;
    let guard = file.snapshot()?;
    assert!(file.preview(7, now()?).is_err());
    assert!(file.run_ttl().is_err());
    assert_eq!(file.snapshot()?.generation(), guard.generation());
    assert_eq!(file.history(7, None, NonZeroUsize::MIN)?.len(), 0);
    Ok(())
}

#[test]
fn restore_rejects_bad_payload_or_mismatched_key_before_publishing() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for bad_key in [true, false] {
        let file = Local.create_file(&dir.path().join(bad_key.to_string()), &options()?)?;
        file.accept(Batch::durable(vec![row(1, 12, 1), row(2, 12, 1)]))?;
        let rules = bind(
            &file,
            "[[ttl]]\nname='test'\ncondition='trade_id > 0'\nrecoverable=true\nrecovery_period='1d'",
        )?;
        file.replace(7, 0, rules)?;
        file.run_ttl()?;
        let op = file.history(7, None, NonZeroUsize::MIN)?[0].operation;
        file.modify_ledger(7, |ledger, _, _, _| {
            let entry = &mut ledger.events[0].entries[1];
            if bad_key {
                entry.barrier.as_mut().unwrap().0[0] ^= 1;
            } else {
                entry.payload.truncate(1);
            }
            Ok((Change::metadata(true), ()))
        })?;
        let generation = file.snapshot()?.generation();
        assert!(matches!(
            file.restore(7, RestoreTarget::Operation(op)),
            Err(Error::Corrupt)
        ));
        assert_eq!(file.snapshot()?.generation(), generation);
        assert!(file.get(&file.snapshot()?, &key(1))?.is_none());
    }
    Ok(())
}
