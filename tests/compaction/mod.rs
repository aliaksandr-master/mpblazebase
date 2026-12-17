use crate::{
    common::{options, trade},
    replacement::{row, spec},
};
use mpblaze_base::{
    Error, Result,
    accelerators::{
        Capabilities, Capability, CompactionControl, FileFactory, FileOptions, RangeDelete,
        RangeWriter, RetryPolicy,
    },
    compaction::{Control, Policy},
    concurrency::{Snapshot, Snapshots},
    engine::{Buffered, Cell, CompactionOptions, Inspector, Local, Partition, QueueOptions},
    maintenance::{Command, CommandControl, Mode},
    mutation::Range,
    query::{Query, Reader},
    write::{Batch, Operation, Patch, Writer},
};
use std::sync::Arc;

fn mutable() -> Result<FileOptions> {
    let source = spec();
    let mut profile = FileOptions::mutable(source.table_id, source.partition, source.schema);
    profile.enable_compaction()?;
    Ok(profile)
}

fn key(id: u64) -> Vec<u8> {
    id.to_le_bytes().to_vec()
}

fn analysis(file: &Partition) -> Result<String> {
    Ok(file.execute(Command::Analyze, Mode::ReadOnly, false)?[0]
        .message
        .clone())
}

fn correction(
    file: &Partition,
    base: mpblaze_base::mutation::Version,
    revision: u64,
    price: i64,
) -> Result<Operation> {
    Ok(Operation::Patch {
        key: key(7),
        revision,
        patch: Patch {
            base,
            field_mask: vec![2],
            value: file.encode_patch(&[2], &[Cell::I64(price)])?,
        },
    })
}

fn check_reopen(path: &std::path::Path, expected: mpblaze_base::mutation::Version) -> Result<()> {
    let inspector = Inspector::open(path)?;
    inspector.execute(Command::Check, Mode::ReadOnly, false)?;
    drop(inspector);
    let reader = Local.open_file(path, &mutable()?)?;
    let snap = reader.snapshot()?;
    assert_eq!(
        reader.get(&snap, &key(7))?.ok_or(Error::Corrupt)?.version,
        expected
    );
    for plan in [None, Some("full")] {
        let mut query = Query::all(reader.schema());
        query.index = plan.map(str::to_owned);
        assert_eq!(
            reader.read(&snap, &query)?.collect::<Result<Vec<_>>>()?,
            [row(7, 95, 3)]
        );
    }
    assert_eq!(reader.accept(Batch::durable(vec![row(9, 199, 5)]))?, 6);
    assert!(reader.get(&reader.snapshot()?, &key(9))?.is_some());
    Ok(())
}

fn delete_interval(file: &Partition) -> Result<Range> {
    let range = Range {
        start: key(8),
        end: key(11),
    };
    file.delete_ranges(
        Batch::durable(vec![RangeDelete {
            range: range.clone(),
            revision: 5,
        }]),
        &RetryPolicy::Disabled,
    )?;
    Ok(range)
}

fn check_pinned_reserve(file: &Partition, opts: &CompactionOptions, epoch: u64) -> Result<()> {
    let blocked = file.rewrite(opts, true)?;
    assert_eq!(blocked.source_epoch, epoch);
    assert_eq!(blocked.input_groups, 1);
    assert_eq!(blocked.reserve_bytes, 0);
    assert!(matches!(
        file.compact(7, Policy::Manual),
        Err(Error::Backpressure)
    ));
    Ok(())
}

fn trim_tail(file: &Partition, path: &std::path::Path, retained: u64) -> Result<()> {
    let diagnostics = file.execute(Command::Analyze, Mode::ReadOnly, false)?;
    assert!(!diagnostics[1].message.contains("trimmable_bytes=0 "));
    let preview = file.execute(Command::Defragment, Mode::Administrative, true)?;
    assert!(!preview[0].message.contains("trimmable_bytes=0 "));
    assert_eq!(path.metadata()?.len(), retained);
    file.defragment(7)?;
    assert!(path.metadata()?.len() < retained);
    assert_eq!(file.force_sync()?.durable, 5);
    Ok(())
}

#[test]
fn pinned_history_survives_two_bank_moves_and_late_keys() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &mutable()?)?;
    file.negotiate(&[
        Capability::VerticalCompaction,
        Capability::WriteAmplificationLimit,
    ])?;
    assert!(analysis(&file)?.contains("fragmentation_milli=empty"));
    file.accept(Batch::durable(vec![
        row(7, 70, 1),
        row(8, 80, 1),
        row(11, 110, 1),
    ]))?;
    let old = file.snapshot()?;
    let query = Query::all(file.schema());
    let saved = file.read(&old, &query)?.collect::<Result<Vec<_>>>()?;
    let base = file.get(&old, &key(7))?.ok_or(Error::Corrupt)?.version;
    file.mutate(Batch::durable(vec![
        correction(&file, base, 2, 75)?,
        Operation::Delete {
            key: key(11),
            expected: None,
            revision: 6,
        },
    ]))?;
    let range = delete_interval(&file)?;
    let before = file.snapshot()?;
    let winner = file.get(&before, &key(7))?.ok_or(Error::Corrupt)?;
    let opts = CompactionOptions::from_toml("[compaction]\npolicy='manual'\nfields_per_pass=1")?;
    let preview = file.rewrite(&opts, true)?;
    assert!(!preview.published);
    assert_eq!(preview.source_epoch, before.generation());
    assert_eq!(preview.input_groups, 3);
    assert_eq!(preview.retained_rows, 3);
    assert_eq!(preview.reserve_bytes, 128 * 1024 * 1024);
    assert!(preview.scratch_bytes >= 384 * preview.input_rows * 3);
    let initial = path.metadata()?.len();
    file.compact_with(7, opts.strategy, &opts.budget)?;
    assert_eq!(file.status(3).map(|_| 3)?, 3);
    assert!(matches!(file.status(4), Err(Error::Conflict)));
    let current = file.snapshot()?;
    assert_eq!(current.visible_through(), 3);
    assert!(current.generation() > before.generation());
    assert_eq!(
        file.get(&current, &key(7))?.ok_or(Error::Corrupt)?.version,
        winner.version
    );
    assert_eq!(file.read(&old, &query)?.collect::<Result<Vec<_>>>()?, saved);
    assert_eq!(
        file.get(&before, &key(7))?.ok_or(Error::Corrupt)?.row,
        row(7, 75, 2)
    );
    assert!(analysis(&file)?.contains("reserve_bytes=0 "));
    check_pinned_reserve(&file, &opts, current.generation())?;
    drop(old);
    drop(before);
    let free = analysis(&file)?;
    assert!(free.contains("bank=1 "));
    assert!(!free.contains("internal_free=0 "));
    assert_eq!(
        file.mutate(Batch::durable(vec![correction(
            &file,
            winner.version,
            3,
            95
        )?]))?,
        4
    );
    let fresh = file.snapshot()?;
    let corrected = file.get(&fresh, &key(7))?.ok_or(Error::Corrupt)?;
    assert_eq!(corrected.version.commit_seq, 4);
    assert_eq!(
        file.accept(Batch::durable(vec![row(9, 99, 4), row(11, 100, 5)]))?,
        5
    );
    assert_eq!(
        file.mutation_coverage(&file.snapshot()?, &range)?.watermark,
        Some(5)
    );
    file.defragment(7)?;
    assert!(analysis(&file)?.contains("bank=0 "));
    assert_eq!(
        file.get(&current, &key(7))?.ok_or(Error::Corrupt)?.row,
        winner.row
    );
    assert_eq!(
        file.get(&fresh, &key(7))?.ok_or(Error::Corrupt)?.row,
        corrected.row
    );
    let retained = path.metadata()?.len();
    assert!(retained > initial);
    drop(current);
    drop(fresh);
    trim_tail(&file, &path, retained)?;
    drop(file);
    check_reopen(&path, corrected.version)
}

#[test]
fn append_only_keeps_duplicates_tokens_and_old_guards() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("append");
    let mut opts = options();
    opts.enable_compaction()?;
    opts.enable_compaction()?;
    let file = Local.create_file(&path, &opts)?;
    let query = Query::all(file.schema());
    file.accept(Batch::durable(vec![trade(3, 30), trade(2, 20)]))?;
    let old = file.snapshot()?;
    assert!(matches!(
        file.prepare_ordered(&old),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        file.stream_batches(&old, &query),
        Err(Error::Unsupported)
    ));
    file.accept(Batch::durable(vec![trade(2, 21)]))?;
    file.compact(7, Policy::Manual)?;
    assert_eq!(
        file.read(&old, &query)?.collect::<Result<Vec<_>>>()?,
        [trade(2, 20), trade(3, 30)]
    );
    drop(old);
    file.accept(Batch::durable(vec![trade(1, 10)]))?;
    file.compact(7, Policy::Manual)?;
    drop(file);
    let file = Local.open_file(&path, &opts)?;
    let guard = file.snapshot()?;
    assert!(matches!(file.get(&guard, &key(2)), Err(Error::Conflict)));
    let third = file.get(&guard, &key(1))?.ok_or(Error::Corrupt)?;
    assert_eq!(third.version.commit_seq, 3);
    assert_eq!(
        file.get(&guard, &key(3))?
            .ok_or(Error::Corrupt)?
            .version
            .commit_seq,
        1
    );
    let expected = [trade(1, 10), trade(2, 20), trade(2, 21), trade(3, 30)];
    for index in ["pages", "full"] {
        let mut read = query.clone();
        read.index = Some(index.to_owned());
        assert_eq!(
            file.read(&guard, &read)?.collect::<Result<Vec<_>>>()?,
            expected
        );
    }
    Ok(())
}

#[test]
fn scheduling_score_and_admission_are_observable() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Arc::new(Local.create_file(&dir.path().join("prices"), &mutable()?)?);
    assert!(file.schedule(CompactionOptions::default())?.is_none());
    let schedule = || {
        file.schedule(CompactionOptions::from_toml(
            "[compaction]\npolicy='automatic'",
        )?)?
        .ok_or(Error::Corrupt)?
        .join()
        .map_err(|_| Error::UnknownOutcome)?
    };
    file.accept(Batch::durable(vec![row(1, 1, 1)]))?;
    assert!(!schedule()?.published);
    file.accept(Batch::durable(vec![row(2, 2, 1)]))?;
    assert!(!schedule()?.published);
    file.accept(Batch::durable(vec![row(1, 3, 2)]))?;
    for limit in [
        "max_input_bytes",
        "max_scratch_bytes",
        "max_output_bytes",
        "max_amplification_milli",
    ] {
        let opts =
            CompactionOptions::from_toml(&format!("[compaction]\npolicy='manual'\n{limit}=1"))?;
        assert!(matches!(
            file.rewrite(&opts, false),
            Err(Error::Backpressure)
        ));
        assert_eq!(file.snapshot()?.generation(), 3);
    }
    let report = schedule()?;
    assert!(report.published);
    assert_eq!(report.input_rows, 3);
    assert_eq!(report.retained_rows, 2);
    assert!(report.score >= 4);
    assert_eq!(file.snapshot()?.visible_through(), 3);
    Ok(())
}

#[test]
fn incompatible_profiles_and_read_only_operations_fail_without_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let legacy = Local.create_file(&path, &options())?;
    assert!(matches!(
        legacy.compact(7, Policy::Manual),
        Err(Error::Unsupported)
    ));
    drop(legacy);
    assert!(matches!(
        Partition::maintain_file(&path, Command::Compact, false),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        Inspector::open(&path)?.execute(Command::Analyze, Mode::ReadOnly, true),
        Err(Error::Unsupported)
    ));
    let mut profile = options();
    profile.enable_compaction()?;
    assert!(matches!(
        Local.open_file(&path, &profile),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        spec().enable_compaction(),
        Err(Error::Unsupported)
    ));
    let path = dir.path().join("new");
    assert!(matches!(
        Buffered::create(&path, &profile, QueueOptions::default()),
        Err(Error::Unsupported)
    ));
    assert!(!path.exists());
    let file = Local.create_file(&path, &profile)?;
    assert!(matches!(
        file.compact(8, Policy::Manual),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(file.seal(7), Err(Error::Unsupported)));
    assert!(matches!(
        file.execute(Command::Compact, Mode::ReadOnly, true),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        file.execute(Command::Seal, Mode::Administrative, false),
        Err(Error::Unsupported)
    ));
    file.accept(Batch::durable(vec![trade(7, 100)]))?;
    drop(file);
    assert!(matches!(
        Local.open_file(&path, &options()),
        Err(Error::ContractMismatch)
    ));
    profile.storage.read_only = true;
    let file = Local.open_file(&path, &profile)?;
    assert!(matches!(
        file.compact(7, Policy::Manual),
        Err(Error::Unsupported)
    ));
    assert!(!file.rewrite(&CompactionOptions::default(), true)?.published);
    Ok(())
}
