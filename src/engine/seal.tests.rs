use super::*;
use crate::maintenance::{Command, CommandControl, Mode};
use crate::{
    accelerators::FileFactory,
    compaction::Control,
    engine::{Local, tests::trades},
    write::{Batch, Writer},
};

fn profile() -> Result<FileOptions> {
    let mut profile = trades::options();
    profile.enable_sealing()?;
    Ok(profile)
}

#[test]
fn drain_excludes_an_encoder_that_passed_initial_admission() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &profile()?)?;
    let row = trades::trade(2, 20);
    let initial = file.accept(Batch::durable(vec![row.clone()]))?;
    let snapshot = file.snapshot()?;
    let query = Query::all(file.schema());
    let drain = std::cell::OnceCell::new();
    let bytes = data::encode(file.schema(), std::slice::from_ref(&row))?;
    let late = file.publish(1, bytes.len(), || {
        drain.set(file.drain()?).map_err(|_| Error::Conflict)?;
        Ok(bytes)
    });
    assert!(matches!(late, Err(Error::Sealed)));
    assert!(matches!(file.force_sync(), Err(Error::Sealed)));
    assert!(matches!(
        file.accept(Batch::durable(vec![row.clone()])),
        Err(Error::Sealed)
    ));
    assert_eq!(
        file.read(&snapshot, &query)?.collect::<Result<Vec<_>>>()?,
        std::slice::from_ref(&row)
    );
    drop(drain);
    assert_eq!(file.accept(Batch::durable(vec![row]))?, initial + 1);
    file.seal(7)?;
    assert_eq!(file.verify_archive()?.through, initial + 1);
    Ok(())
}

#[test]
fn interrupted_sealing_recovers_without_reopening_admission() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for populated in [false, true] {
        let path = dir.path().join(format!("resume-{populated}"));
        let file = Local.create_file(&path, &profile()?)?;
        if populated {
            file.accept(Batch::durable(vec![trades::trade(2, 20)]))?;
        }
        let preview = file.finalize(7, true)?;
        file.state()?.persist(Disk::begin_seal)?;
        assert!(matches!(file.flush(), Err(Error::Sealed)));
        drop(file);
        assert!(matches!(
            Local.open_file(&path, &profile()?),
            Err(Error::Sealed)
        ));
        assert!(matches!(
            Partition::open_sealed(&path, &profile()?),
            Err(Error::Unsupported)
        ));
        let inspector = Inspector::open(&path)?;
        let info = inspector.execute(Command::Inspect, Mode::ReadOnly, false)?;
        assert!(info[0].message.contains("state=SEALING"));
        drop(inspector);
        assert_eq!(Partition::seal_file(&path, true)?, preview);
        let done = Partition::seal_file(&path, false)?;
        assert_eq!(
            done,
            SealReport {
                sealed: true,
                ..preview
            }
        );
        assert_eq!(Partition::open_sealed(&path, &profile()?)?.report(), done);
    }
    Ok(())
}

#[test]
fn rejected_owners_and_failed_preflight_leave_the_prefix_open() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &profile()?)?;
    assert!(matches!(file.seal(8), Err(Error::ContractMismatch)));
    assert!(matches!(file.verify_archive(), Err(Error::Unsupported)));
    let job = file.rewrite.lock().unwrap();
    assert!(matches!(file.seal(7), Err(Error::Conflict)));
    drop(job);
    file.accept(Batch::durable(vec![trades::trade(2, 20)]))?;
    let first = file.snapshot()?;
    file.compact(7, crate::compaction::Policy::Manual)?;
    assert!(matches!(file.seal(7), Err(Error::Backpressure)));
    drop(first);
    file.accept(Batch::durable(vec![trades::trade(3, 30)]))?;
    file.shutdown()?;
    assert!(matches!(file.seal(7), Err(Error::StaleOwner)));
    drop(file);
    let mut spec = profile()?;
    spec.storage.read_only = true;
    let read = Local.open_file(&path, &spec)?;
    assert!(matches!(read.seal(7), Err(Error::Unsupported)));
    assert_eq!(read.finalize(7, true)?.visible_rows, 2);
    assert!(matches!(
        SealedFile::verified(read),
        Err(Error::Unsupported)
    ));
    let owner = Local.open_file(&path, &profile()?)?;
    owner.state()?.access = Access::Failed;
    assert!(matches!(owner.seal(7), Err(Error::UnknownOutcome)));
    assert!(matches!(
        SealedFile::verified(owner),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn invalid_source_is_never_certified() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("corrupt");
    let file = Local.create_file(&path, &profile()?)?;
    file.publish(1, 5, || Ok(b"wrong".to_vec()))?;
    assert!(matches!(file.seal(7), Err(Error::Corrupt)));
    let state = file.state()?;
    assert!(!state.draining);
    assert_eq!(state.disk.phase(), Phase::Open);
    drop(state);
    drop(file);
    assert!(matches!(
        Partition::seal_file(&path, false),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn administrative_seals_validate_bad_headers_counts_and_missing_files() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("absent");
    assert!(matches!(
        Partition::open_sealed(&path, &profile()?),
        Err(Error::Io(_))
    ));
    assert!(matches!(
        Partition::seal_file(&path, false),
        Err(Error::Io(_))
    ));
    assert!(!path.exists());
    drop(Disk::create(&path, b"invalid")?);
    assert!(Partition::seal_file(&path, true).is_err());
    let path = dir.path().join("counts");
    let file = Local.create_file(&path, &profile()?)?;
    let frames = data::encode(file.schema(), &[trades::trade(2, 20)])?;
    file.state()?.disk.append(&frames, data::MAX_CELLS)?;
    drop(file);
    assert!(matches!(
        Partition::seal_file(&path, false),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn sealed_snapshots_share_exactly_one_verified_index() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("verified");
    let file = Local.create_file(&path, &profile()?)?;
    file.accept(Batch::durable(vec![trades::trade(9, 90)]))?;
    let old = file.snapshot()?;
    let other = file.snapshot()?;
    assert!(!std::sync::Arc::ptr_eq(&old.cache, &other.cache));
    file.seal(7)?;
    let sealed = file.snapshot()?;
    assert!(!std::sync::Arc::ptr_eq(&old.cache, &sealed.cache));
    drop(file);
    let reopened = Partition::open_sealed(&path, &profile()?)?;
    let first = reopened.snapshot()?;
    let second = reopened.snapshot()?;
    assert!(first.cache.index.get().is_some());
    assert!(std::sync::Arc::ptr_eq(&first.cache, &second.cache));
    Ok(())
}

#[test]
fn poisoning_an_owner_fails_closed_across_archive_operations() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("owner"), &profile()?)?;
    let snapshot = file.snapshot()?;
    let output = archive::build(&file, &snapshot)?;
    let drain = file.drain()?;
    std::thread::scope(|scope| {
        let thread = scope.spawn(|| {
            let _guard = file.state.lock().unwrap();
            panic!("simulated owner failure");
        });
        assert!(thread.join().is_err());
    });
    drop(drain);
    assert!(matches!(
        file.publish_archive(&snapshot, output, false, None),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(file.drain(), Err(Error::UnknownOutcome)));
    assert!(matches!(file.verify_archive(), Err(Error::UnknownOutcome)));
    assert!(matches!(file.seal(7), Err(Error::UnknownOutcome)));
    assert!(matches!(
        SealedFile::verified(file),
        Err(Error::UnknownOutcome)
    ));
    Ok(())
}

#[test]
fn a_stale_or_oversized_candidate_does_not_close_admission() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &profile()?)?;
    file.accept(Batch::durable(vec![trades::trade(7, 70)]))?;
    let snap = file.snapshot()?;
    let mut oversized = archive::build(&file, &snap)?;
    oversized.rows = data::MAX_CELLS + 1;
    assert!(matches!(
        file.publish_archive(&snap, oversized, true, None),
        Err(Error::Backpressure)
    ));
    let stale = archive::build(&file, &snap)?;
    file.accept(Batch::durable(vec![trades::trade(4, 50)]))?;
    assert!(matches!(
        file.publish_archive(&snap, stale, true, None),
        Err(Error::Conflict)
    ));
    file.flush()
}

#[test]
fn invalid_candidates_are_never_published_and_can_be_rebuilt() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for fault in ["page", "digest", "tokens"] {
        let path = dir.path().join(fault);
        let file = Local.create_file(&path, &profile()?)?;
        file.accept(Batch::durable(vec![
            trades::trade(7, 70),
            trades::trade(4, 40),
        ]))?;
        let snap = file.snapshot()?;
        let mut output = archive::build(&file, &snap)?;
        match fault {
            "page" => *output.payload.last_mut().unwrap() ^= 1,
            "digest" => output.digest[0] ^= 1,
            // A valid permutation with the wrong source token for both keys.
            _ => output.payload[8..32].rotate_left(12),
        }
        let drain = file.drain()?;
        assert!(matches!(
            file.publish_archive(&snap, output, false, None),
            Err(Error::Corrupt)
        ));
        drop(drain);
        assert!(matches!(file.flush(), Err(Error::Sealed)));
        assert_eq!(file.state()?.disk.phase(), Phase::Sealing);
        drop(file);
        assert_eq!(Partition::seal_file(&path, false)?.visible_rows, 2);
    }
    Ok(())
}
