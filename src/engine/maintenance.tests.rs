use super::*;
use crate::{
    accelerators::{FileFactory, FileOptions},
    engine::{Access, Local, tests::trades},
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::io::{Read, Seek, SeekFrom, Write};

fn profile() -> Result<FileOptions> {
    let mut profile = trades::options();
    profile.enable_compaction()?;
    Ok(profile)
}

fn prepare(file: &Partition) -> Result<(u64, disk::Prepared<disk::LocalFile>)> {
    let snap = file.snapshot()?;
    let epoch = snap.generation();
    let options = CompactionOptions::default();
    let output = pack::build(file, &snap, options.strategy, &options.budget)?;
    let reservation = file
        .state()?
        .disk
        .reserve(epoch, output.payload.len(), output.rows)?;
    Ok((epoch, reservation.write(&output.payload)?))
}

#[test]
fn stale_or_fenced_output_cannot_erase_a_later_commit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for lost_response in [false, true] {
        let path = dir.path().join(format!("owner-{lost_response}"));
        let file = Local.create_file(&path, &profile()?)?;
        let initial = trades::trade(2, 20);
        file.accept(Batch::durable(vec![initial.clone()]))?;
        let previous = file.snapshot()?;
        let (epoch, replacement) = prepare(&file)?;
        let later = trades::trade(3, 30);
        if lost_response {
            let frame = data::encode(file.schema(), std::slice::from_ref(&later))?;
            let result = file.state()?.persist(|disk| {
                disk.append(&frame, 1)?;
                Err(Error::UnknownOutcome)
            });
            assert!(matches!(result, Err(Error::UnknownOutcome)));
            // Even a comparison made against the latest known epoch cannot
            // bypass an owner fence after a lost publication response.
            let latest = file.state()?.disk.epoch();
            assert!(matches!(
                file.install(latest, replacement),
                Err(Error::UnknownOutcome)
            ));
            assert!(matches!(file.trim(), Err(Error::UnknownOutcome)));
        } else {
            file.accept(Batch::durable(vec![later.clone()]))?;
            assert!(matches!(
                file.install(epoch, replacement),
                Err(Error::Conflict)
            ));
        }
        let query = Query::all(file.schema());
        assert_eq!(
            file.read(&previous, &query)?.collect::<Result<Vec<_>>>()?,
            std::slice::from_ref(&initial)
        );
        drop(file);
        let reopened = Local.open_file(&path, &profile()?)?;
        assert_eq!(
            reopened
                .read(&reopened.snapshot()?, &query)?
                .collect::<Result<Vec<_>>>()?,
            [initial, later]
        );
    }
    Ok(())
}

#[test]
fn shutdown_and_conflicting_jobs_block_the_switch() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &profile()?)?;
    let opts = CompactionOptions::default();
    let job = file.rewrite.lock().map_err(|_| Error::UnknownOutcome)?;
    assert!(matches!(file.rewrite(&opts, false), Err(Error::Conflict)));
    drop(job);
    assert!(!file.rewrite(&opts, false)?.published);
    file.accept(Batch::durable(vec![trades::trade(1, 10)]))?;
    let (epoch, replacement) = prepare(&file)?;
    file.shutdown()?;
    assert!(matches!(
        file.install(epoch, replacement),
        Err(Error::StaleOwner)
    ));
    assert!(matches!(file.rewrite(&opts, false), Err(Error::StaleOwner)));
    assert!(matches!(file.state()?.access, Access::Closed));
    Ok(())
}

#[test]
fn compactable_capacity_accounts_for_existing_origins_once() -> Result<()> {
    let limit = data::MAX_BYTES;
    let full = Usage {
        rows: 100,
        bytes: limit,
    };
    bound(full, 1, 100)?;
    assert!(matches!(bound(full, 1, 99), Err(Error::Backpressure)));
    assert!(matches!(bound(full, 1, 101), Err(Error::Corrupt)));
    let last = Usage {
        rows: 100,
        bytes: limit - 100 * 13 - 20,
    };
    bound(last, 1, 0)?;
    assert!(matches!(
        bound(
            Usage {
                bytes: last.bytes + 1,
                ..last
            },
            1,
            0
        ),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        bound(last, data::MAX_CELLS, 0),
        Err(Error::Backpressure)
    ));
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &profile()?)?;
    assert!(matches!(
        file.state()?.admit(2, data::MAX_CELLS, 0),
        Err(Error::Backpressure)
    ));
    Ok(())
}

#[test]
fn scheduling_settings_are_strict_and_bounded() -> Result<()> {
    let manual = CompactionOptions::from_toml("[compaction]\npolicy='manual'")?;
    assert!(matches!(manual.policy, Policy::Manual));
    let valid = "[compaction]\npolicy='automatic'\n";
    for bad in ["", "[", "compaction=2", "[compaction]\npolicy='auto'"] {
        assert!(matches!(
            CompactionOptions::from_toml(bad),
            Err(Error::InvalidSchema)
        ));
    }
    for bad in [
        "fields_per_pass=0",
        "max_scratch_bytes=-1",
        "max_output_bytes=false",
        "max_input_bytes=0",
        "max_amplification_milli=4294967296",
    ] {
        assert!(matches!(
            CompactionOptions::from_toml(&format!("{valid}{bad}")),
            Err(Error::InvalidSchema)
        ));
    }
    for bad in ["typo=true", "[other]"] {
        assert!(matches!(
            CompactionOptions::from_toml(&format!("{valid}{bad}")),
            Err(Error::Unsupported)
        ));
    }
    assert!(matches!(
        CompactionOptions::from_toml(&" ".repeat(crate::config::MAX_CONFIG_BYTES + 1)),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn administrative_operations_respect_handles_and_partition_ids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let other = Arc::new(Local.create_file(&path, &trades::options())?);
    assert!(matches!(
        other.schedule(CompactionOptions::default()),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        other.rewrite(&CompactionOptions::default(), true),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        other.execute(Command::Analyze, Mode::ReadOnly, false),
        Err(Error::Unsupported)
    ));
    drop(other);
    let path = dir.path().join("mutable");
    let file = Arc::new(Local.create_file(&path, &profile()?)?);
    let options = CompactionOptions::default();
    assert!(matches!(
        file.compact_with(9, options.strategy, &options.budget),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(file.defragment(9), Err(Error::ContractMismatch)));
    let report = file.execute(Command::Optimize, Mode::Administrative, true)?;
    assert!(report[0].message.contains("amplification_milli=0"));
    file.shutdown()?;
    assert!(matches!(file.schedule(options), Err(Error::StaleOwner)));
    assert!(matches!(
        file.execute(Command::Optimize, Mode::Administrative, false),
        Err(Error::StaleOwner)
    ));
    drop(file);
    let report = Partition::maintain_file(&path, Command::Analyze, false)?;
    assert!(report[0].message.contains("fragmentation_milli=empty"));
    Ok(())
}

#[test]
fn administrative_rewrite_rejects_malformed_frames_before_publishing() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for case in ["header", "tag", "page", "extra"] {
        let path = dir.path().join(case);
        if case == "header" {
            drop(Disk::create(&path, b"broken header")?);
        } else {
            let file = Local.create_file(&path, &profile()?)?;
            let mut payload = data::encode(file.schema(), &[trades::trade(2, 10)])?;
            if case == "page" {
                *payload.last_mut().ok_or(Error::Corrupt)? ^= 1;
            } else if case == "tag" {
                payload[0] = 0;
            } else {
                payload = crate::engine::checkpoint::encode(&[(1, 0)], &payload)?;
            }
            file.publish(1, payload.len(), || Ok(payload))?;
            assert!(matches!(file.defragment(7), Err(Error::Corrupt)));
            assert!(matches!(
                file.compact(7, Policy::Manual),
                Err(Error::Corrupt)
            ));
            assert!(matches!(file.snapshot()?.generation(), 1));
            drop(file);
            let inspector = Inspector::open(&path)?;
            assert!(matches!(
                inspector.execute(Command::Check, Mode::ReadOnly, false),
                Err(Error::Corrupt)
            ));
        }
        let initial = std::fs::read(&path)?;
        assert!(Partition::maintain_file(&path, Command::Compact, false).is_err());
        assert_eq!(std::fs::read(&path)?, initial);
    }
    Ok(())
}

#[test]
fn inconsistent_root_counts_and_truncated_files_fail_analysis() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("wrong-count");
    let file = Local.create_file(&path, &profile()?)?;
    let payload = data::encode(file.schema(), &[trades::trade(7, 90)])?;
    file.state()?.disk.append(&payload, data::MAX_CELLS)?;
    drop(file);
    let reader = Inspector::open(&path)?;
    assert!(matches!(
        reader.execute(Command::Analyze, Mode::ReadOnly, false),
        Err(Error::Corrupt)
    ));
    drop(reader);
    assert!(matches!(
        Partition::maintain_file(&path, Command::Compact, false),
        Err(Error::Corrupt)
    ));
    let path = dir.path().join("truncated");
    let file = Local.create_file(&path, &profile()?)?;
    file.accept(Batch::durable(vec![trades::trade(7, 90)]))?;
    std::fs::OpenOptions::new()
        .write(true)
        .open(&path)?
        .set_len(0)?;
    assert!(matches!(
        file.execute(Command::Analyze, Mode::ReadOnly, false),
        Err(Error::Corrupt)
    ));
    assert!(matches!(
        file.compact(7, Policy::Manual),
        Err(Error::Corrupt)
    ));
    assert!(matches!(file.trim(), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn poisoned_owner_rejects_all_phases_including_analyze() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("poisoned");
    let file = Arc::new(Local.create_file(&path, &profile()?)?);
    file.accept(Batch::durable(vec![trades::trade(2, 20)]))?;
    let (epoch, replacement) = prepare(&file)?;
    thread::scope(|scope| {
        let owner = scope.spawn(|| {
            let _guard = file.state.lock().unwrap();
            panic!("simulated owner failure");
        });
        assert!(owner.join().is_err());
    });
    for result in [
        file.schedule(CompactionOptions::default()).map(drop),
        file.rewrite(&CompactionOptions::default(), true).map(drop),
        file.execute(Command::Analyze, Mode::ReadOnly, false)
            .map(drop),
        file.install(epoch, replacement),
        file.trim().map(drop),
    ] {
        assert!(matches!(result, Err(Error::UnknownOutcome)));
    }
    drop(file);
    let reopened = Local.open_file(&path, &profile()?)?;
    assert_eq!(reopened.snapshot()?.generation(), 1);
    Ok(())
}

#[test]
fn failed_mirror_keeps_both_old_and_new_guards_readable() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("mirror");
    let file = Local.create_file(&path, &profile()?)?;
    let rows = [trades::trade(2, 20), trades::trade(3, 30)];
    for row in &rows {
        file.accept(Batch::durable(vec![row.clone()]))?;
    }
    let old = file.snapshot()?;
    let end = path.metadata()?.len();
    let (_, replacement) = prepare(&file)?;
    let result = file.state()?.persist(|disk| {
        disk.switch(replacement)?;
        Err(Error::UnknownOutcome)
    });
    assert!(matches!(result, Err(Error::UnknownOutcome)));
    let new = file.snapshot()?;
    assert_eq!(new.generation(), old.generation() + 1);
    assert_eq!(new.visible_through(), old.visible_through());
    let query = Query::all(file.schema());
    for guard in [&old, &new] {
        assert_eq!(file.read(guard, &query)?.collect::<Result<Vec<_>>>()?, rows);
    }
    assert!(matches!(
        file.compact(7, Policy::Manual),
        Err(Error::UnknownOutcome)
    ));
    drop(file);
    let reopened = Local.open_file(&path, &profile()?)?;
    assert_eq!(
        reopened
            .read(&reopened.snapshot()?, &query)?
            .collect::<Result<Vec<_>>>()?,
        rows
    );
    drop(reopened);
    let inspect = || Inspector::open(&path)?.execute(Command::Check, Mode::ReadOnly, false);
    inspect()?;
    // Corrupt only the retired bank while it is still a recovery target.
    let mut raw = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)?;
    let mut byte = [0];
    raw.seek(SeekFrom::Start(end - 1))?;
    raw.read_exact(&mut byte)?;
    raw.seek(SeekFrom::Start(end - 1))?;
    raw.write_all(&[byte[0] ^ 1])?;
    assert!(matches!(inspect(), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn administrative_rewrite_requires_the_table_owner_for_managed_ttl() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for managed in [false, true] {
        let path = dir.path().join(format!("managed-{managed}"));
        let mut options = profile()?;
        if managed {
            options.enable_table_ttl()?;
            options.enable_table_ttl()?;
        } else {
            options.enable_ttl()?;
            options.enable_ttl()?;
        }
        let file = Local.create_file(&path, &options)?;
        let row = trades::trade(2, 20);
        file.accept(Batch::durable(vec![row.clone()]))?;
        drop(file);
        let outcome = Partition::maintain_file(&path, Command::Compact, false);
        if managed {
            assert!(matches!(outcome, Err(Error::Conflict)));
        } else {
            assert_eq!(outcome?.len(), 2);
        }
        let reopened = Local.open_file(&path, &options)?;
        let query = Query::all(reopened.schema());
        assert_eq!(
            reopened
                .read(&reopened.snapshot()?, &query)?
                .collect::<Result<Vec<_>>>()?,
            [row]
        );
    }
    Ok(())
}

#[test]
fn rejected_ttl_profiles_leave_the_original_file_contract_usable() -> Result<()> {
    let mut sealed = trades::options();
    sealed.enable_sealing()?;
    assert!(matches!(sealed.enable_ttl(), Err(Error::Unsupported)));
    assert!(matches!(sealed.enable_table_ttl(), Err(Error::Unsupported)));
    let header = Header::requested(&sealed)?;
    assert!(header.sealable());
    assert!(!header.ttl());

    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("legacy"), &profile()?)?;
    let state = file.state()?;
    assert!(matches!(
        state.disk.reserve_ttl(state.disk.epoch(), 64, 1, true),
        Err(Error::Unsupported)
    ));
    Ok(())
}
