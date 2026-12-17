use super::*;
use crate::{
    engine::{Header as Descriptor, tests::trades},
    storage::File,
};
use std::{path::Path, sync::atomic::Ordering};

const KEY: Hash = [27; 32];

fn create(path: &Path) -> Result<Disk> {
    let mut options = trades::options();
    options.enable_sealing()?;
    let mut disk = Disk::create(path, &Descriptor::requested(&options)?.encode()?)?;
    disk.append(b"A", 1)?;
    Ok(disk)
}

fn finish(disk: &mut Disk) -> Result<()> {
    disk.begin_seal()?;
    let prepared = disk.prepare_seal(b"A", 1)?;
    disk.finish_seal(prepared, 1, [1; 32])
}

fn current(disk: &Disk) -> Result<Record> {
    disk.saved()?.ok_or(Error::Corrupt)
}

#[test]
fn alternate_and_shorten_without_reclaiming_the_other_slot() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("rotate");
    let disk = create(&path)?;
    assert!(disk.saved()?.is_none());
    disk.check_saved_tail()?;
    let first = disk.write_saved(KEY, 1, false, b"first")?;
    assert_eq!(first.written, 2 * HEADER_BYTES + 5);
    assert_eq!(
        disk.file.len()?,
        disk.saved_offset(0) + HEADER_BYTES as u64 + 5
    );
    let second = disk.write_saved(KEY, 1, false, b"first")?;
    assert_ne!(first.digest, second.digest);
    let end = disk.file.len()?;
    let mut last = second;
    for data in [b"X", b"Y", b"Z", b"B"] {
        assert_eq!(current(&disk)?.digest, last.digest);
        last = disk.write_saved(KEY, 1, false, data)?;
        assert_eq!(disk.file.len()?, end);
    }
    drop(disk);
    let disk = Disk::open(&path, false)?;
    let found = current(&disk)?;
    assert_eq!(found.payload, b"B");
    assert_eq!(found.digest, last.digest);
    assert_eq!(found.key, KEY);
    assert_eq!(found.through, 1);
    assert!(!found.seal);
    Ok(())
}

#[test]
fn interrupted_publications_keep_the_previous_slot_recoverable() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for step in 1..=5 {
        let path = dir.path().join(format!("fail-{step}"));
        let disk = create(&path)?;
        let old = disk.write_saved(KEY, 1, false, b"old")?;
        disk.file.fail_step.store(step, Ordering::Relaxed);
        assert!(matches!(
            disk.write_saved(KEY, 1, false, b"candidate"),
            Err(Error::UnknownOutcome)
        ));
        assert!(matches!(disk.check_writer(), Err(Error::UnknownOutcome)));
        drop(disk);
        let disk = Disk::open(&path, false)?;
        assert_eq!(disk.generation(), 1);
        if step == 5 {
            assert_eq!(current(&disk)?.payload, b"candidate");
            disk.file.trim_tail(disk.file.len()? - 1)?;
        }
        assert_eq!(current(&disk)?.digest, old.digest);
        disk.write_saved(KEY, 1, false, b"retry")?;
        assert_eq!(current(&disk)?.payload, b"retry");
    }
    Ok(())
}

#[test]
fn repeated_seal_attempts_protect_the_visible_slot_until_sealed() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("pending");
    let disk = create(&path)?;
    let old = disk.write_saved(KEY, 1, false, b"active")?;
    let first = disk.write_saved(KEY, 1, true, b"pending")?;
    let second = disk.write_saved(KEY, 1, true, b"pending")?;
    assert_ne!(first.digest, second.digest);
    assert_eq!(current(&disk)?.digest, old.digest);
    disk.file.fail_step.store(4, Ordering::Relaxed);
    assert!(matches!(
        disk.write_saved(KEY, 1, true, b"next"),
        Err(Error::UnknownOutcome)
    ));
    drop(disk);
    let disk = Disk::open(&path, false)?;
    assert_eq!(current(&disk)?.digest, old.digest);
    disk.write_saved(KEY, 1, true, b"next")?;
    disk.file.fail_step.store(2, Ordering::Relaxed);
    assert!(matches!(
        disk.write_saved(KEY, 1, true, b"other"),
        Err(Error::UnknownOutcome)
    ));
    drop(disk);
    let mut disk = Disk::open(&path, false)?;
    assert_eq!(current(&disk)?.digest, old.digest);
    let latest = disk.write_saved(KEY, 1, true, b"published")?;
    disk.begin_seal()?;
    assert_eq!(current(&disk)?.digest, old.digest);
    assert!(matches!(
        disk.write_saved(KEY, 1, false, b"x"),
        Err(Error::Sealed)
    ));
    finish(&mut disk)?;
    disk.discard_pending()?;
    assert_eq!(current(&disk)?.digest, latest.digest);
    assert!(current(&disk)?.seal);
    assert!(matches!(
        disk.write_saved(KEY, 1, true, b"x"),
        Err(Error::Sealed)
    ));
    Ok(())
}

#[test]
fn ordinary_seal_never_activates_a_previous_attempt() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for closing in [false, true] {
        let path = dir.path().join(format!("resume-{closing}"));
        let mut disk = create(&path)?;
        let old = disk.write_saved(KEY, 1, false, b"visible")?;
        disk.write_saved(KEY, 1, true, b"pending")?;
        if closing {
            disk.begin_seal()?;
        }
        drop(disk);
        let mut disk = Disk::open(&path, false)?;
        disk.discard_pending()?;
        disk.discard_pending()?;
        disk.check_saved_tail()?;
        let header = disk.saved_tail()?.slots[1].unwrap().header;
        assert_eq!(header.digest, [0; 32]);
        assert_eq!(header.length.get(), 7);
        disk.write_saved(KEY, 1, true, b"retry")?;
        disk.discard_pending()?;
        finish(&mut disk)?;
        assert_eq!(current(&disk)?.digest, old.digest);
    }
    Ok(())
}

#[test]
fn discard_failure_requires_recovery_before_reuse() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for step in 1..=2 {
        let path = dir.path().join(format!("discard-{step}"));
        let disk = create(&path)?;
        disk.write_saved(KEY, 1, true, b"pending")?;
        disk.file.fail_step.store(step, Ordering::Relaxed);
        assert!(matches!(disk.discard_pending(), Err(Error::UnknownOutcome)));
        assert!(matches!(disk.check_writer(), Err(Error::UnknownOutcome)));
        drop(disk);
        let mut disk = Disk::open(&path, false)?;
        disk.discard_pending()?;
        finish(&mut disk)?;
        assert!(disk.saved()?.is_none());
    }
    Ok(())
}

#[test]
fn foreign_tails_and_unaccounted_suffixes_are_preserved() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for n in 0..=3 {
        let disk = create(&dir.path().join(n.to_string()))?;
        let offset = match n {
            0 | 1 => disk.saved_offset(0),
            _ => {
                for _ in 1..n {
                    disk.write_saved(KEY, 1, false, b"short")?;
                }
                disk.file.len()?
            }
        };
        let mut foreign = [0xAB; HEADER_BYTES];
        foreign[..8].copy_from_slice(b"MPP1SORT");
        let bytes = if n == 1 { &foreign[..3] } else { &foreign };
        disk.file.write_at(offset, bytes)?;
        assert!(matches!(disk.check_saved_tail(), Err(Error::Unsupported)));
        assert!(matches!(
            disk.write_saved(KEY, 1, false, b"longer"),
            Err(Error::Unsupported)
        ));
        disk.discard_pending()?;
        let mut actual = vec![0; bytes.len()];
        read(disk.file.as_ref(), offset, &mut actual)?;
        assert_eq!(actual, bytes);
        assert_eq!(disk.file.len()?, offset + bytes.len() as u64);
    }
    Ok(())
}

#[test]
fn corrupt_lengths_metadata_and_payload_fall_back_to_the_backup() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let disk = create(&dir.path().join("corruption"))?;
    let old = disk.write_saved(KEY, 1, false, b"previous")?;
    let new = disk.write_saved(KEY, 1, false, b"current")?;
    let offset = disk.saved_offset(1);
    let mut original = [0; HEADER_BYTES + 7];
    read(disk.file.as_ref(), offset, &mut original)?;
    for index in [0, 4, 8, 40, 48, 56, 88, 96, 104, 112, HEADER_BYTES] {
        let mut damaged = original;
        damaged[index] ^= 0x80;
        disk.file.write_at(offset, &damaged)?;
        assert_eq!(current(&disk)?.digest, old.digest);
    }
    disk.file.write_at(offset, &original)?;
    assert_eq!(current(&disk)?.digest, new.digest);
    let mut header = disk.saved_tail()?.slots[1].unwrap().header;
    header.extent = u64::MAX.into();
    disk.file.write_at(offset, header.as_bytes())?;
    assert!(matches!(disk.check_saved_tail(), Err(Error::Unsupported)));
    assert_eq!(current(&disk)?.digest, old.digest);
    Ok(())
}

#[test]
fn reject_incompatible_profiles_stale_publication_and_serial_wrap() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let basic = Disk::create(&dir.path().join("plain"), b"legacy")?;
    assert!(matches!(basic.check_saved_tail(), Err(Error::Unsupported)));
    let disk = create(&dir.path().join("limit"))?;
    assert!(matches!(
        disk.write_saved(KEY, 0, false, b"stale"),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        disk.write_saved(KEY, 1, false, &vec![0; LIMIT + 1]),
        Err(Error::Unsupported)
    ));
    disk.write_saved(KEY, 1, false, b"state")?;
    let mut header = disk.saved_tail()?.slots[0].unwrap().header;
    header.serial = u64::MAX.into();
    header.digest = header.checksum(b"state");
    disk.file
        .write_at(disk.saved_offset(0), header.as_bytes())?;
    assert!(matches!(
        disk.write_saved(KEY, 1, false, b"next"),
        Err(Error::OutOfSpace)
    ));
    assert_eq!(current(&disk)?.digest, header.digest);
    Ok(())
}

#[test]
fn incomplete_digest_never_hides_the_committed_record() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("torn");
    let disk = create(&path)?;
    let previous = disk.write_saved(KEY, 1, false, b"old")?;
    disk.write_saved(KEY, 1, false, b"new")?;
    let slot = disk.saved_tail()?.slots[1].ok_or(Error::Corrupt)?;
    let offset = disk.saved_offset(1);
    let mut temporary = slot.header;
    temporary.digest.fill(0);
    for end in [1, BODY, BODY + 1, HEADER_BYTES - 1] {
        disk.file.write_at(offset, temporary.as_bytes())?;
        disk.file.write_at(offset, &slot.header.as_bytes()[..end])?;
        assert_eq!(current(&disk)?.digest, previous.digest);
    }
    drop(disk);
    assert_eq!(current(&Disk::open(&path, false)?)?.digest, previous.digest);
    Ok(())
}

#[test]
fn failed_refresh_fences_progress_and_regular_seal_skips_the_candidate() -> Result<()> {
    use crate::{
        accelerators::FileFactory,
        concurrency::Snapshots,
        engine::{Local, Partition, ViewCatalog},
        materialization::{Materializer, Policy},
        write::{Batch, Writer},
    };
    let dir = tempfile::tempdir()?;
    let mut opts = trades::options();
    opts.enable_sealing()?;
    for step in [5, 6] {
        let path = dir.path().join(step.to_string());
        let file = Local.create_file(&path, &opts)?;
        file.accept(Batch::durable(vec![trades::trade(2, 20)]))?;
        let views = ViewCatalog::from_toml(
            &file,
            "generation=1\n[views.g]\nselect=['sum(price_ticks)']\ngroup_by=['trade_id']",
        )?;
        views
            .materialized("g", &file, Policy::OnCompaction, &[])?
            .refresh("g", 1)?;
        file.accept(Batch::durable(vec![trades::trade(3, 30)]))?;
        {
            let guard = file.snapshot()?;
            let saved = views.materialized("g", &file, Policy::OnSeal, &[])?;
            file.state()?
                .disk
                .file
                .fail_step
                .store(step, Ordering::Relaxed);
            assert!(saved.refresh("g", 2).is_err());
            assert!(matches!(saved.progress("g"), Err(Error::UnknownOutcome)));
            assert!(matches!(saved.read(&guard), Err(Error::UnknownOutcome)));
        }
        drop(file);
        assert!(Partition::seal_file(&path, false)?.sealed);
        let reopened = Partition::open_sealed(&path, &opts)?;
        let file = reopened.partition();
        assert_eq!(
            views
                .materialized("g", file, Policy::OnSeal, &[])?
                .progress("g")?,
            0
        );
        let old = views.materialized("g", file, Policy::OnCompaction, &[])?;
        assert_eq!(old.progress("g")?, 1);
        assert_eq!(old.read(&reopened.snapshot()?)?.rows.len(), 2);
    }
    Ok(())
}
