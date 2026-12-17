use super::*;
use Phase::{Open, Sealed, Sealing};

fn create() -> Result<Disk<Sparse>> {
    let mut options = trades::options();
    options.enable_sealing()?;
    Disk::initialize(Sparse::default(), &Header::requested(&options)?.encode()?)
}

fn populated() -> Result<Disk<Sparse>> {
    let mut disk = create()?;
    disk.append(b"B", 1)?;
    disk.append(b"A", 1)?;
    Ok(disk)
}

fn finalize(disk: &mut Disk<Sparse>) -> Result<()> {
    disk.begin_seal()?;
    let prepared = disk.prepare_seal(b"AB", 2)?;
    let view = disk.prepared_view(&prepared)?;
    assert_eq!(view.phase(), Sealed);
    assert_eq!(view.frame_count(), 1);
    assert!(view.retired_view().is_none());
    let mut frames = view.frames(view.prefix())?;
    assert!(frames.sealed());
    assert_eq!(frames.next_payload()?.ok_or(Error::Corrupt)?.1, b"AB");
    assert!(frames.next_payload()?.is_none());
    disk.finish_seal(prepared, 2, [42; 32])
}

#[test]
fn each_interrupted_write_or_barrier_recovers_and_can_finish() -> Result<()> {
    // Two closing roots, one frame, manifest, two sealed roots.
    for step in 1..=14 {
        for partial in [0, 16, SLOT_BYTES, 152] {
            let mut disk = populated()?;
            disk.file.0.fail(step, partial);
            let error = finalize(&mut disk).unwrap_err();
            if (5..=8).contains(&step) {
                assert!(matches!(error, Error::Io(_)));
            } else {
                assert!(matches!(error, Error::UnknownOutcome));
            }
            for stable in [true, false] {
                let mut recovered = disk.file.reopen(stable)?;
                let persisted = |write| {
                    if stable {
                        step > write + 1
                    } else {
                        step > write || (step == write && partial >= SLOT_BYTES)
                    }
                };
                let expected = if persisted(11) {
                    Sealed
                } else if persisted(1) {
                    Sealing
                } else {
                    Open
                };
                assert_eq!(recovered.phase(), expected);
                assert_eq!(recovered.generation(), 2);
                if expected != Sealed {
                    assert_eq!(recovered.frame_count(), 2);
                    recovered.confirm_recovery()?;
                    finalize(&mut recovered)?;
                } else if let Some(retired) = recovered.retired_view() {
                    assert_eq!(retired.phase(), Sealing);
                    retired.visit(2, |_| Ok(()))?;
                }
                assert_eq!(recovered.seal_info()?, (2, [42; 32]));
            }
        }
    }
    Ok(())
}

#[test]
fn closed_phases_exclude_every_normal_write_without_side_effects() -> Result<()> {
    let mut disk = populated()?;
    assert!(matches!(disk.prepare_seal(b"AB", 2), Err(Error::Conflict)));
    assert!(matches!(disk.seal_info(), Err(Error::Unsupported)));
    let mut other = populated()?;
    assert!(matches!(
        seeded_pair()?.begin_seal(),
        Err(Error::Unsupported)
    ));
    let pin = disk.pin();
    let old = disk.prefix();
    disk.begin_seal()?;
    for phase in [Sealing, Sealed] {
        assert_eq!(disk.phase(), phase);
        let before = disk.file.0.0.written_bytes.get();
        assert!(matches!(disk.append(b"X", 1), Err(Error::Sealed)));
        assert!(matches!(
            disk.reserve(disk.epoch(), 1, 1),
            Err(Error::Sealed)
        ));
        assert!(matches!(disk.trim(), Err(Error::Sealed)));
        let prepared = other.reserve(other.epoch(), 1, 1)?.write(b"X")?;
        assert!(matches!(disk.switch(prepared), Err(Error::Sealed)));
        let prepared = other.reserve(other.epoch(), 1, 1)?.write(b"X")?;
        assert!(matches!(disk.publish(prepared), Err(Error::Sealed)));
        assert_eq!(disk.file.0.0.written_bytes.get(), before);
        if phase == Sealing {
            let prepared = disk.prepare_seal(b"AB", 2)?;
            assert!(matches!(
                other.prepared_view(&prepared),
                Err(Error::Conflict)
            ));
            assert!(matches!(
                disk.finish_seal(prepared, 3, [0; 32]),
                Err(Error::Corrupt)
            ));
            finalize(&mut disk)?;
        }
    }
    assert!(matches!(disk.begin_seal(), Err(Error::Sealed)));
    assert!(matches!(disk.prepare_seal(b"AB", 2), Err(Error::Sealed)));
    let mut frames = disk.pinned_frames(old, &pin)?;
    assert!(!frames.sealed());
    assert_eq!(frames.next_payload()?.unwrap().1, b"B");
    assert_eq!(frames.next_payload()?.unwrap().1, b"A");
    other.begin_seal()?;
    let prepared = other.prepare_seal(b"AB", 2)?;
    assert!(matches!(
        disk.finish_seal(prepared, 2, [42; 32]),
        Err(Error::Conflict)
    ));
    Ok(())
}

#[test]
fn empty_files_keep_the_initial_prefix_without_a_frame() -> Result<()> {
    let mut disk = create()?;
    let prefix = disk.prefix();
    disk.begin_seal()?;
    assert!(matches!(disk.prepare_seal(b"X", 1), Err(Error::Conflict)));
    let output = disk.prepare_seal(&[], 0)?;
    let view = disk.prepared_view(&output)?;
    assert!(view.prefix() == prefix);
    disk.finish_seal(output, 0, [0; 32])?;
    let sealed = disk.file.reopen(true)?;
    assert_eq!(sealed.seal_info()?, (0, [0; 32]));
    assert_eq!((sealed.frame_count(), sealed.epoch()), (0, 4));
    assert_eq!(sealed.file.len()?, sealed.initial.end);
    Ok(())
}

#[test]
fn check_capacity_and_live_pins_before_closing_and_renew_spare_after_crash() -> Result<()> {
    let mut disk = populated()?;
    let old = disk.pin();
    let output = disk.reserve(disk.epoch(), 2, 2)?.write(b"BA")?;
    assert!(matches!(disk.begin_seal(), Err(Error::Backpressure)));
    disk.switch(output)?;
    let mut interrupted = disk.file.reopen(true)?;
    assert!(interrupted.retired_view().is_some());
    assert_eq!(interrupted.space()?.reserve_bytes, 0);
    interrupted.confirm_recovery()?;
    finalize(&mut interrupted)?;
    assert_eq!(interrupted.file.reopen(true)?.space()?.bank, 0);
    let before = disk.file.0.0.written_bytes.get();
    assert!(matches!(disk.begin_seal(), Err(Error::Backpressure)));
    drop(old);
    disk.layout.epoch = u64::MAX - 3;
    assert!(matches!(disk.begin_seal(), Err(Error::OutOfSpace)));
    assert_eq!(disk.file.0.0.written_bytes.get(), before);
    disk.layout.epoch = u64::MAX - 4;
    finalize(&mut disk)?;
    assert_eq!(disk.file.reopen(true)?.epoch(), u64::MAX);
    Ok(())
}

#[test]
fn torn_sealed_root_and_interrupted_repair_preserve_the_last_two_epochs() -> Result<()> {
    let mut disk = populated()?;
    disk.layout.epoch = u64::MAX - 4;
    disk.file.0.fail(11, 16);
    assert!(matches!(finalize(&mut disk), Err(Error::UnknownOutcome)));
    let mut recovered = disk.file.reopen(false)?;
    assert_eq!(recovered.epoch(), u64::MAX - 2);
    recovered.confirm_recovery()?;
    recovered.file.0.fail(1, 16);
    assert!(matches!(recovered.begin_seal(), Err(Error::UnknownOutcome)));
    let mut resumed = recovered.file.reopen(false)?;
    resumed.confirm_recovery()?;
    finalize(&mut resumed)?;
    let sealed = resumed.file.reopen(true)?;
    assert_eq!(sealed.epoch(), u64::MAX);
    assert_eq!(sealed.seal_info()?, (2, [42; 32]));
    Ok(())
}

#[test]
fn single_closing_slot_must_be_mirrored_before_preparing_output() -> Result<()> {
    let mut disk = populated()?;
    // Keep the surviving closing slot even, like the injected boundary epochs.
    disk.append(b"C", 1)?;
    disk.file.0.fail(3, 0);
    assert!(matches!(disk.begin_seal(), Err(Error::UnknownOutcome)));
    let mut resumed = disk.file.reopen(true)?;
    assert_eq!(resumed.phase(), Sealing);
    assert!(matches!(
        resumed.prepare_seal(b"AB", 2),
        Err(Error::Conflict)
    ));
    resumed.confirm_recovery()?;
    resumed.layout.epoch = u64::MAX - 1;
    assert!(matches!(resumed.begin_seal(), Err(Error::OutOfSpace)));
    resumed.layout.epoch = u64::MAX - 3;
    resumed.begin_seal()?;
    assert_eq!(resumed.epoch(), u64::MAX - 2);
    Ok(())
}

#[test]
fn manifest_is_mandatory_and_bound_to_header_chain_and_ticket_prefix() -> Result<()> {
    let mut disk = populated()?;
    finalize(&mut disk)?;
    let data = &disk.file.0.0.bytes;
    let original = data.borrow().clone();
    let start = usize::try_from(STRIDE / 2).unwrap();
    for index in [0, 8, 40, 48, 80, 88, 120] {
        {
            let mut bytes = data.borrow_mut();
            let record = &mut bytes[start..start + 152];
            record[index] ^= 0x80;
            if index < 88 {
                let checksum = blake3::hash(&record[..120]);
                record[120..].copy_from_slice(checksum.as_bytes());
            }
        }
        assert!(matches!(disk.file.reopen(false), Err(Error::Corrupt)));
        data.replace(original.clone());
    }
    Ok(())
}

#[test]
fn intact_roots_must_match_profile_and_form_a_valid_transition() -> Result<()> {
    let mut disk = populated()?;
    let legacy = seeded_pair()?;
    legacy.file.0.rewrite_slot_field(0, 16, 0b010 << 61 | 2);
    assert!(matches!(legacy.file.reopen(false), Err(Error::Unsupported)));
    let file = disk.file.clone();
    let data = &file.0.0.bytes;
    let initial = data.borrow().clone();
    for offset in [0, STRIDE] {
        file.0.rewrite_slot_field(offset, 16, 0b101 << 61 | 2);
        assert!(matches!(file.reopen(false), Err(Error::Unsupported)));
        data.replace(initial.clone());
    }
    disk.begin_seal()?;
    let closing = data.borrow().clone();
    file.0.rewrite_slot_field(STRIDE, 56, 9);
    assert!(matches!(file.reopen(false), Err(Error::Corrupt)));
    data.replace(closing);
    finalize(&mut disk)?;
    let sealed = data.borrow().clone();
    for (offset, field, value) in [
        (0, 16, 0b010 << 61 | 1 << 60 | 2 << 40 | 2),
        (STRIDE, 16, 0b010 << 61 | 1 << 60 | 2 << 40 | 2),
        (STRIDE, 16, 0b011 << 61 | 1 << 60 | 2 << 40 | 2),
        (STRIDE, 56, 0),
    ] {
        file.0.rewrite_slot_field(offset, field, value);
        assert!(matches!(file.reopen(false), Err(Error::Corrupt)));
        data.replace(sealed.clone());
    }
    Ok(())
}
