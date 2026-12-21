use super::super::{roots::BANK_BYTES, *};
use super::Fake;
use crate::engine::{Header, tests::trades};

fn ttl_disk() -> Result<Disk<Sparse>> {
    let mut options = trades::options();
    options.enable_ttl()?;
    Disk::initialize(Sparse::default(), &Header::requested(&options)?.encode()?)
}

#[test]
fn ttl_empty_root_reopens_appends_and_rewrites_without_advancing_commit() -> Result<()> {
    let mut disk = ttl_disk()?;
    let candidate = disk.reserve_ttl(disk.epoch(), 1, 0, true)?.write(b"J")?;
    disk.publish(candidate)?;
    let mut disk = disk.file.reopen(true)?;
    assert_eq!(
        (disk.generation(), disk.frame_count(), disk.usage()?.rows),
        (1, 1, 0)
    );
    assert_eq!(disk.checkpoint_rows(), 0);
    disk.append(b"A", 1)?;
    let mut disk = disk.file.reopen(true)?;
    assert_eq!(
        (disk.generation(), disk.frame_count(), disk.usage()?.rows),
        (2, 2, 1)
    );
    let candidate = disk.reserve_ttl(disk.epoch(), 1, 0, false)?.write(b"K")?;
    disk.publish(candidate)?;
    let mut disk = disk.file.reopen(true)?;
    assert_eq!(
        (disk.generation(), disk.frame_count(), disk.usage()?.rows),
        (2, 1, 0)
    );
    disk.append(b"B", 1)?;
    let disk = disk.file.reopen(true)?;
    assert_eq!((disk.generation(), disk.usage()?.rows), (3, 1));
    Ok(())
}

#[test]
fn ttl_first_logical_empty_commit_survives_each_publication_fault() -> Result<()> {
    for step in 1..=8 {
        for partial in [0, 16, SLOT_BYTES] {
            let mut disk = ttl_disk()?;
            disk.file.0.fail(step, partial);
            let result = disk
                .reserve_ttl(disk.epoch(), 1, 0, true)?
                .write(b"J")
                .and_then(|prepared| disk.publish(prepared));
            assert!(result.is_err());
            for stable in [true, false] {
                let recovered = disk.file.reopen(stable)?;
                assert!(recovered.generation() <= 1);
                assert_eq!(recovered.usage()?.rows, 0);
                assert_eq!(recovered.frame_count(), recovered.generation());
            }
        }
    }
    Ok(())
}

#[path = "seal.tests.rs"]
mod seal;

// Keep a sparse bank offset in Fake without cloning hundreds of MiB for
// each crash image. The lower bank fixture and headers fit below 128 KiB.
#[derive(Default, Clone)]
struct Sparse(Fake);
const GAP: u64 = BANK_BYTES - 128 * 1024;

fn address(offset: u64) -> u64 {
    if offset >= BANK_BYTES {
        offset - GAP
    } else {
        offset
    }
}

impl File for Sparse {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> Result<usize> {
        self.0.read_at(address(offset), buffer)
    }

    fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        self.0.write_at(address(offset), bytes)
    }

    fn set_len(&self, length: u64) -> Result<()> {
        self.0.set_len(address(length))
    }

    fn sync_data(&self) -> Result<()> {
        self.0.sync_data()
    }

    fn sync_all(&self) -> Result<()> {
        self.0.sync_all()
    }
}

impl Backend for Sparse {
    fn len(&self) -> Result<u64> {
        let length = self.0.len()?;
        Ok(if length >= 128 * 1024 {
            length + GAP
        } else {
            length
        })
    }

    fn sync_parent(&self) -> Result<()> {
        self.0.sync_parent()
    }

    fn trim_tail(&self, length: u64) -> Result<()> {
        self.0.trim_tail(address(length))
    }
}

impl Sparse {
    fn reopen(&self, stable: bool) -> Result<Disk<Self>> {
        let image = Self::default();
        let data = &self.0.0;
        let bytes = if stable { &data.stable } else { &data.bytes };
        image.0.0.bytes.replace(bytes.borrow().clone());
        let disk = Disk::recover(image)?;
        disk.visit(disk.generation(), |_| Ok(()))?;
        Ok(disk)
    }
}

fn header() -> Result<Vec<u8>> {
    let mut options = trades::options();
    options.enable_compaction()?;
    Header::requested(&options)?.encode()
}

fn seeded_pair() -> Result<Disk<Sparse>> {
    let mut disk = Disk::initialize(Sparse::default(), &header()?)?;
    disk.append(b"A", 1)?;
    disk.append(b"B", 1)?;
    Ok(disk)
}

fn replace(disk: &mut Disk<impl Backend>) -> Result<()> {
    let output = disk.reserve(disk.epoch(), 2, 2)?.write(b"AB")?;
    disk.publish(output)
}

#[test]
fn old_frames_hold_retired_banks_and_both_roots_switch_before_reuse() -> Result<()> {
    let mut disk = seeded_pair()?;
    assert_eq!(disk.space()?.active_bytes, 82);
    assert_eq!(disk.space()?.reusable_bytes, 0);
    assert_eq!(disk.space()?.tail_bytes, 0);
    assert_eq!(disk.trim()?, 0);
    let pin = disk.pin();
    let prefix = disk.prefix();
    let before = disk.file.0.0.written_bytes.get();
    replace(&mut disk)?;
    assert_eq!(
        (disk.file.0.0.written_bytes.get() - before) as u64,
        REWRITE_OVERHEAD + 2
    );
    assert_eq!(
        (disk.epoch(), disk.generation(), disk.frame_count()),
        (4, 2, 1)
    );
    assert_eq!(disk.checkpoint_rows(), 2);
    assert!(
        disk.root_diagnostics()
            .iter()
            .all(|d| d.message.ends_with("bank=1"))
    );
    let mut frames = disk.pinned_frames(prefix, &pin)?;
    drop(pin);
    assert_eq!(frames.base_generation(), 0);
    assert_eq!(frames.next_payload()?.unwrap().1, b"A");
    let s = disk.space()?;
    assert_eq!(s.pinned_bytes, BANK_BYTES);
    assert_eq!(
        (s.internal_free, s.reserve_bytes, s.reusable_bytes),
        (0, 0, 0)
    );
    assert!(matches!(replace(&mut disk), Err(Error::Backpressure)));
    assert_eq!(frames.next_payload()?.unwrap().1, b"B");
    drop(frames);
    let s = disk.space()?;
    assert_eq!(s.internal_free, BANK_BYTES);
    assert_eq!(s.reusable_bytes, BANK_BYTES);
    assert_eq!(s.reserve_bytes, BANK_BYTES);
    assert_eq!(disk.trim()?, 0);

    let upper = disk.frames(disk.prefix())?;
    assert_eq!(upper.base_generation(), 1);
    assert_eq!(upper.checkpoint_rows(), 2);
    replace(&mut disk)?;
    let s = disk.space()?;
    assert_eq!(s.tail_bytes, BANK_BYTES);
    assert_eq!(s.pinned_bytes, 42);
    assert_eq!(disk.trim()?, 0);
    drop(upper);
    let s = disk.space()?;
    assert_eq!(s.reusable_bytes, 42);
    assert_eq!(s.internal_free, 0);
    assert_eq!(disk.trim()?, BANK_BYTES);
    let mut recovered = disk.file.reopen(true)?;
    recovered.append(b"C", 1)?;
    let disk = recovered.file.reopen(true)?;
    assert_eq!(
        (disk.epoch(), disk.generation(), disk.frame_count()),
        (7, 3, 2)
    );
    assert_eq!(disk.checkpoint_rows(), 2);
    assert_eq!(disk.space()?.file_bytes, disk.initial.end + 83);
    Ok(())
}

#[test]
fn conflicting_jobs_and_concurrent_append_cannot_publish_stale_output() -> Result<()> {
    let mut disk = seeded_pair()?;
    let mut other = seeded_pair()?;
    let epoch = disk.epoch();
    assert!(matches!(
        other.pinned_frames(disk.prefix(), &disk.pin()),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        disk.reserve(epoch - 1, 1, 1),
        Err(Error::Conflict)
    ));
    for (len, rows) in [(0, 1), (67_108_865, 1), (1, 0), (1, 1_000_001)] {
        assert!(matches!(
            disk.reserve(epoch, len, rows),
            Err(Error::Backpressure)
        ));
    }
    assert!(matches!(
        disk.reserve(epoch, 1, 1)?.write(b"AB"),
        Err(Error::Conflict)
    ));
    let reservation = disk.reserve(epoch, 1, 1)?;
    assert!(matches!(disk.trim(), Err(Error::Backpressure)));
    assert_eq!(disk.space()?.reserve_bytes, 0);
    assert!(matches!(replace(&mut disk), Err(Error::Backpressure)));
    let prepared = reservation.write(b"C")?;
    assert!(matches!(other.publish(prepared), Err(Error::Conflict)));
    let reservation = disk.reserve(epoch, 1, 1)?;
    disk.append(b"D", 1)?;
    let prepared = reservation.write(b"C")?;
    assert!(matches!(disk.publish(prepared), Err(Error::Conflict)));
    assert_eq!(disk.space()?.reserve_bytes, BANK_BYTES);
    let disk = disk.file.reopen(true)?;
    let mut rows = Vec::new();
    disk.visit(3, |bytes| {
        rows.extend_from_slice(bytes);
        Ok(())
    })?;
    assert_eq!(&rows, b"ABD");
    Ok(())
}

#[test]
fn faults_at_each_write_and_sync_leave_a_complete_recovery_chain() -> Result<()> {
    for step in 1..=8 {
        for partial in [0, 16, SLOT_BYTES] {
            let mut disk = seeded_pair()?;
            disk.file.0.fail(step, partial);
            let error = replace(&mut disk).unwrap_err();
            if step <= 4 {
                assert!(matches!(error, Error::Io(_)));
            } else {
                assert!(matches!(error, Error::UnknownOutcome));
            }
            for stable in [true, false] {
                let mut recovered = disk.file.reopen(stable)?;
                assert_eq!(recovered.generation(), 2);
                let mut rows = Vec::new();
                recovered.visit(2, |bytes| {
                    rows.extend_from_slice(bytes);
                    Ok(())
                })?;
                assert_eq!(&rows, b"AB");
                let published = if stable {
                    step >= 7
                } else {
                    step >= 6 || (step == 5 && partial == SLOT_BYTES)
                };
                assert_eq!(recovered.frame_count(), if published { 1 } else { 2 });
                if recovered.epoch() == 3 && recovered.space()?.pinned_bytes != 0 {
                    assert!(matches!(replace(&mut recovered), Err(Error::Backpressure)));
                    recovered.append(b"D", 1)?;
                    assert_eq!(recovered.space()?.reserve_bytes, BANK_BYTES);
                }
            }
        }
    }
    Ok(())
}

#[test]
fn interrupted_second_chunk_is_discarded_and_the_entire_bank_can_be_reused() -> Result<()> {
    let mut disk = seeded_pair()?;
    let mut payload = vec![0x11; 256 * 1024];
    payload.extend_from_slice(b"last chunk");
    let reservation = disk.reserve(disk.epoch(), payload.len(), 1)?;
    disk.file.0.fail(3, 5);
    assert!(matches!(reservation.write(&payload), Err(Error::Io(_))));
    for stable in [true, false] {
        let old = disk.file.reopen(stable)?;
        assert_eq!(old.frame_count(), 2);
        assert_eq!(old.space()?.reserve_bytes, BANK_BYTES);
    }
    let prepared = disk
        .reserve(disk.epoch(), payload.len(), 1)?
        .write(&payload)?;
    disk.publish(prepared)?;
    let recovered = disk.file.reopen(true)?;
    recovered.file.0.0.read_limit.set(Some(65536));
    recovered.visit(2, |frame| {
        assert_eq!(frame, payload);
        Ok(())
    })
}

#[test]
fn lower_bank_cannot_truncate_a_live_recovery_slot_after_a_crash() -> Result<()> {
    let mut disk = seeded_pair()?;
    replace(&mut disk)?;
    disk.file.0.fail(7, 0);
    assert!(matches!(replace(&mut disk), Err(Error::UnknownOutcome)));
    let mut recovered = disk.file.reopen(true)?;
    assert_eq!(recovered.space()?.bank, 0);
    assert_eq!(recovered.trim()?, 0);
    recovered.append(b"C", 1)?;
    recovered.file.0.fail(1, 0);
    assert!(matches!(recovered.trim(), Err(Error::Io(_))));
    assert_eq!(recovered.trim()?, BANK_BYTES - 41);
    assert_eq!(recovered.file.reopen(true)?.generation(), 3);
    Ok(())
}

#[test]
fn recovery_rejects_bad_metadata_and_checks_frame_hashes() -> Result<()> {
    let mut disk = seeded_pair()?;
    replace(&mut disk)?;
    let data = &disk.file.0.0.bytes;
    let original = data.borrow().clone();
    let required = 0b101 << 61 | 1 << 60 | 2 << 40 | 2;
    for (offset, field, value) in [
        (0, 16, 0),
        (0, 16, required ^ (1 << 60)),
        (0, 16, required ^ (2 << 40)),
        (0, 16, required | 7),
        (0, 16, required | (7 << 40)),
        (0, 8, disk.prefix().end - 1),
        (0, 8, disk.prefix().end + BANK_BYTES),
        (0, 96, u64::MAX),
        (STRIDE, 0, 7),
        (STRIDE, 56, 0),
    ] {
        disk.file.0.rewrite_slot_field(offset, field, value);
        assert!(disk.file.reopen(false).is_err());
        data.replace(original.clone());
    }
    data.borrow_mut()[0] ^= 0x80;
    assert_eq!(disk.file.reopen(false)?.epoch(), 3);
    data.replace(original);
    let last = data.borrow().len() - 1;
    data.borrow_mut()[last] ^= 1;
    assert!(matches!(disk.file.reopen(false), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn legacy_and_capacity_boundaries_fail_before_writing() -> Result<()> {
    let legacy = super::seeded();
    assert!(matches!(legacy.space(), Err(Error::Unsupported)));
    assert!(matches!(legacy.trim(), Err(Error::Unsupported)));
    assert!(matches!(legacy.reserve(1, 1, 1), Err(Error::Unsupported)));
    let mut disk = Disk::initialize(Sparse::default(), &header()?)?;
    assert!(matches!(disk.reserve(0, 1, 1), Err(Error::Conflict)));
    disk.append(b"A", 1)?;
    let written = disk.file.0.0.written_bytes.get();
    disk.layout.epoch = u64::MAX;
    assert!(matches!(
        disk.reserve(u64::MAX, 1, 1),
        Err(Error::OutOfSpace)
    ));
    assert!(matches!(disk.append(b"A", 1), Err(Error::OutOfSpace)));
    disk.layout.epoch = 1;
    disk.root.prefix.generation = (1 << 40) - 1;
    assert!(matches!(disk.append(b"A", 1), Err(Error::OutOfSpace)));
    disk.root.prefix.generation = 1;
    disk.root.prefix.end = disk.initial.end + BANK_BYTES - FRAME_OVERHEAD;
    assert!(matches!(disk.append(b"A", 1), Err(Error::OutOfSpace)));
    assert_eq!(disk.file.0.0.written_bytes.get(), written);
    Ok(())
}

#[test]
fn local_tail_shrink_is_private_to_the_exclusive_rewriter() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("rewrite");
    let mut disk = Disk::create(&path, &header()?)?;
    disk.append(b"AB", 2)?;
    replace(&mut disk)?;
    replace(&mut disk)?;
    assert!(matches!(
        disk.file.set_len(disk.prefix().end),
        Err(Error::Unsupported)
    ));
    assert_eq!(disk.trim()?, BANK_BYTES);
    drop(disk);
    let disk = Disk::open(&path, true)?;
    assert_eq!(disk.space()?.tail_bytes, 0);
    assert_eq!(disk.generation(), 1);
    disk.visit(1, |payload| {
        assert_eq!(payload, b"AB");
        Ok(())
    })
}
