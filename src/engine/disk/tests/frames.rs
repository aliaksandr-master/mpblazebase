use super::*;
use crate::engine::disk::frames::WINDOW;

#[test]
fn many_small_commits_share_one_read_and_stop_at_the_pinned_end() -> Result<()> {
    let file = Fake::default();
    file.0.read_limit.set(Some(usize::MAX));
    let mut disk = Disk::initialize(file.clone(), b"meta")?;
    for i in 0..64u8 {
        disk.append(&[i; 5], 1)?;
    }
    let pinned = disk.prefix();
    let mut frames = disk.frames(pinned)?;
    assert_eq!(file.0.read_calls.get(), 0);
    disk.append(b"invisible", 1)?;
    drop(disk);
    for i in 0..64u8 {
        assert!(frames.advance()?);
        assert_eq!(frames.payload(), &[i; 5]);
    }
    assert!(!frames.advance()?);
    assert!(!frames.advance()?);
    assert_eq!(frames.payload(), &[0_u8; 0]);
    assert_eq!(file.0.read_calls.get(), 1);
    assert_eq!(file.0.read_end.get(), pinned.end);
    Ok(())
}

#[test]
fn window_can_split_any_byte_of_the_length_payload_or_digest() -> Result<()> {
    let overhead = usize::try_from(FRAME_OVERHEAD).unwrap();
    for split in 0..=overhead + 17 {
        let file = Fake::default();
        file.0.read_limit.set(Some(usize::MAX));
        let mut disk = Disk::initialize(file.clone(), b"meta")?;
        let first = vec![1; WINDOW - overhead - split];
        disk.append(&first, 1)?;
        disk.append(&[2; 17], 1)?;
        disk.append(b"last", 1)?;
        let mut frames = disk.frames(disk.prefix())?;
        assert!(frames.advance()?);
        assert_eq!(frames.payload(), first);
        assert_eq!(file.0.read_end.get(), disk.initial.end + WINDOW as u64);
        assert_eq!(file.0.read_calls.get(), 1);
        assert!(frames.advance()?);
        assert_eq!(frames.payload(), &[2; 17]);
        assert!(frames.advance()?);
        assert_eq!(frames.payload(), b"last");
        assert!(!frames.advance()?);
        assert_eq!(file.0.read_calls.get(), 2);
        assert_eq!(file.0.read_end.get(), disk.prefix().end);
    }
    Ok(())
}

#[test]
fn large_frames_reuse_aligned_storage_across_short_reads() -> Result<()> {
    let mut disk = seeded();
    let large = vec![42; WINDOW * 2];
    disk.append(&large, 1)?;
    disk.append(&large, 1)?;
    let mut frames = disk.frames(disk.prefix())?;
    disk.file.0.interrupt.set(true);
    assert!(frames.advance()?);
    assert_eq!(frames.payload(), b"first");
    assert!(frames.advance()?);
    let address = frames.payload().as_ptr();
    assert_eq!(address.align_offset(8), 6);
    assert_eq!(frames.payload(), large);
    assert!(frames.advance()?);
    assert_eq!(frames.payload().as_ptr(), address);
    assert_eq!(frames.payload(), large);
    assert!(!frames.advance()?);
    Ok(())
}

#[test]
fn failed_read_or_truncation_poison_the_reader_and_clear_the_borrow() -> Result<()> {
    for truncate in [true, false] {
        let file = Fake::default();
        let mut disk = Disk::initialize(file.clone(), b"meta")?;
        disk.append(&vec![1; WINDOW - 40], 1)?;
        disk.append(b"last", 1)?;
        let mut frames = disk.frames(disk.prefix())?;
        assert!(frames.advance()?);
        if truncate {
            file.0.bytes.borrow_mut().pop();
            assert!(matches!(frames.advance(), Err(Error::Corrupt)));
        } else {
            file.0.error_once.set(true);
            assert!(matches!(frames.advance(), Err(Error::Io(_))));
        }
        assert_eq!(frames.payload(), &[0_u8; 0]);
        let calls = file.0.read_calls.get();
        assert!(matches!(frames.advance(), Err(Error::Corrupt)));
        assert_eq!(file.0.read_calls.get(), calls);
    }
    Ok(())
}

#[test]
fn empty_and_final_prefix_must_match_before_delivery() -> Result<()> {
    let mut disk = seeded();
    let first = disk.prefix();
    disk.append(b"second", 1)?;
    assert!(!disk.frames(disk.initial)?.advance()?);
    for prefix in [disk.initial, disk.prefix()] {
        let mut wrong = prefix;
        wrong.hash[0] ^= 1;
        let mut delivered = 0;
        let result = disk.visit_prefix(wrong, |_, _| {
            delivered += 1;
            Ok(())
        });
        assert!(matches!(result, Err(Error::Corrupt)));
        assert_eq!(delivered, prefix.generation.saturating_sub(1));
    }
    let mut bad = first;
    bad.generation += 1;
    assert!(matches!(disk.frames(bad)?.advance(), Err(Error::Corrupt)));
    bad = disk.prefix();
    bad.generation -= 1;
    assert!(matches!(disk.frames(bad)?.advance(), Err(Error::Corrupt)));
    disk.file.write_at(bad.end, b"orphan")?;
    bad.end += 1;
    assert!(matches!(disk.frames(bad), Err(Error::Corrupt)));
    Ok(())
}
