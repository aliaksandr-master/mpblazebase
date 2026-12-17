use super::*;

#[test]
fn candidate_requires_two_readable_roots_before_verification() -> Result<()> {
    for case in 0..=3 {
        let fake = Fake::default();
        let mut disk = Disk::initialize(fake.clone(), b"candidate")?;
        match case {
            0 => fake.0.unavailable_length.set(true),
            1 => fake.0.error_once.set(true),
            2 => fake.0.bytes.borrow_mut()[0] ^= 1,
            _ => {}
        }
        let loaded = disk.load_day(|write| write(b"row", 1));
        if case < 3 {
            assert!(loaded.is_err());
            assert_eq!(disk.generation(), 0);
        } else {
            loaded?;
            assert_eq!(fake.restart(true)?.generation(), 1);
        }
    }
    Ok(())
}

#[test]
fn closed_empty_and_exhausted_candidates_reject_writes() -> Result<()> {
    let fake = Fake::default();
    let mut disk = Disk::initialize(fake.clone(), b"candidate")?;
    assert!(matches!(
        disk.load_day(|write| write(&[], 1)),
        Err(Error::Unsupported)
    ));
    disk.layout.epoch = u64::MAX;
    assert!(matches!(
        disk.load_day(|write| write(b"first", 1)),
        Err(Error::OutOfSpace)
    ));
    disk.layout.phase = Some(Phase::Sealing);
    assert!(matches!(disk.load_day(|_| Ok(())), Err(Error::Sealed)));
    assert_eq!(fake.restart(true)?.generation(), 0);
    Ok(())
}

#[test]
fn the_descriptor_and_empty_root_must_survive_rereading() -> Result<()> {
    for offset in [0, HEADER, HEADER + 24] {
        for empty in [true, false] {
            let fake = Fake::default();
            let mut disk = Disk::initialize(fake.clone(), b"candidate")?;
            fake.0.bytes.borrow_mut()[usize::try_from(offset).unwrap()] ^= 1;
            assert!(
                disk.load_day(|write| if empty { Ok(()) } else { write(b"row", 1) })
                    .is_err()
            );
        }
    }
    let fake = Fake::default();
    let mut disk = Disk::initialize(fake.clone(), b"candidate")?;
    fake.0.bytes.borrow_mut().extend([0; 8]);
    disk.recheck_day()?;
    fake.0.bytes.borrow_mut().pop();
    assert!(matches!(disk.recheck_day(), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn an_unexpected_valid_commit_is_not_the_verified_candidate() -> Result<()> {
    let fake = Fake::default();
    let mut disk = Disk::initialize(fake.clone(), b"candidate")?;
    let mut second = Disk::recover(fake)?;
    second.append(b"surprise", 1)?;
    assert!(matches!(disk.recheck_day(), Err(Error::Corrupt)));
    assert_eq!(disk.generation(), 0);
    Ok(())
}
