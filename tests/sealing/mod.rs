use crate::{
    common::{options, trade},
    replacement::{row, spec},
};
use mpblaze_base::{
    Error, Result,
    accelerators::{BatchCursor, Capabilities, Capability, FileFactory, FileOptions},
    compaction::Control,
    concurrency::{Snapshot, Snapshots},
    engine::{Inspector, Local, Partition},
    maintenance::{Command, CommandControl, Mode},
    query::{Query, Reader},
    storage::Access,
    write::{Batch, Operation, Writer},
};
use std::io::{Read, Seek, SeekFrom, Write};

fn profile() -> Result<FileOptions> {
    let mut profile = options();
    profile.enable_sealing()?;
    Ok(profile)
}

#[test]
fn closing_an_append_only_file_preserves_duplicates_and_excludes_late_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("archive");
    let mut opts = profile()?;
    opts.enable_sealing()?;
    let file = Local.create_file(&path, &opts)?;
    file.accept(Batch::durable(vec![trade(42, 100), trade(2, 20)]))?;
    let old = file.snapshot()?;
    file.accept(Batch::durable(vec![trade(42, 101)]))?;
    let query = Query::all(file.schema());
    let first = file.execute(Command::Seal, Mode::Administrative, true)?;
    assert!(first[0].message.contains("sealed=false"));
    assert!(matches!(
        file.execute(Command::Seal, Mode::ReadOnly, false),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        Partition::seal_file(&path, false),
        Err(Error::Conflict)
    ));
    file.seal(7)?;
    assert_eq!(file.snapshot()?.visible_through(), 2);
    assert_eq!(
        file.read(&old, &query)?.collect::<Result<Vec<_>>>()?,
        [trade(2, 20), trade(42, 100)]
    );
    assert!(matches!(
        file.accept(Batch::durable(vec![trade(1, 1)])),
        Err(Error::Sealed)
    ));
    assert!(matches!(file.defragment(7), Err(Error::Sealed)));
    assert!(matches!(
        file.negotiate(&[Capability::ColumnarInsert]),
        Err(Error::Unsupported)
    ));
    file.negotiate(&[Capability::Sealed])?;
    drop(file);
    assert!(matches!(Local.open_file(&path, &opts), Err(Error::Sealed)));
    assert!(matches!(
        Partition::maintain_file(&path, Command::Compact, true),
        Err(Error::Sealed)
    ));
    assert_eq!(
        Partition::maintain_file(&path, Command::Analyze, true)?.len(),
        1
    );
    let stored = Partition::open_sealed(&path, &opts)?;
    let guard = stored.snapshot()?;
    let mut automatic = profile()?;
    automatic.storage.access = Access::Auto;
    let positioned = Partition::open_sealed(&path, &automatic)?;
    assert_eq!(positioned.report(), stored.report());
    let budget = mpblaze_base::engine::MemoryBudget::new(1 << 20);
    let managed = positioned.partition().managed_snapshot(&budget, 4096)?;
    let mut indexed = Query::all(positioned.schema());
    indexed.index = Some("pages".into());
    for _ in 0..2 {
        let mut cursor = managed.cursor(&indexed, &[])?;
        assert_eq!(cursor.next_batch()?.unwrap().data.rows, 3);
        assert!(cursor.next_batch()?.is_none());
    }
    assert!(budget.stats().hits > 0);
    automatic.storage.access = Access::Mmap;
    assert!(matches!(
        Partition::open_sealed(&path, &automatic),
        Err(Error::Unsupported)
    ));
    assert_eq!(stored.report().through, 2);
    assert_eq!(stored.report().visible_rows, 3);
    assert!(stored.report().sealed);
    assert!(matches!(
        stored.get(&guard, &42u64.to_le_bytes().to_vec()),
        Err(Error::Conflict)
    ));
    assert_eq!(
        stored
            .read(&guard, &Query::all(stored.schema()))?
            .collect::<Result<Vec<_>>>()?,
        [trade(2, 20), trade(42, 100), trade(42, 101)]
    );
    opts.storage.read_only = true;
    let shared = Local.open_file(&path, &opts)?;
    assert!(matches!(
        shared.read(&guard, &query),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        shared.accept(Batch::durable(vec![trade(1, 1)])),
        Err(Error::Unsupported)
    ));
    assert_eq!(Partition::seal_file(&path, true)?, stored.report());
    assert_eq!(dir.path().read_dir()?.count(), 1);
    Ok(())
}

#[test]
fn winners_keep_original_tokens_and_deleted_rows_stay_hidden() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for all_deleted in [false, true] {
        let path = dir.path().join(format!("versioned-{all_deleted}"));
        let base = spec();
        let mut opts = FileOptions::mutable(base.table_id, base.partition, base.schema);
        opts.enable_sealing()?;
        let file = Local.create_file(&path, &opts)?;
        file.accept(Batch::durable(vec![
            row(42, 99, 1),
            row(3, 30, 1),
            row(42, 120, 2),
        ]))?;
        let key = 42u64.to_le_bytes().to_vec();
        let token = file
            .get(&file.snapshot()?, &key)?
            .ok_or(Error::Corrupt)?
            .version;
        let mut deletes = vec![Operation::Delete {
            key: 3u64.to_le_bytes().to_vec(),
            revision: 2,
            expected: None,
        }];
        if all_deleted {
            deletes.push(Operation::Delete {
                key: key.clone(),
                revision: 3,
                expected: Some(token),
            });
        }
        file.mutate(Batch::durable(deletes))?;
        file.seal(7)?;
        drop(file);
        let sealed = Partition::open_sealed(&path, &opts)?;
        let snap = sealed.snapshot()?;
        assert_eq!(sealed.report().visible_rows, u64::from(!all_deleted));
        let result = sealed.get(&snap, &key)?;
        if all_deleted {
            assert!(result.is_none());
        } else {
            let item = result.ok_or(Error::Corrupt)?;
            assert_eq!(item.version, token);
            assert_eq!(item.row, row(42, 120, 2));
        }
        for index in ["full", "pages"] {
            let mut query = Query::all(sealed.schema());
            query.index = Some(index.into());
            let expected = if all_deleted {
                vec![]
            } else {
                vec![row(42, 120, 2)]
            };
            assert_eq!(
                sealed.read(&snap, &query)?.collect::<Result<Vec<_>>>()?,
                expected
            );
        }
    }
    Ok(())
}

#[test]
fn independent_digest_rejects_a_rechecksummed_manifest() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("digest");
    let file = Local.create_file(&path, &profile()?)?;
    file.accept(Batch::durable(vec![trade(9, 99)]))?;
    drop(file);
    let initial = std::fs::read(&path)?;
    let expected = Partition::seal_file(&path, true)?;
    assert_eq!(std::fs::read(&path)?, initial);
    let report = Partition::seal_file(&path, false)?;
    assert_eq!(report.digest, expected.digest);
    assert_eq!(Partition::seal_file(&path, false)?, report);
    let mut raw = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)?;
    let mut manifest = [0; 152];
    raw.seek(SeekFrom::Start(8192))?;
    raw.read_exact(&mut manifest)?;
    assert_eq!(&manifest[..8], b"MPS1INFO");
    assert_eq!(&manifest[88..120], &report.digest);
    manifest[88] ^= 1;
    let checksum = blake3::hash(&manifest[..120]);
    manifest[120..].copy_from_slice(checksum.as_bytes());
    raw.seek(SeekFrom::Start(8192))?;
    raw.write_all(&manifest)?;
    drop(raw);
    let inspector = Inspector::open(&path)?;
    let report = inspector.execute(Command::Inspect, Mode::ReadOnly, false)?;
    assert!(report.iter().any(|d| d.message.contains("verified=false")));
    for cmd in [Command::Check, Command::Verify] {
        assert!(matches!(
            inspector.execute(cmd, Mode::ReadOnly, false),
            Err(Error::Corrupt)
        ));
    }
    assert!(matches!(
        Partition::open_sealed(&path, &profile()?),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn sealing_never_upgrades_existing_profiles_or_accepts_an_unqualified_mapping() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("old");
    let mut old = options();
    old.enable_compaction()?;
    drop(Local.create_file(&path, &old)?);
    let bytes = std::fs::read(&path)?;
    assert!(matches!(
        Partition::seal_file(&path, false),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        Partition::open_sealed(&path, &profile()?),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(std::fs::read(&path)?, bytes);
    let path = dir.path().join("new");
    let mut new = profile()?;
    drop(Local.create_file(&path, &new)?);
    assert!(matches!(
        Local.open_file(&path, &old),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        Inspector::open(&path)?.execute(Command::Verify, Mode::ReadOnly, false),
        Err(Error::Unsupported)
    ));
    new.storage.access = Access::Mmap;
    assert!(matches!(
        Partition::open_sealed(&path, &new),
        Err(Error::Unsupported)
    ));
    assert!(matches!(spec().enable_sealing(), Err(Error::Unsupported)));
    Ok(())
}

#[test]
fn deletion_barriers_round_trip_every_raw_value_type() -> Result<()> {
    use mpblaze_base::engine::Cell;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("all-types");
    let base = spec();
    let mut schema = base.schema;
    for (index, ty) in [
        "bool", "i8", "u8", "i16", "u16", "i32", "u32", "i64", "u64", "i128", "u128", "f32", "f64",
        "utf8", "binary",
    ]
    .iter()
    .enumerate()
    {
        let mut field = schema.fields[1].clone();
        field.id = u32::try_from(index + 4).unwrap();
        field.name = format!("value_{ty}");
        field.data_type.name = (*ty).into();
        field.nullable = true;
        schema.fields.push(field);
    }
    let mut opts = FileOptions::mutable(base.table_id, base.partition, schema);
    opts.enable_sealing()?;
    let file = Local.create_file(&path, &opts)?;
    let mut visible = row(8, 80, 2);
    visible.resize(file.schema().fields.len(), Cell::Null);
    file.accept(Batch::durable(vec![visible.clone()]))?;
    file.mutate(Batch::durable(vec![Operation::Delete {
        key: 7u64.to_le_bytes().to_vec(),
        revision: 1,
        expected: None,
    }]))?;
    file.seal(7)?;
    drop(file);
    let sealed = Partition::open_sealed(&path, &opts)?;
    assert_eq!(
        sealed
            .read(&sealed.snapshot()?, &Query::all(sealed.schema()))?
            .collect::<Result<Vec<_>>>()?,
        [visible]
    );
    Ok(())
}

#[test]
fn truncation_after_open_cannot_be_certified_by_cached_metadata() -> Result<()> {
    let dir = tempfile::tempdir()?;
    for end in [0, 8192, 33000] {
        let path = dir.path().join(format!("damaged-{end}"));
        let file = Local.create_file(&path, &profile()?)?;
        file.accept(Batch::durable(vec![trade(7, 70)]))?;
        file.seal(7)?;
        drop(file);
        let inspector = Inspector::open(&path)?;
        let mut opts = profile()?;
        opts.storage.read_only = true;
        let reader = Local.open_file(&path, &opts)?;
        std::fs::OpenOptions::new()
            .write(true)
            .open(&path)?
            .set_len(end)?;
        assert!(
            inspector
                .execute(Command::Verify, Mode::ReadOnly, false)
                .is_err()
        );
        if end <= 8192 {
            assert!(
                inspector
                    .execute(Command::Inspect, Mode::ReadOnly, false)
                    .is_err()
            );
        }
        let guard = reader.snapshot()?;
        assert!(reader.read(&guard, &Query::all(reader.schema())).is_err());
        assert!(reader.seal(7).is_err());
    }
    Ok(())
}
