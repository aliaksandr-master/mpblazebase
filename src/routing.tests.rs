use super::*;
use crate::doc::{Field, Type};
use std::os::unix::fs::symlink;
use tempfile::tempdir;

fn layout(path: &Path) -> Layout {
    Layout {
        roots: vec![path.to_owned()],
        slots: vec![0, 0],
        routing: Routing::FirstByte,
    }
}

#[test]
fn read_partial_outcomes_are_sorted() -> Result<()> {
    let dir = tempdir()?;
    let db = Sharded::open(
        dir.path().join("catalog"),
        layout(dir.path()),
        Limits::default(),
    )?;
    let results = db.read(|route, _| {
        if route.slot == 0 {
            Err(Error::Backpressure)
        } else {
            Ok(route.slot)
        }
    });
    assert!(matches!(results[0].result, Err(Error::Backpressure)));
    assert!(matches!(results[1].result, Ok(1)));
    Ok(())
}

fn parallel() -> Limits {
    Limits {
        workers: NonZeroUsize::MAX,
        io_per_device: NonZeroUsize::MAX,
    }
}

fn revisions(outcomes: Vec<Outcome<u64>>) -> Result<Vec<(usize, u64)>> {
    outcomes
        .into_iter()
        .map(|o| Ok((o.slot, o.result?)))
        .collect()
}

#[test]
fn committed_layout_survives_worker_changes_and_rejects_drift() -> Result<()> {
    let dir = tempdir()?;
    let catalog = dir.path().join("catalog");
    let other = dir.path().join("other");
    fs::create_dir(&other)?;
    let mut config = layout(dir.path());
    config.roots.push(other);
    config.slots = vec![1, 0, 1, 0];
    let mut db = Sharded::open(&catalog, config.clone(), parallel())?;
    assert!(Sharded::open(&catalog, config.clone(), parallel()).is_err());
    assert_eq!(db.limits(), parallel());
    assert_eq!(db.route(&[63])?.slot, 0);
    assert_eq!(db.route(&[64])?.slot, 1);
    assert_eq!(db.route(&[255])?.root, 0);
    assert_eq!(db.routes()[0].device, db.routes()[1].device);
    let routes = db.routes().to_vec();
    assert!(db.get(&[]).is_err());
    assert!(db.get(&vec![1; 65_536]).is_err());
    let a = Change::Put(&[1], b"a");
    let b = Change::Put(&[155], b"b");
    let c = Change::Put(&[255], b"c");
    assert!(matches!(db.write(&[a, b, a]), Err(Error::Conflict)));
    assert_eq!(db.get(&[155])?, None);
    assert_eq!(revisions(db.write(&[c, b, a])?)?, [(0, 1), (2, 1), (3, 1)]);
    assert_eq!(revisions(db.write(&[Change::Delete(&[255])])?)?, [(3, 2)]);
    let config = db.layout().clone();
    drop(db);
    let cold = Sharded::open(&catalog, config.clone(), Limits::default())?;
    assert_eq!(cold.routes(), routes);
    assert_eq!(
        cold.multi_get(&[&[155], &[255], &[1], &[155]])?,
        [
            Some(b"b".as_slice()),
            None,
            Some(b"a".as_slice()),
            Some(b"b".as_slice())
        ]
    );
    let revisions_by_slot = cold.read(|_, shard| Ok(shard.revision()));
    assert_eq!(
        revisions(revisions_by_slot)?,
        [(0, 1), (1, 0), (2, 1), (3, 2)]
    );
    drop(cold);
    let mut drift = config.clone();
    drift.roots.swap(0, 1);
    assert!(Sharded::open(&catalog, drift, parallel()).is_err());
    let mut drift = config.clone();
    drift.routing = Routing::Prefix(2);
    assert!(Sharded::open(&catalog, drift, parallel()).is_err());
    assert!(Sharded::open_series(&catalog, config.clone(), parallel()).is_err());
    fs::rename(catalog.join("ROUTES"), dir.path().join("lost"))?;
    assert!(matches!(
        Sharded::open(&catalog, config, parallel()),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn opening_cannot_replace_a_lost_shard_or_adopt_a_foreign_one() -> Result<()> {
    let dir = tempdir()?;
    let catalog = dir.path().join("catalog");
    let config = layout(dir.path());
    let open = || Sharded::open_series(&catalog, config.clone(), parallel());
    let db = open()?;
    let path = db.routes()[1].path.clone();
    drop(db);
    let saved = dir.path().join("saved");
    fs::rename(&path, &saved)?;
    assert!(open().is_err());
    assert!(!path.exists());
    std::os::unix::fs::symlink(&saved, &path)?;
    assert!(matches!(open(), Err(Error::ContractMismatch)));
    fs::rename(&path, dir.path().join("alias"))?;
    drop(Series::open(&path)?);
    assert!(matches!(open(), Err(Error::ContractMismatch)));
    fs::rename(&path, dir.path().join("replacement"))?;
    fs::rename(&saved, &path)?;
    let mut outside = Series::open(&path)?;
    outside.upsert_batch(&[Tick {
        instrument_id: 0,
        event_ns: 0,
        sequence: 0,
        price_ticks: 1,
        volume: 5,
    }])?;
    drop(outside);
    assert!(matches!(open(), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn pending_layout_can_resume_without_adopting_written_data() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("catalog");
    let mut config = layout(dir.path());
    config.routing = Routing::Prefix(1);
    let digest = config.validate(Engine::Kv)?;
    drop(Catalog::open(&path, digest)?);
    let mut db = Sharded::open(&path, config.clone(), parallel())?;
    assert_eq!(db.route(b"a")?, db.route(b"abc")?);
    assert_eq!(revisions(db.write(&[Change::Put(b"a", b"v")])?)?.len(), 1);
    drop(db);
    fs::rename(path.join("ROUTES"), path.join("creating"))?;
    assert!(matches!(
        Sharded::open(&path, config, parallel()),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn invalid_layout_is_rejected_before_publication() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("catalog");
    let base = layout(dir.path());
    let mut invalid = base.clone();
    invalid.roots.push(dir.path().to_owned());
    invalid.slots = vec![0, 1];
    assert!(Sharded::open(&path, invalid, parallel()).is_err());
    for slots in [vec![], vec![0, 1], vec![0; 65]] {
        assert!(
            Sharded::open(
                &path,
                Layout {
                    slots,
                    ..base.clone()
                },
                parallel()
            )
            .is_err()
        );
    }
    for n in [0, 17] {
        assert!(
            Sharded::open(
                &path,
                Layout {
                    routing: Routing::Prefix(n),
                    ..base.clone()
                },
                parallel()
            )
            .is_err()
        );
    }
    assert!(!path.exists());
    Ok(())
}

#[test]
fn series_route_by_instrument_and_validate_the_entire_batch() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("ticks");
    let open = || Sharded::open_series(&path, layout(dir.path()), parallel());
    let mut db = open()?;
    let first = Tick {
        instrument_id: 0,
        event_ns: 0,
        sequence: 1,
        price_ticks: 7,
        volume: 5,
    };
    let last = Tick {
        instrument_id: u64::MAX,
        event_ns: -1,
        ..first
    };
    assert!(db.route(&[0]).is_err());
    assert!(db.upsert_batch(&[]).is_err());
    assert!(matches!(
        db.upsert_batch(&vec![first; kv::ROW_LIMIT + 1]),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        db.upsert_batch(&[first, last, first]),
        Err(Error::Conflict)
    ));
    assert_eq!(
        revisions(db.upsert_batch(&[last, first])?)?,
        [(0, 1), (1, 1)]
    );
    drop(db);
    let db = open()?;
    assert!(db.shards()[0].iter().eq([first]));
    assert!(db.shard(&u64::MAX.to_be_bytes())?.iter().eq([last]));
    Ok(())
}

#[test]
fn documents_and_text_validate_before_any_destination_commits() -> Result<()> {
    let dir = tempdir()?;
    let schema = Schema::new(1, vec![Field::required("id", Type::U64)])?;
    let mut docs = Sharded::open_documents(
        dir.path().join("docs"),
        layout(dir.path()),
        parallel(),
        &schema,
        &["id"],
    )?;
    let valid = Change::Put(&[1], br#"{"id":7}"#);
    let invalid = Change::Put(&[255], b"{}");
    assert!(docs.write(&[valid, invalid]).is_err());
    assert_eq!(docs.shards()[0].get(&[1]), None);
    assert_eq!(revisions(docs.write(&[valid])?)?, [(0, 1)]);
    let mut config = layout(dir.path());
    config.routing = Routing::Hash;
    let mut text = Sharded::open_text(
        dir.path().join("text"),
        config,
        parallel(),
        Analyzer::TermsV1,
    )?;
    assert!(text.write(&[valid, Change::Put(b"k", &[255])]).is_err());
    assert_eq!(text.shard(&[1])?.store().len(), 0);
    assert_eq!(revisions(text.write(&[valid])?)?.len(), 1);
    assert_eq!(text.shard(&[1])?.store().len(), 1);
    Ok(())
}

#[test]
fn dispatch_shares_device_capacity_and_preserves_partial_publication() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("catalog");
    let mut db = Sharded::open(&path, layout(dir.path()), parallel())?;
    let caller = thread::current().id();
    let limits = Limits {
        workers: NonZeroUsize::MAX,
        ..Limits::default()
    };
    let lanes = |routes: &[Route]| {
        dispatch(limits, routes.iter().map(|r| (r, ())), |_, ()| {
            Ok(thread::current().id() == caller)
        })
        .into_iter()
        .filter(|o| matches!(o.result, Ok(true)))
        .count()
    };
    let mut routes = db.routes().to_vec();
    assert_eq!(lanes(&routes), 2);
    routes[1].device ^= 1;
    assert_eq!(lanes(&routes), 1);
    let changes = vec![
        vec![Change::Put(b"a", b"saved")],
        vec![Change::Delete(&[200])],
    ];
    let outcomes = db.batches(changes, |store, group| {
        if matches!(group[0], Change::Delete(_)) {
            return Err(Error::UnknownOutcome);
        }
        store.write(group)
    });
    assert!(matches!(outcomes[0].result, Ok(1)));
    assert!(matches!(outcomes[1].result, Err(Error::UnknownOutcome)));
    drop(db);
    let reopened = Sharded::open(&path, layout(dir.path()), limits)?;
    assert_eq!(reopened.get(b"a")?, Some(b"saved".as_slice()));
    assert_eq!(reopened.shards()[1].revision(), 0);
    Ok(())
}

#[test]
fn interrupted_final_rename_cannot_reprovision_a_bound_slot() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("catalog");
    let open = || Sharded::open(&path, layout(dir.path()), Limits::default());
    let db = open()?;
    let slot = db.routes()[0].path.clone();
    drop(db);
    fs::rename(path.join("ROUTES"), path.join("creating"))?;
    fs::rename(&slot, dir.path().join("saved"))?;
    assert!(open().is_err());
    assert!(!slot.exists());
    fs::rename(dir.path().join("saved"), &slot)?;
    drop(open()?);
    assert!(path.join("ROUTES").is_file());
    publish(&path.join("BOUND"), &[0; 16])?;
    assert!(matches!(open(), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn utc_day_mismatch_cannot_leave_one_instrument_published() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("catalog");
    let open = |day| Sharded::open_day(&path, layout(dir.path()), parallel(), day);
    assert!(open(i64::MAX).is_err());
    assert!(!path.exists());
    let mut db = open(-1)?;
    let first = Tick {
        instrument_id: 0,
        event_ns: -1,
        sequence: 0,
        price_ticks: 2,
        volume: 5,
    };
    let wrong = Tick {
        instrument_id: u64::MAX,
        event_ns: 0,
        ..first
    };
    assert!(matches!(
        db.upsert_batch(&[first, wrong]),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(db.shards()[0].revision(), 0);
    assert_eq!(revisions(db.upsert_batch(&[first])?)?, [(0, 1)]);
    drop(db);
    assert!(open(0).is_err());
    assert!(open(-1)?.shards()[0].iter().eq([first]));
    Ok(())
}

#[test]
fn inaccessible_paths_are_distinct_from_a_new_catalog() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("catalog");
    let missing = dir.path().join("missing");
    let open = |p: &Path, root: &Path| Sharded::open(p, layout(root), Limits::default());
    assert!(matches!(open(&path, &missing), Err(Error::Io(_))));
    assert!(!path.exists());
    assert!(matches!(
        open(&missing.join("catalog"), dir.path()),
        Err(Error::Io(_))
    ));
    assert!(!missing.exists());
    symlink("catalog", &path)?;
    assert!(matches!(open(&path, dir.path()), Err(Error::Io(_))));
    assert!(path.is_symlink());
    let busy = dir.path().join("busy");
    fs::create_dir(&busy)?;
    fs::create_dir(busy.join("routing.lock"))?;
    assert!(matches!(open(&busy, dir.path()), Err(Error::Io(_))));
    assert!(!busy.join("creating").exists());
    Ok(())
}

#[test]
fn catalog_io_errors_never_fall_back_to_initialization() -> Result<()> {
    for name in ["ROUTES", "creating", "BOUND"] {
        let dir = tempdir()?;
        let path = dir.path().join("catalog");
        let open = || Sharded::open(&path, layout(dir.path()), Limits::default());
        let db = open()?;
        let ids: Vec<_> = db.shards().iter().map(Store::identity).collect();
        drop(db);
        // Simulate interruption after binding the shard identities.
        if name != "ROUTES" {
            fs::rename(path.join("ROUTES"), path.join("creating"))?;
        }
        let record = path.join(name);
        let saved = dir.path().join("saved");
        fs::rename(&record, &saved)?;
        symlink(name, &record)?;
        assert!(matches!(open(), Err(Error::Io(_))));
        assert!(record.is_symlink());
        fs::rename(&record, dir.path().join("loop"))?;
        fs::write(&record, b"truncated")?;
        assert!(matches!(open(), Err(Error::Io(_))));
        assert_eq!(fs::read(&record)?, b"truncated");
        fs::rename(&saved, &record)?;
        let recovered = open()?;
        assert!(recovered.shards().iter().map(Store::identity).eq(ids));
    }
    Ok(())
}

#[test]
fn interrupted_catalog_publication_keeps_recoverable_state() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("catalog");
    let open = || Catalog::open(&path, [1; 32]);
    fs::create_dir(&path)?;
    fs::create_dir(path.join("creating.next"))?;
    assert!(matches!(open(), Err(Error::Io(_))));
    assert!(!path.join("creating").exists());
    fs::rename(path.join("creating.next"), dir.path().join("stale"))?;
    for name in ["creating.next", "BOUND.next", "ROUTES"] {
        let pending = open()?;
        assert!(pending.creating);
        let blocker = path.join(name);
        fs::create_dir(&blocker)?;
        assert!(matches!(pending.finish([2; 32]), Err(Error::Io(_))));
        assert!(path.join("creating").is_file());
        fs::rename(&blocker, dir.path().join(name))?;
    }
    let ready = open()?;
    assert!(ready.bound);
    drop(ready.finish([2; 32])?);
    let published = open()?;
    assert!(!published.creating);
    let moved = dir.path().join("moved");
    fs::rename(&path, &moved)?;
    assert!(matches!(published.finish([2; 32]), Err(Error::Io(_))));
    fs::rename(&moved, &path)?;
    drop(open()?.finish([2; 32])?);
    Ok(())
}

#[test]
fn disappearing_or_inaccessible_shards_abort_open() -> Result<()> {
    let dir = tempdir()?;
    let path = dir.path().join("catalog");
    let config = layout(dir.path());
    let open = || Sharded::open(&path, config.clone(), Limits::default());
    let moved = dir.path().join("moved");
    let interrupted = Sharded::bind(
        &path,
        config.clone(),
        Limits::default(),
        Engine::Kv,
        |shard, descriptor| {
            let db = Store::open_bound(shard, descriptor)?;
            fs::rename(shard, &moved)?;
            symlink(shard, shard)?;
            Ok(db)
        },
        |db| db,
    );
    assert!(matches!(interrupted, Err(Error::Io(_))));
    assert!(!path.join("ROUTES").exists());
    assert!(matches!(open(), Err(Error::Io(_))));
    let entries = fs::read_dir(dir.path())?.collect::<std::io::Result<Vec<_>>>()?;
    let alias = entries
        .iter()
        .map(std::fs::DirEntry::path)
        .find(|p| p.is_symlink())
        .ok_or(Error::Corrupt)?;
    fs::rename(&alias, dir.path().join("alias"))?;
    fs::rename(&moved, &alias)?;
    let db = open()?;
    let slot = db.routes()[1].path.clone();
    drop(db);
    let lock = File::options().write(true).open(slot.join("kv.lock"))?;
    lock.try_lock().map_err(std::io::Error::from)?;
    assert!(matches!(open(), Err(Error::Io(_))));
    drop(lock);
    assert_eq!(open()?.routes()[1].path, slot);
    Ok(())
}

#[cfg(panic = "unwind")]
#[test]
fn a_panicking_worker_has_an_unknown_outcome_and_preserves_its_peer() -> Result<()> {
    let dir = tempdir()?;
    let db = Sharded::open(dir.path().join("catalog"), layout(dir.path()), parallel())?;
    let caller = thread::current().id();
    let outcomes = db.read(|route, _| {
        assert_eq!(thread::current().id(), caller, "simulated worker failure");
        Ok(route.slot)
    });
    assert!(matches!(outcomes[0].result, Err(Error::UnknownOutcome)));
    assert!(matches!(outcomes[1].result, Ok(1)));
    assert_eq!(
        revisions(db.read(|_, shard| Ok(shard.revision())))?,
        [(0, 0), (1, 0)]
    );
    Ok(())
}
