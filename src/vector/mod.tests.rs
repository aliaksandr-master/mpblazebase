use super::*;
use std::fs;

#[test]
fn sharded_exact_ranking_updates_and_recovery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("vectors");
    let layout = Layout {
        shards: 2,
        routing: Routing::FirstByte,
        segment_bytes: 1,
    };
    let mut db = Database::open_with(&path, layout)?;
    assert!(db.is_empty()?);
    assert!(Database::open(&path).is_err());
    let keys = [
        Key::new(b"a")?,
        Key::new(b"a\0")?,
        Key::new(&[200])?,
        Key::new(&[255])?,
    ];
    let vectors = [[1., 0.], [1., 0.], [0., 0.], [-1., 0.]];
    let input: Vec<_> = keys
        .iter()
        .zip(&vectors)
        .map(|(&key, vector)| Point {
            key: Some(key),
            vector,
            json: "false",
        })
        .collect();
    db.set_workers(2)?;
    assert_eq!(db.workers(), 2);
    let outcomes = db.upsert_batch(&input)?;
    assert_eq!(outcomes.len(), 2);
    for o in outcomes {
        o.result?;
        for (i, k) in o.keys {
            assert_eq!(k, keys[i]);
            assert_eq!(o.shard, db.route(k));
        }
    }
    let search = Search::new(Metric::Dot, 3);
    let top = db.search(&[1., 0.], search)?;
    assert_eq!(top.iter().map(|h| h.key).collect::<Vec<_>>(), keys[..3]);
    db.set_workers(1)?;
    assert_eq!(db.search(&[1., 0.], search)?, top);
    assert_eq!(
        db.search_where(&[1., 0.], Search::new(Metric::Cosine, 1), |k| k != keys[0])?[0].key,
        keys[1]
    );
    assert_eq!(
        db.search(
            &[1., 0.],
            Search::new(Metric::Euclid, 10).with_threshold(1.)
        )?
        .len(),
        3
    );
    assert_eq!(db.search(&[1., 0.], search.with_threshold(1.))?.len(), 2);
    assert_eq!(db.search(&[1., 0., 1.], search)?.len(), 0);
    assert_eq!(db.search(&[1., 0.], Search::new(Metric::Dot, 0))?.len(), 0);
    let new = db.upsert(None, &[1., 2., 3.], "null")?;
    assert_eq!(new.as_bytes().len(), 16);
    assert_eq!(new.as_bytes()[6] >> 4, 7);
    assert_eq!(new.as_bytes()[8] >> 6, 2);
    db.upsert(Some(keys[0]), &[2., 3.], "[3]")?;
    db.upsert(Some(keys[0]), &[2.], "42")?;
    assert!(db.segment(keys[0]) >= 2);
    assert!(db.delete(keys[2])?);
    assert!(!db.delete(keys[2])?);
    let id = db.identity();
    drop(db);
    assert!(Database::open_with(&path, Layout::default()).is_err());
    let db = Database::open(path)?;
    assert_eq!(db.identity(), id);
    assert_eq!(db.keys()?.count(), 4);
    assert_eq!(db.get(keys[0])?.ok_or(Error::Corrupt)?.json, "42");
    assert_eq!(db.get(new)?.ok_or(Error::Corrupt)?.vector, &[1., 2., 3.]);
    assert_eq!(db.get(keys[2])?, None);
    Ok(())
}

#[test]
fn invalid_requests_and_bound_space() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let layout = Layout {
        shards: 1,
        routing: Routing::Prefix(2),
        ..Layout::default()
    };
    assert!(Key::new(&[]).is_err());
    assert!(Key::new(&[1; 17]).is_err());
    assert!(
        Database::open_with(
            path,
            Layout {
                shards: 0,
                ..layout
            }
        )
        .is_err()
    );
    assert!(Database::open_space(path, layout, "", 2, Metric::Dot).is_err());
    let mut db = Database::open_space(path, layout, "m", 2, Metric::Cosine)?;
    assert!(db.set_workers(0).is_err());
    assert!(db.upsert(None, &[1.], "true").is_err());
    assert!(db.upsert(None, &[1., 2.], "{} trailing").is_err());
    assert!(db.upsert(None, &[f32::NAN, 1.], "{}").is_err());
    assert!(
        db.search(
            &[0., 0.],
            Search::new(Metric::Cosine, 1).with_threshold(f64::NAN)
        )
        .is_err()
    );
    assert!(db.search(&[0., 0.], Search::new(Metric::Dot, 1)).is_err());
    let point = Point {
        key: Some(Key::new(b"abc")?),
        vector: &[1., 2.],
        json: "{}",
    };
    assert!(db.upsert_batch(&[point, point]).is_err());
    assert_eq!(db.len()?, 0);
    db.upsert_batch(&[point])?;
    drop(db);
    assert!(Database::open(path).is_err());
    assert!(Database::open_space(path, layout, "other", 2, Metric::Cosine).is_err());
    assert_eq!(
        Database::open_space(path, layout, "m", 2, Metric::Cosine)?.len()?,
        1
    );
    Ok(())
}

#[test]
fn abandoned_vector_append_does_not_replace_committed_point() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let mut db = Database::open_with(
        path,
        Layout {
            shards: 1,
            ..Layout::default()
        },
    )?;
    let key = db.upsert(None, &[1.], "1")?;
    let meta = path.join("shard-00/00000000-metadata.mpart");
    let before = fs::read(&meta)?;
    let original = db.stamps()?;
    db.upsert(Some(key), &[2.], "2")?;
    let newer = db.stamps()?;
    drop(db);
    fs::write(meta, before)?;
    let mut db = Database::open(path)?;
    assert_eq!(db.stamps()?, original);
    assert_ne!(db.stamps()?, newer);
    assert_eq!(db.get(key)?.ok_or(Error::Corrupt)?.vector, &[1.]);
    db.upsert(Some(key), &[3.], "3")?;
    drop(db);
    assert_eq!(
        Database::open(path)?
            .get(key)?
            .ok_or(Error::Corrupt)?
            .vector,
        &[3.]
    );
    fs::rename(path.join("manifest"), path.join("creating"))?;
    drop(Database::open(path)?);
    fs::remove_file(path.join("manifest"))?;
    assert!(Database::open(path).is_err());
    Ok(())
}

#[test]
fn failed_rotation_requires_recovery() -> Result<()> {
    let root = tempfile::tempdir()?;
    let layout = Layout {
        shards: 1,
        segment_bytes: 1,
        ..Layout::default()
    };
    let mut db = Database::open_space(root.path(), layout, "x", 1, Metric::Euclid)?;
    let before = db.stamps()?;
    let point = Point {
        key: None,
        vector: &[1.],
        json: "null",
    };
    for o in db.upsert_batch(&[point])? {
        o.result?;
    }
    assert_ne!(before, db.stamps()?);
    let next = root.path().join("shard-00/00000001-vectors.next");
    fs::create_dir(next)?;
    assert!(matches!(
        db.upsert(None, &[2.], "2"),
        Err(Error::Write { .. })
    ));
    assert!(matches!(db.len(), Err(Error::Reopen)));
    drop(db);
    assert_eq!(
        Database::open_space(root.path(), layout, "x", 1, Metric::Euclid)?.len()?,
        1
    );
    Ok(())
}

#[test]
fn independent_roots_are_part_of_the_binding() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("store");
    let mut roots = [dir.path().join("a"), dir.path().join("b")];
    let layout = Layout {
        shards: 2,
        routing: Routing::FirstByte,
        ..Layout::default()
    };
    for root in &roots {
        fs::create_dir(root)?;
    }
    assert!(Database::open_placed(&path, layout, &roots[..1], None).is_err());
    let space = Some(("catalog", 2, Metric::Dot));
    let mut db = Database::open_placed(&path, layout, &roots, space)?;
    for byte in [1, 255] {
        db.upsert(Some(Key::new(&[byte])?), &[1., 2.], "{}")?;
    }
    drop(db);
    for root in &roots {
        assert_eq!(fs::read_dir(root)?.count(), 1);
    }
    assert_eq!(
        Database::open_placed(&path, layout, &roots, space)?.len()?,
        2
    );
    roots.reverse();
    assert!(Database::open_placed(&path, layout, &roots, space).is_err());
    roots.reverse();
    fs::remove_file(path.join("manifest"))?;
    assert!(Database::open_placed(&path, layout, &roots, space).is_err());
    Ok(())
}

#[test]
fn cancellation_across_blocks_keeps_the_scalar_winner() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Database::open(dir.path())?;
    let mut winner = [0_f32; 16];
    winner[0] = 1e30;
    winner[1] = -1e30;
    winner[8] = 1.;
    let mut runner = [0.; 16];
    runner[0] = 0.5;
    let key = db.upsert(None, &winner, "{}")?;
    db.upsert(None, &runner, "{}")?;
    let scalar = winner.iter().copied().map(f64::from).sum::<f64>();
    assert_eq!(
        db.search(&[1.; 16], Search::new(Metric::Dot, 1).with_threshold(1.))?,
        [Hit { key, score: scalar }]
    );
    Ok(())
}

#[test]
fn broken_layouts_and_lock_paths_are_not_new_databases() -> Result<()> {
    use crate::manifest::{checked, publish};
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let layout = Layout {
        shards: 1,
        ..Layout::default()
    };
    assert!(Database::open(path.join("x".repeat(300))).is_err());
    assert!(Database::open(path.join("missing/db")).is_err());
    for name in ["vector.lock", "manifest", "creating"] {
        let entry = path.join(name);
        symlink(&entry, &entry)?;
        assert!(Database::open(path).is_err());
        fs::remove_file(entry)?;
    }
    let stage = path.join("creating.next");
    fs::create_dir(&stage)?;
    assert!(Database::open(path).is_err());
    fs::remove_dir(stage)?;
    fs::write(path.join("creating"), b"invalid")?;
    assert!(Database::open(path).is_err());
    fs::remove_file(path.join("creating"))?;
    drop(Database::open_with(path, layout)?);
    let manifest = path.join("manifest");
    let bytes = checked::<34>(&manifest)?;
    for (offset, value) in [(0, 0), (24, 0), (25, 23)] {
        let mut bad = bytes;
        bad[offset] = value;
        publish(&manifest, &bad)?;
        assert!(Database::open(path).is_err());
    }
    publish(&manifest, &bytes)?;
    let bound = path.join("BOUND");
    let mut invalid = checked::<16>(&bound)?;
    invalid[3] ^= 1;
    publish(&bound, &invalid)?;
    assert!(Database::open(path).is_err());
    fs::write(bound, b"broken")?;
    assert!(Database::open(path).is_err());
    Ok(())
}

#[test]
fn lost_shards_and_wrong_pair_heads_are_rejected() -> Result<()> {
    use crate::manifest::{checked, publish};
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let layout = Layout {
        shards: 1,
        ..Layout::default()
    };
    drop(Database::open_with(path, layout)?);
    let shard = path.join("shard-00");
    let head = shard.join("head");
    let valid = checked::<21>(&head)?;
    let mut wrong = valid;
    wrong[16] = 1;
    publish(&head, &wrong)?;
    assert!(Database::open(path).is_err());
    fs::remove_file(&head)?;
    assert!(Database::open(path).is_err());
    publish(&head, &valid)?;
    fs::remove_file(shard.join("00000000-vectors.mpart"))?;
    assert!(Database::open(path).is_err());
    fs::rename(&shard, path.join("offline"))?;
    assert!(Database::open(path).is_err());
    fs::write(&shard, b"invalid")?;
    assert!(Database::open(path).is_err());
    Ok(())
}

#[test]
fn placement_rejects_missing_marker_and_unusable_storage() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("db");
    let layout = Layout {
        shards: 1,
        ..Layout::default()
    };
    let root = dir.path().join("external");
    let roots = std::slice::from_ref(&root);
    assert!(Database::open_placed(&path, layout, roots, None).is_err());
    fs::write(&root, b"unusable")?;
    assert!(Database::open_placed(&path, layout, roots, None).is_err());
    fs::remove_file(&root)?;
    fs::create_dir(&root)?;
    drop(Database::open_placed(&path, layout, roots, None)?);
    fs::remove_file(path.join("BOUND"))?;
    assert!(Database::open_placed(&path, layout, roots, None).is_err());
    Ok(())
}

#[test]
fn partial_rotations_keep_the_last_committed_pair() -> Result<()> {
    use std::os::unix::fs::symlink;
    let layout = Layout {
        shards: 1,
        segment_bytes: 1,
        ..Layout::default()
    };
    for name in [
        "head.next",
        "00000001-metadata.next",
        "00000001-vectors.mpart",
        "00000001-metadata.mpart",
        "00000001-vectors.next",
    ] {
        let dir = tempfile::tempdir()?;
        let path = dir.path();
        let mut db = Database::open_with(path, layout)?;
        let key = db.upsert(None, &[1.], "1")?;
        let blocker = path.join("shard-00").join(name);
        if name == "00000001-vectors.next" {
            symlink(&blocker, &blocker)?;
        } else {
            fs::create_dir(&blocker)?;
        }
        let point = Point {
            key: Some(key),
            vector: &[2.],
            json: "2",
        };
        let outcomes = db.upsert_batch(&[point])?;
        assert!(outcomes[0].result.is_err());
        assert_eq!(outcomes[0].keys, [(0, key)]);
        assert!(db.search(&[1.], Search::new(Metric::Dot, 1)).is_err());
        assert!(db.keys().is_err());
        assert!(db.stamps().is_err());
        assert!(db.delete(key).is_err());
        assert!(db.get(key).is_err());
        assert!(db.is_empty().is_err());
        assert!(db.upsert_batch(&[point]).is_err());
        assert!(db.upsert(None, &[3.], "3").is_err());
        drop(db);
        if blocker.is_symlink() {
            fs::remove_file(blocker)?;
        } else {
            fs::remove_dir(blocker)?;
        }
        let mut reopened = Database::open(path)?;
        assert_eq!(reopened.get(key)?.ok_or(Error::Corrupt)?.json, "1");
        reopened.upsert(Some(key), &[3.], "3")?;
        assert_eq!(reopened.segment(key), 1);
    }
    Ok(())
}

#[test]
fn invalid_batches_fail_before_the_first_shard_is_touched() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut db = Database::open(dir.path())?;
    let valid = Point {
        key: Some(Key::new(b"A")?),
        vector: &[1.],
        json: "{}",
    };
    for point in [
        Point {
            key: None,
            json: "invalid",
            ..valid
        },
        Point {
            key: None,
            vector: &[],
            ..valid
        },
    ] {
        assert!(db.upsert_batch(&[valid, point]).is_err());
    }
    assert!(db.search(&[], Search::new(Metric::Dot, 1)).is_err());
    let huge = vec![0.; 8 * 1024 * 1024];
    assert!(matches!(db.upsert(None, &huge, "{}"), Err(Error::TooLarge)));
    assert!(matches!(
        db.upsert_batch(&[Point {
            vector: &huge,
            ..valid
        }]),
        Err(Error::TooLarge)
    ));
    assert_eq!(db.len()?, 0);
    Ok(())
}
