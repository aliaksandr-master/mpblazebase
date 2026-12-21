use super::*;

fn layout() -> Layout {
    Layout {
        shards: 1,
        ..Layout::default()
    }
}

#[test]
fn replay_rejects_malformed_pairs_and_mismatched_metadata() -> Result<()> {
    let good = 1.0_f32.to_le_bytes().to_vec();
    for (serial, key, bytes, commit, json, valid_digest) in [
        (0, b"id".as_slice(), good.clone(), 0, "null", true),
        (1, b"", good.clone(), 1, "null", true),
        (1, b"id", good.clone(), 1, "null", false),
        (1, b"id", good.clone(), 1, "wrong", true),
        (1, b"id", good, 2, "null", true),
        (1, b"id", vec![0; 5], 1, "null", true),
        (1, b"id", f32::NAN.to_le_bytes().to_vec(), 1, "null", true),
    ] {
        let dir = tempfile::tempdir()?;
        let location = Location {
            path: dir.path().to_owned(),
            id: [1; 16],
            slot: 0,
        };
        let pair = Pair::open(&location, 0, true)?;
        let key = Cell::Binary(key.to_vec());
        let hash = if valid_digest {
            blake3::hash(&bytes).as_bytes().to_vec()
        } else {
            vec![0; 32]
        };
        pair.vectors.accept(Batch::durable(vec![vec![
            Cell::U64(serial),
            key.clone(),
            Cell::Binary(bytes),
        ]]))?;
        pair.metadata.accept(Batch::durable(vec![vec![
            Cell::U64(commit),
            key,
            Cell::Utf8(json.to_owned()),
            Cell::Binary(hash),
        ]]))?;
        drop(pair);
        assert!(Shard::open(location, layout(), false).is_err());
    }
    assert!(committed(Some(&Vec::new()), 0, b"id", b"").is_err());
    Ok(())
}

#[test]
fn exhausted_serial_and_segment_numbers_stop_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let location = Location {
        path: dir.path().to_owned(),
        id: [2; 16],
        slot: 0,
    };
    let mut shard = Shard::open(location, layout(), true)?;
    let changes = [Change {
        key: Key::new(b"id")?,
        vector: &[1.],
        json: "null",
    }];
    shard.pair.number = u32::MAX;
    assert!(matches!(shard.rotate(), Err(Error::TooLarge)));
    shard.last = u64::MAX;
    assert!(matches!(shard.write(&changes), Err(Error::TooLarge)));
    assert!(matches!(shard.write(&changes), Err(Error::Reopen)));
    assert_eq!(shard.index.len(), 0);
    Ok(())
}

#[test]
fn mismatched_durable_prefixes_fail_on_open() -> Result<()> {
    for name in ["vectors", "metadata"] {
        let dir = tempfile::tempdir()?;
        let location = Location {
            path: dir.path().to_owned(),
            id: [1; 16],
            slot: 0,
        };
        let mut shard = Shard::open(location, layout(), true)?;
        shard.write(&[Change {
            key: Key::new(b"x")?,
            vector: &[1.],
            json: "3",
        }])?;
        drop(shard);
        let path = dir.path().join(format!("00000000-{name}.mpart"));
        let mut data = fs::read(&path)?;
        let last = data.last_mut().ok_or(Error::Corrupt)?;
        *last ^= 1;
        fs::write(path, data)?;
        let location = Location {
            path: dir.path().to_owned(),
            id: [1; 16],
            slot: 0,
        };
        assert!(Shard::open(location, layout(), false).is_err());
    }
    Ok(())
}
