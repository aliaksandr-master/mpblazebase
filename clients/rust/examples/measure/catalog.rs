//! CPU-only comparison on a trusted, fixed-shape fixture produced by this example.
//! The candidate has no file encoding, reader or writer in the storage engine.
use super::{
    Batch, ColumnarWriter, Error, FileFactory, InsertOptions, Local, Result, black_box, trades,
};
use std::time::Instant;

type Digest = [u8; 32];
const ROWS: usize = 32768;
const FRAMES: usize = 32;
const PAGE: usize = ROWS / 8 + ROWS * 8;
const DIR: usize = 12 + 41 * 2;
const PAYLOAD: usize = DIR + 2 * PAGE;
const FRAME: usize = 8 + PAYLOAD + 32;

fn word(bytes: &[u8]) -> Option<u64> {
    Some(u64::from_le_bytes(*bytes.first_chunk()?))
}

// Both variants must read and verify every page. Only the outer hash changes.
fn chain(bytes: &[u8], start: usize, mut prev: Digest, catalog: bool) -> Option<Digest> {
    let frames = &bytes[start..];
    if frames.len() != FRAME * FRAMES {
        return None;
    }
    for (i, frame) in frames.as_chunks::<FRAME>().0.iter().enumerate() {
        let p = &frame[8..8 + PAYLOAD];
        if word(frame)? != PAYLOAD as u64
            || &p[..4] != b"MPG1"
            || p[4..8] != u32::try_from(ROWS).ok()?.to_le_bytes()
            || p[8..12] != 2u32.to_le_bytes()
        {
            return None;
        }
        let mut h = blake3::Hasher::new();
        if catalog {
            h.update(b"MPB/experimental/directory");
        }
        let end = start + (i + 1) * FRAME;
        prev = h
            .update(&prev)
            .update(&(i as u64 + 1).to_le_bytes())
            .update(&(end as u64).to_le_bytes())
            .update(if catalog { &p[..DIR] } else { p })
            .finalize()
            .into();
        if !catalog && prev != frame[8 + PAYLOAD..] {
            return None;
        }
        for (j, entry) in p[12..DIR].as_chunks::<41>().0.iter().enumerate() {
            let page = &p[DIR + j * PAGE..DIR + (j + 1) * PAGE];
            let digest = blake3::Hasher::new()
                .update(&p[..12])
                .update(&entry[..9])
                .update(page)
                .finalize();
            if entry[..4] != (u32::try_from(j).ok()? + 1).to_le_bytes()
                || entry[4] != [10, 5][j]
                || entry[5..9] != u32::try_from(PAGE).ok()?.to_le_bytes()
                || digest.as_bytes() != &entry[9..]
            {
                return None;
            }
        }
    }
    Some(prev)
}

pub(super) fn run() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("catalog");
    let file = Local.create_file(&path, &trades::options())?;
    let prices = vec![100; ROWS];
    for i in 0..FRAMES {
        let ids: Vec<_> = (i * ROWS..(i + 1) * ROWS).map(|id| id as u64).collect();
        file.insert_columns(
            Batch::durable(vec![trades::columns(&ids, &prices)]),
            &InsertOptions::default(),
        )?;
    }
    drop(file);
    let mut bytes = std::fs::read(path)?;
    assert_eq!(word(&bytes), Some(FRAMES as u64));
    assert_eq!(word(&bytes[8..]), Some(bytes.len() as u64));
    assert_eq!(blake3::hash(&bytes[..104]).as_bytes(), &bytes[104..136]);
    let seed = bytes[24..56].try_into().map_err(|_| Error::Corrupt)?;
    let start = bytes.len() - FRAMES * FRAME;
    assert_eq!(blake3::hash(&bytes[32768..start - 32]).as_bytes(), &seed);
    let expected = [
        bytes[56..88].try_into().map_err(|_| Error::Corrupt)?,
        chain(&bytes, start, seed, true).ok_or(Error::Corrupt)?,
    ];
    let mut times = [[0u128; 15]; 2];
    for round in 0..=15 {
        for j in [round % 2, 1 - round % 2] {
            let t = Instant::now();
            let hash = chain(black_box(&bytes), start, seed, j == 1);
            assert_eq!(hash, Some(expected[j]));
            if round > 0 {
                times[j][round - 1] = t.elapsed().as_micros();
            }
        }
    }
    for v in &mut times {
        v.sort_unstable();
    }
    println!(
        "CPU only, {FRAMES} frames x {ROWS} rows: v2={} us catalog={} us",
        times[0][7], times[1][7]
    );
    for catalog in [false, true] {
        let valid =
            |b: &[u8]| chain(b, start, seed, catalog) == Some(expected[usize::from(catalog)]);
        for offset in [0, 8, 12, 29, 8 + DIR, FRAME + 8 + DIR + PAGE] {
            bytes[start + offset] ^= 1;
            assert!(!valid(&bytes));
            bytes[start + offset] ^= 1;
        }
        assert!(!valid(&bytes[..bytes.len() - FRAME]));
        let (a, b) = bytes[start..].split_at_mut(FRAME);
        a.swap_with_slice(&mut b[..FRAME]);
        assert!(!valid(&bytes));
        let (a, b) = bytes[start..].split_at_mut(FRAME);
        a.swap_with_slice(&mut b[..FRAME]);
    }
    bytes.copy_within(start..start + FRAME, start + FRAME);
    assert_ne!(chain(&bytes, start, seed, true), Some(expected[1]));
    Ok(())
}
