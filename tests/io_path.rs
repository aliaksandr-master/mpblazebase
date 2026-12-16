//! Matched controls for this specific two-column v2 fixture, never a general file reader.
//! Run with `cargo test --profile dist --locked --test io_path -- --ignored --nocapture`.
//! Timing is observational. Correct bytes, batch contents and integrity are assertions.
mod common;

use mpblaze_base::{
    Error, Result,
    accelerators::{
        BatchCursor, ColumnarReader, ColumnarWriter, FileFactory, InsertOptions, Values,
    },
    concurrency::Snapshots,
    engine::{Cell, Local, LocalFs, Partition},
    query::Query,
    storage::{File, Filesystem},
    write::Batch,
};
use std::{
    fs,
    hint::black_box,
    path::Path,
    time::{Duration, Instant},
};

const SLOT: usize = 136;
const DIR: usize = 12 + 2 * 41;

fn report(label: &str, samples: &mut [Duration]) {
    samples.sort_unstable();
    let us =
        |percent: usize| samples[(samples.len() * percent).div_ceil(100) - 1].as_secs_f64() * 1e6;
    println!(
        "{label} n={} p50_us={:.2} p95_us={:.2}",
        samples.len(),
        us(50),
        us(95)
    );
}

fn submit(file: &Partition, ids: &[u64], prices: &[i64], parts: usize) -> Result<Duration> {
    let chunks = ids
        .chunks(ids.len() / parts)
        .zip(prices.chunks(prices.len() / parts))
        .map(|(x, y)| common::columns(x, y))
        .collect();
    let batch = Batch::durable(chunks);
    let options = InsertOptions::default();
    let t = Instant::now();
    file.insert_columns(batch, &options)?;
    Ok(t.elapsed())
}

struct Fixture {
    bytes: Vec<u8>,
    start: usize,
    frame: usize,
    rows: usize,
}

impl Fixture {
    fn create(path: &Path, rows: usize, count: usize) -> Result<Self> {
        let file = Local.create_file(path, &common::options())?;
        let start = usize::try_from(path.metadata()?.len()).unwrap();
        let prices = vec![100; rows];
        for i in 0..count {
            let ids = (i * rows..(i + 1) * rows)
                .map(|id| id as u64)
                .collect::<Vec<_>>();
            submit(&file, &ids, &prices, 1)?;
        }
        drop(file);
        let bytes = fs::read(path)?;
        let frame = 40 + DIR + 2 * (rows.div_ceil(8) + rows * 8);
        assert_eq!(bytes.len(), start + count * frame);
        assert_eq!(count % 2, 0);
        assert_eq!(&bytes[..8], &(count as u64).to_le_bytes());
        assert_eq!(&bytes[104..SLOT], blake3::hash(&bytes[..104]).as_bytes());
        Ok(Self {
            bytes,
            start,
            frame,
            rows,
        })
    }

    fn frames(&self) -> impl Iterator<Item = (usize, &[u8])> {
        self.bytes[self.start..]
            .chunks_exact(self.frame)
            .enumerate()
    }

    // Reconstruct overwritten intermediate slots from actual fixture digests.
    fn root(&self, n: usize, frame: &[u8]) -> [u8; SLOT] {
        let mut root = [0; SLOT];
        root[..8].copy_from_slice(&(n as u64).to_le_bytes());
        root[8..16].copy_from_slice(&((self.start + n * self.frame) as u64).to_le_bytes());
        root[24..56].copy_from_slice(&self.bytes[24..56]);
        root[56..88].copy_from_slice(&frame[frame.len() - 32..]);
        root[88..96].copy_from_slice(&((n * self.rows) as u64).to_le_bytes());
        root[96..104].copy_from_slice(&((n * (self.frame - 40)) as u64).to_le_bytes());
        let hash = blake3::hash(&root[..104]);
        root[104..].copy_from_slice(hash.as_bytes());
        root
    }

    fn writes(&self, dir: &Path) -> Result<()> {
        let paths = ["replay", "joined", "single", "fragments"].map(|s| dir.join(s));
        let options = common::options();
        let [a, b, single, many] = &paths;
        let replay = |path: &Path| {
            drop(Local.create_file(path, &options)?);
            LocalFs.open(path.to_str().unwrap(), &options.storage)
        };
        let raw = [replay(a)?, replay(b)?];
        let engines = [
            Local.create_file(single, &options)?,
            Local.create_file(many, &options)?,
        ];
        let mut times: [Vec<Duration>; 4] = Default::default();
        let prices = vec![100; self.rows];
        for (i, frame) in self.frames() {
            let ids = (i * self.rows..(i + 1) * self.rows)
                .map(|v| v as u64)
                .collect::<Vec<_>>();
            let root = self.root(i + 1, frame);
            let pos = (self.start + i * self.frame) as u64;
            for step in 0..4 {
                let mode = (step + i) % 4;
                let elapsed = if mode < 2 {
                    let file = &raw[mode];
                    let t = Instant::now();
                    if mode == 0 {
                        let split = frame.len() - 32;
                        file.write_at(pos, &frame[..8])?;
                        file.write_at(pos + 8, &frame[8..split])?;
                        file.write_at(pos + split as u64, &frame[split..])?;
                    } else {
                        file.write_at(pos, frame)?;
                    }
                    file.sync_all()?;
                    file.write_at(((i + 1) % 2 * 16384) as u64, &root)?;
                    file.sync_all()?;
                    t.elapsed()
                } else {
                    submit(
                        &engines[mode - 2],
                        &ids,
                        &prices,
                        if mode == 2 { 1 } else { 16 },
                    )?
                };
                times[mode].push(elapsed);
            }
        }
        drop((raw, engines));
        for ((path, label), mut samples) in paths
            .iter()
            .zip([
                "replay_4_writes",
                "replay_2_writes",
                "insert_1",
                "insert_16",
            ])
            .zip(times)
        {
            assert!(
                fs::read(path)? == self.bytes,
                "different output for {label}"
            );
            report(label, &mut samples);
        }
        Ok(())
    }

    // Warm positioned I/O with the same window and a reusable frame buffer.
    // The verified control checks frame and page digests without building any views.
    fn read_control(&self, file: &impl File, verify: bool) -> Result<()> {
        let mut buf = vec![0; self.frame];
        let mut prev: [u8; 32] = self.bytes[24..56].try_into().unwrap();
        for (i, _) in self.frames() {
            let mut pos = (self.start + i * self.frame) as u64;
            let (head, tail) = buf.split_at_mut(self.frame.min(65536));
            for part in [head, tail] {
                let mut left = part;
                while !left.is_empty() {
                    let n = file.read_at(pos, left)?;
                    if n == 0 {
                        return Err(Error::Corrupt);
                    }
                    pos += n as u64;
                    left = &mut left[n..];
                }
            }
            black_box(&buf);
            if verify {
                let p = &buf[8..self.frame - 32];
                assert_eq!(&buf[..8], &(p.len() as u64).to_le_bytes());
                prev = blake3::Hasher::new()
                    .update(&prev)
                    .update(&(i as u64 + 1).to_le_bytes())
                    .update(&pos.to_le_bytes())
                    .update(p)
                    .finalize()
                    .into();
                assert_eq!(&buf[self.frame - 32..], prev);
                let pages = p[DIR..].chunks_exact((p.len() - DIR) / 2);
                for (e, body) in p[12..DIR].as_chunks::<41>().0.iter().zip(pages) {
                    let digest = blake3::Hasher::new()
                        .update(&p[..12])
                        .update(&e[..9])
                        .update(body)
                        .finalize();
                    assert_eq!(&e[9..], digest.as_bytes());
                }
            }
        }
        if verify {
            assert_eq!(prev, self.bytes[56..88]);
        }
        Ok(())
    }

    fn reads(&self, path: &Path, rounds: usize) -> Result<()> {
        let mut options = common::options();
        options.storage.read_only = true;
        let file = Local.open_file(path, &options)?;
        let raw = LocalFs.open(path.to_str().unwrap(), &options.storage)?;
        let g = file.snapshot()?;
        let q = Query::all(file.schema());
        file.prepare_ordered(&g)?;
        let count = self.frames().count() * self.rows;
        consume(&mut file.stream_batches(&g, &q)?, count, true)?;
        consume(&mut file.scan_batches(&g, &q, &[])?, count, true)?;
        let labels = [
            "read_raw",
            "read_verified",
            "prepare",
            "first_prepared",
            "stream",
            "strict",
        ];
        let mut times: [Vec<Duration>; 6] = Default::default();
        for i in 0..=rounds {
            for j in 0..labels.len() {
                let mode = (i + j) % labels.len();
                let t = Instant::now();
                match mode {
                    0 | 1 => self.read_control(&raw, mode == 1)?,
                    2 => file.prepare_ordered(&file.snapshot()?)?,
                    3 => {
                        let mut cursor = file.stream_batches(&g, &q)?;
                        assert_eq!(black_box(cursor.next_batch()?.unwrap()).data.rows, 1024);
                    }
                    4 => consume(&mut file.stream_batches(&g, &q)?, count, false)?,
                    _ => consume(&mut file.scan_batches(&g, &q, &[])?, count, false)?,
                }
                if i > 0 {
                    times[mode].push(t.elapsed());
                }
            }
        }
        for (label, mut samples) in labels.into_iter().zip(times) {
            report(label, &mut samples);
        }
        Ok(())
    }
}

fn consume(cursor: &mut impl BatchCursor, count: usize, verify: bool) -> Result<()> {
    let mut seen = 0;
    while let Some(b) = cursor.next_batch()? {
        if verify {
            let Values::U64(ids) = b.data.columns[0].values else {
                panic!()
            };
            let Values::I64(prices) = b.data.columns[1].values else {
                panic!()
            };
            assert_eq!(ids.len(), b.data.rows);
            assert_eq!(prices.len(), b.data.rows);
            assert_eq!(
                vec![Cell::U64(ids[0]), Cell::I64(prices[0])],
                common::trade(seen as u64, 100)
            );
            assert!(ids.iter().copied().eq((seen as u64..).take(ids.len())));
            assert!(prices.iter().all(|&price| price == 100));
        }
        seen += b.data.rows;
        black_box(b);
    }
    assert_eq!(seen, count);
    Ok(())
}

fn exercise(rows: usize, frames: usize, rounds: usize) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("reference");
    let fixture = Fixture::create(&path, rows, frames)?;
    println!(
        "rows_per_frame={rows} frames={frames} bytes_per_frame={}",
        fixture.frame
    );
    fixture.writes(dir.path())?;
    fixture.reads(&path, rounds)
}

#[test]
fn controls_reproduce_durable_files_and_lent_values() -> Result<()> {
    exercise(4096, 4, 1)
}

#[test]
#[ignore = "real sync latency and warm read throughput, run separately in dist"]
fn measure_io_path() -> Result<()> {
    exercise(4096, 32, 24)?;
    exercise(32768, 32, 24)
}
