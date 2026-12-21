//! Run with `cargo run --profile dist --example measure_models`.
use mpblaze_base::{
    Error, Result,
    catalog::{Catalog, Codec},
    kv::{Change, Store},
    relations::{JoinAlgorithm, Limits, spec::Link},
};
use std::time::Instant;

fn main() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let keys: Vec<_> = (0..4096_u64).map(u64::to_be_bytes).collect();
    let mut left = Store::open(dir.path().join("left"))?;
    let mut right = Store::open(dir.path().join("right"))?;
    let input: Vec<_> = keys.iter().map(|k| Change::Put(k, &[0; 32])).collect();
    left.write(&input[..256])?;
    let start = Instant::now();
    right.write(&input)?;
    println!(
        "insert 4096 keys in one durable batch {:?}",
        start.elapsed()
    );
    let changes: Vec<_> = keys.iter().map(|k| Change::Put(k, &[1; 32])).collect();
    let start = Instant::now();
    right.write(&changes)?;
    println!(
        "replace 4096 keys in one durable batch {:?}",
        start.elapsed()
    );
    drop(right);
    let start = Instant::now();
    let right = Store::open(dir.path().join("right"))?;
    println!("reopen two batches {:?}", start.elapsed());
    let mut catalog = Catalog::default();
    catalog.keyed("left", &left, Codec::U64)?;
    catalog.keyed("right", &right, Codec::U64)?;
    let mut link = Link::parse("left='left'\nright='right'\ncardinality='N:1'")?;
    for algorithm in [
        JoinAlgorithm::Auto,
        JoinAlgorithm::Hash,
        JoinAlgorithm::Sorted,
        JoinAlgorithm::Nested,
    ] {
        link.algorithm = algorithm;
        let mut times = Vec::new();
        for sample in 0..=21 {
            let start = Instant::now();
            let mut checksum = 0_u64;
            let stats = catalog.execute(&link, Limits::default(), |a, b| {
                let a = a.and_then(|r| r.key.as_deref()).ok_or(Error::Corrupt)?;
                let b = b.and_then(|r| r.key.as_deref()).ok_or(Error::Corrupt)?;
                if a != b {
                    return Err(Error::Corrupt);
                }
                checksum += u64::from_be_bytes(b.try_into().map_err(|_| Error::Corrupt)?);
                Ok(())
            })?;
            let elapsed = start.elapsed();
            assert_eq!(stats.rows, 256);
            assert_eq!(checksum, 255 * 128);
            if sample == 0 {
                print!(
                    "{:?} {} logical bytes",
                    stats.plan.algorithm, stats.plan.memory_bytes
                );
            } else {
                times.push(elapsed);
            }
        }
        times.sort_unstable();
        println!(", p50 {:?}, p95 {:?}", times[10], times[19]);
    }
    Ok(())
}
