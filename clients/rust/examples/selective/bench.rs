//! Same-process medians. A cold index means a fresh guard, not a cold OS cache.
use super::{prices, trades};
use mpblaze_base::{
    Error, Key, Result,
    accelerators::{ColumnarWriter, FileFactory, IngestOrder, InsertOptions, MultiGet},
    concurrency::Snapshots,
    engine::{Cell, Guard, Local, Partition},
    mutation::Range,
    query::{Query, Reader},
    write::Batch,
};
use std::{hint::black_box, time::Instant};

const FRAMES: u32 = 32;
const ROWS: u32 = 512;
const SAMPLES: usize = 7;

fn median_us<T>(mut op: impl FnMut() -> Result<T>) -> Result<f64> {
    black_box(op()?);
    let mut samples = [0.0; SAMPLES];
    for sample in &mut samples {
        let start = Instant::now();
        black_box(op()?);
        *sample = start.elapsed().as_secs_f64() * 1e6;
    }
    samples.sort_unstable_by(f64::total_cmp);
    Ok(samples[SAMPLES / 2])
}

fn key(file: &Partition, id: u32) -> Result<Key> {
    file.encode_key(&[Cell::U64(u64::from(id))])
}

fn lookups(file: &Partition, guard: &Guard<'_>) -> Result<()> {
    let ids: Vec<_> = (0..256).map(|i| (i % 128) * 127).collect();
    let keys = ids
        .iter()
        .map(|&id| key(file, id))
        .collect::<Result<Vec<_>>>()?;
    let batch = || file.multi_get(guard, &keys);
    let individual = || {
        Ok(keys
            .iter()
            .map(|key| file.get(guard, key))
            .collect::<Vec<_>>())
    };
    let results = batch()?;
    assert_eq!(results.len(), keys.len());
    for ((a, b), id) in results.into_iter().zip(individual()?).zip(ids) {
        let a = a?.ok_or(Error::Corrupt)?;
        let b = b?.ok_or(Error::Corrupt)?;
        assert_eq!(a.row, b.row);
        assert_eq!(a.row, trades::trade(u64::from(id), i64::from(id) * 10));
        let token = |v: &mpblaze_base::mutation::Version| (v.revision, v.commit_seq, v.op_index);
        assert_eq!(token(&a.version), token(&b.version));
        assert_eq!(token(&a.version), (0, u64::from(id / ROWS + 1), id % ROWS));
    }
    let multi = median_us(batch)?;
    let single = median_us(individual)?;
    println!(
        "warm lookups requests={} unique=128 multi_get_us={multi:.2} individual_us={single:.2}",
        keys.len()
    );
    Ok(())
}

fn projections(file: &Partition, guard: &Guard<'_>) -> Result<()> {
    let query = Query {
        range: Some(Range {
            start: key(file, 1600)?,
            end: key(file, 1616)?,
        }),
        projection: vec![2],
        ..Query::all(file.schema())
    };
    let cold = || prices(file, &file.snapshot()?, &query);
    let warm = || prices(file, guard, &query);
    let (ticks, cold_report) = cold()?;
    assert_eq!(ticks, (1600..1616).map(|id| id * 10).collect::<Vec<_>>());
    let (repeated, warm_report) = warm()?;
    assert_eq!(ticks, repeated);
    let cold_us = median_us(cold)?;
    let warm_us = median_us(warm)?;
    let mut query = query;
    query.index = Some("full".into());
    let full = || prices(file, guard, &query);
    let (reference, full_report) = full()?;
    assert_eq!(ticks, reference);
    let full_us = median_us(full)?;
    println!(
        "projection rows={} range=[1600,1616) field=price_ticks",
        ticks.len()
    );
    println!("cold_index_us={cold_us:.2} {cold_report}");
    println!("warm_index_us={warm_us:.2} {warm_report}");
    println!("reference_us={full_us:.2} {full_report}");
    Ok(())
}

pub(super) fn run() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("series"), &trades::options())?;
    let options = InsertOptions {
        order: IngestOrder::OrderedAppend,
        ..InsertOptions::default()
    };
    for i in 0..FRAMES {
        let range = i * ROWS..(i + 1) * ROWS;
        let ids = range.clone().map(u64::from).collect::<Vec<_>>();
        let ticks = range.map(|id| i64::from(id) * 10).collect::<Vec<_>>();
        file.insert_columns(
            Batch::durable(vec![trades::columns(&ids, &ticks)]),
            &options,
        )?;
    }
    println!("frames={FRAMES} rows_per_frame={ROWS} median_samples={SAMPLES} warmup=1");
    let guard = file.snapshot()?;
    lookups(&file, &guard)?;
    projections(&file, &guard)
}
