//! Same-process medians. A cold index means a fresh guard, not a cold OS cache.
use super::{prices, trades};
use mpblaze_base::{
    Error, Key, Result,
    accelerators::{
        Column, ColumnarWriter, FileFactory, IngestOrder, InsertOptions, MultiGet, Values,
    },
    concurrency::Snapshots,
    engine::{Cell, Guard, Inspector, Local, Partition},
    maintenance::{Command, CommandControl, Mode},
    mutation::Range,
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::{fs, hint::black_box, io::Write, path::Path, time::Instant};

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
    Ok(median(samples))
}

fn median(mut samples: [f64; SAMPLES]) -> f64 {
    samples.sort_unstable_by(f64::total_cmp);
    samples[SAMPLES / 2]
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
    projections(&file, &guard)?;
    index_benchmark(dir.path())
}

// Permuted keys, clustered time and duplicate prices. Each physical group
// has one venue. Every seventh group is cold for the dominant venue.
fn clustered(file: &Partition) -> Result<()> {
    for frame in 0..FRAMES {
        let start = frame * ROWS;
        let ids = (start..start + ROWS)
            .map(|id| u64::from((id * 12_347) % (FRAMES * ROWS)))
            .collect::<Vec<_>>();
        let times = (start..start + ROWS).map(i64::from).collect::<Vec<_>>();
        let ticks = times.iter().map(|t| t % 97).collect::<Vec<_>>();
        let venues = vec![u8::from(frame % 7 != 0); ids.len()];
        let mut batch = trades::columns(&ids, &ticks);
        batch.columns.extend([
            Column {
                field: 3,
                values: Values::U8(&venues),
                validity: None,
            },
            Column {
                field: 4,
                values: Values::I64(&times),
                validity: None,
            },
        ]);
        file.insert_columns(Batch::durable(vec![batch]), &InsertOptions::default())?;
    }
    Ok(())
}

fn cold_queries(path: &Path, sidecar: &Path, query: &Query, reference: &[i64]) -> Result<()> {
    let mut options = super::options();
    options.storage.read_only = true;
    let open = || Local.open_file(path, &options);
    let open_us = median_us(open)?;
    let inspector = Inspector::open(path)?;
    let check_us = median_us(|| inspector.execute(Command::Check, Mode::ReadOnly, false))?;
    let mut samples = [[0.0; SAMPLES]; 3];
    for round in 0..=SAMPLES {
        for load in [round % 3, (round + 1) % 3, (round + 2) % 3] {
            let file = open()?;
            let start = Instant::now();
            let guard = if load == 1 {
                let mut saved = fs::File::open(sidecar)?;
                let (guard, stats) = file.indexed_snapshot(0, Some(&mut saved))?;
                assert!(stats.hint_used);
                guard
            } else if load == 2 {
                file.indexed_snapshot(1024 * 1024, None)?.0
            } else {
                file.indexed_snapshot(0, None)?.0
            };
            let (rows, _) = prices(&file, &guard, query)?;
            let elapsed = start.elapsed().as_secs_f64() * 1e6;
            assert_eq!(rows, reference);
            if round > 0 {
                samples[load][round - 1] = elapsed;
            }
        }
    }
    let [rebuild, saved, filtered] = samples.map(median);
    println!(
        "metadata_open_close_us={open_us:.2} check_us={check_us:.2} first_query_rebuild_us={rebuild:.2} first_query_with_hint_us={saved:.2} first_query_with_filters_us={filtered:.2}"
    );
    Ok(())
}

fn index_benchmark(dir: &Path) -> Result<()> {
    let path = dir.join("clustered");
    let sidecar = dir.join("clustered.idx");
    let file = Local.create_file(&path, &super::options())?;
    clustered(&file)?;
    let query = Query {
        projection: vec![2],
        filter: Some(super::time_window(1600, 1616)),
        ..Query::all(file.schema())
    };
    let baseline = file.snapshot()?;
    let mut full = query.clone();
    full.index = Some("full".into());
    let reference = prices(&file, &baseline, &full)?.0;
    assert_eq!(reference.len(), 16);
    let fresh_us = median_us(|| prices(&file, &file.snapshot()?, &query))?;
    let reuse_us = median_us(|| prices(&file, &file.indexed_snapshot(0, None)?.0, &query))?;
    let (guard, stats) = file.indexed_snapshot(1024 * 1024, None)?;
    let (rows, report) = prices(&file, &guard, &query)?;
    assert_eq!(rows, reference);
    let reuse_pruned_us =
        median_us(|| prices(&file, &file.indexed_snapshot(1024 * 1024, None)?.0, &query))?;
    let warm_us = median_us(|| prices(&file, &baseline, &query))?;
    let pruned_us = median_us(|| prices(&file, &guard, &query))?;
    println!(
        "fresh_query_us={fresh_us:.2} reuse_query_us={reuse_us:.2} reuse_pruned_us={reuse_pruned_us:.2} warm_us={warm_us:.2} warm_pruned_us={pruned_us:.2} verified_bytes={} {report}",
        stats.verified_bytes
    );
    let save_us = median_us(|| {
        let bytes = file.index_hint(&guard)?;
        let mut out = fs::File::create(&sidecar)?;
        out.write_all(&bytes)?;
        out.sync_all()?;
        Ok(())
    })?;
    let data = fs::metadata(&path)?.len();
    let extra = fs::metadata(&sidecar)?.len();
    println!(
        "hint_save_sync_us={save_us:.2} file_bytes={data} hint_bytes={extra} logical_size_with_hint_milli={}",
        (data + extra) * 1000 / data
    );
    drop(guard);
    drop(baseline);
    drop(file);
    cold_queries(&path, &sidecar, &query, &reference)?;
    let file = Local.open_file(&path, &super::options())?;
    let (old, _) = file.indexed_snapshot(0, None)?;
    file.accept(Batch::durable(vec![vec![
        Cell::U64(u64::MAX),
        Cell::I64(1),
        Cell::U8(1),
        Cell::I64(1700),
    ]]))?;
    let start = Instant::now();
    let (new, extended) = file.indexed_snapshot(0, None)?;
    let extend_us = start.elapsed().as_secs_f64() * 1e6;
    assert_eq!(extended.reused_rows, (ROWS * FRAMES) as usize);
    assert_eq!(prices(&file, &old, &query)?.0, reference);
    assert_eq!(prices(&file, &new, &query)?.0, reference);
    println!(
        "append_extend_once_us={extend_us:.2} reused_rows={} verified_bytes={}",
        extended.reused_rows, extended.verified_bytes
    );
    Ok(())
}
