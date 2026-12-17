//! Same-process strict write, reopen, validation, row and column scan comparison.
#[path = "measure/catalog.rs"]
mod catalog;
mod trades;

use mpblaze_base::{
    Error, Result,
    accelerators::{
        BatchCursor, ColumnarReader, ColumnarWriter, FileFactory, InsertOptions, Values,
    },
    concurrency::Snapshots,
    engine::{Inspector, Local, LocalFs},
    maintenance::{Command, CommandControl, Mode},
    query::{Query, Reader},
    storage::{File, FilesystemFactory, Profile},
    write::{Batch, Writer},
};
use std::{hint::black_box, path::Path, time::Instant};

fn median_us(mut op: impl FnMut() -> Result<()>) -> Result<f64> {
    op()?;
    let mut samples = [0.0; 5];
    for sample in &mut samples {
        let start = Instant::now();
        op()?;
        *sample = start.elapsed().as_secs_f64() * 1e6;
    }
    samples.sort_unstable_by(f64::total_cmp);
    Ok(samples[2])
}

fn measure(order: &str, size: u32) -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("series");
    let mut options = trades::options();
    let file = Local.create_file(&path, &options)?;
    file.accept(Batch::durable(vec![trades::trade(0, 0)]))?;
    let prices = vec![100; size as usize];
    let mut samples = [0.0; 32];
    let total = size * 32;
    for (batch, sample) in (0..32_u32).zip(&mut samples) {
        let ids = (batch * size..(batch + 1) * size)
            .map(|id| {
                let id = u64::from(id);
                if order == "ordered" {
                    id + 1
                } else {
                    (id * 65537 + id * 28) % u64::from(total) + 1
                }
            })
            .collect::<Vec<_>>();
        let start = Instant::now();
        file.insert_columns(
            Batch::durable(vec![trades::columns(&ids, &prices)]),
            &InsertOptions::default(),
        )?;
        *sample = start.elapsed().as_secs_f64();
    }
    drop(file);
    let write = f64::from(total) / samples.iter().sum::<f64>();
    samples.sort_unstable_by(f64::total_cmp);
    let mutable = median_us(|| {
        black_box(Local.open_file(&path, &options)?);
        Ok(())
    })?;
    options.storage.read_only = true;
    let shared = median_us(|| {
        black_box(Local.open_file(&path, &options)?);
        Ok(())
    })?;
    let check = median_us(|| {
        black_box(Inspector::open(&path)?.execute(Command::Check, Mode::ReadOnly, false)?);
        Ok(())
    })?;
    let inspect = median_us(|| {
        black_box(Inspector::open(&path)?.execute(Command::Inspect, Mode::ReadOnly, false)?);
        Ok(())
    })?;
    let file = Local.open_file(&path, &options)?;
    let guard = file.snapshot()?;
    let query = Query::all(file.schema());
    let row = median_us(|| {
        let mut count = 0;
        for result in file.read(&guard, &query)? {
            black_box(result?);
            count += 1;
        }
        assert_eq!(count, total + 1);
        Ok(())
    })?;
    let column = median_us(|| {
        let mut cursor = file.scan_batches(&guard, &query, &[])?;
        let mut count = 0;
        while let Some(chunk) = cursor.next_batch()? {
            let Values::U64(ids) = chunk.data.columns[0].values else {
                return Err(Error::Corrupt);
            };
            assert_eq!(ids.first(), Some(&count));
            count += chunk.data.rows as u64;
            black_box(chunk);
        }
        assert_eq!(count, u64::from(total) + 1);
        Ok(())
    })?;
    let scale = f64::from(total + 1) * 16.0 * 1e6 / 1_048_576.0;
    println!(
        "{order} {size} {write:.0} {:.1} {:.1} {mutable:.1} {shared:.1} {inspect:.1} {check:.1} {:.2} {:.2} {}",
        samples[15] * 1e6,
        samples[30] * 1e6,
        scale / row,
        scale / column,
        path.metadata()?.len()
    );
    Ok(())
}

fn main() -> Result<()> {
    if std::env::args().nth(1).as_deref() == Some("catalog") {
        return catalog::run();
    }
    if std::env::args().nth(1).as_deref() == Some("stream") {
        return stream();
    }
    println!(
        "order batch rows/s write_p50_us write_p95_us rw_us ro_us inspect_us check_us rows_MiB/s columns_MiB/s file_bytes"
    );
    for size in [4096, 32768] {
        for order in ["ordered", "shuffled"] {
            measure(order, size)?;
        }
    }
    let dir = tempfile::tempdir()?;
    measure_sync(&dir.path().join("barriers"), &trades::options().storage)
}

fn stream() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("stream");
    let mut options = trades::options();
    let file = Local.create_file(&path, &options)?;
    let prices = vec![100; 32768];
    for frame in 0..32_u64 {
        let ids = (frame * 32768..(frame + 1) * 32768).collect::<Vec<_>>();
        file.insert_columns(
            Batch::durable(vec![trades::columns(&ids, &prices)]),
            &InsertOptions::default(),
        )?;
    }
    drop(file);
    options.storage.read_only = true;
    let file = Local.open_file(&path, &options)?;
    let q = Query::all(file.schema());
    let prepare = median_us(|| file.prepare_ordered(&file.snapshot()?))?;
    let guard = file.snapshot()?;
    file.prepare_ordered(&guard)?;
    let first = median_us(|| {
        let mut c = file.stream_batches(&guard, &q)?;
        assert_eq!(
            black_box(c.next_batch()?.ok_or(Error::Corrupt)?).data.rows,
            1024
        );
        Ok(())
    })?;
    let all = median_us(|| {
        let mut c = file.stream_batches(&guard, &q)?;
        let mut seen = 0;
        while let Some(b) = c.next_batch()? {
            let Values::U64(ids) = b.data.columns[0].values else {
                return Err(Error::Corrupt);
            };
            assert_eq!(ids[0], seen);
            seen += b.data.rows as u64;
            black_box(b);
        }
        assert_eq!(seen, 1_048_576);
        Ok(())
    })?;
    let strict = median_us(|| {
        let mut c = file.scan_batches(&guard, &q, &[])?;
        assert_eq!(
            black_box(c.next_batch()?.ok_or(Error::Corrupt)?).data.rows,
            1024
        );
        Ok(())
    })?;
    println!(
        "1048576 rows: prepare={prepare:.1} strict_first={strict:.1} stream_first={first:.1} stream_all={all:.1} us"
    );
    Ok(())
}

fn measure_sync(path: &Path, profile: &Profile) -> Result<()> {
    let file = LocalFs.create(path.to_str().ok_or(Error::Unsupported)?, profile)?;
    let mut samples = Vec::new();
    let mut buffer = vec![0; 65_536];
    for generation in 0..100_u8 {
        buffer.fill(generation);
        file.write_at(32_768 + u64::from(generation) * 65_536, &buffer)?;
        let start = Instant::now();
        file.sync_all()?;
        let data = start.elapsed();
        file.write_at(u64::from(generation % 2) * 16_384, &[generation; 120])?;
        let start = Instant::now();
        file.sync_all()?;
        samples.push((data + start.elapsed()).as_micros());
    }
    samples.sort_unstable();
    println!(
        "two syncs only: p50={} p95={} p99={} us",
        samples[49], samples[94], samples[98]
    );
    Ok(())
}
