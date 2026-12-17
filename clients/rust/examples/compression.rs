//! Write identical trades to raw and grouped files and compare the logical digests.
mod trades;
use mpblaze_base::{
    Error, Result,
    accelerators::{
        Column, ColumnarWriter, FileFactory, FileOptions, InsertOptions, LayoutHint, Values,
    },
    concurrency::Snapshots,
    engine::{Cell, Inspector, Local},
    maintenance::{Command, CommandControl, Mode},
    query::{Query, Reader},
    write::Batch,
};
use std::{path::Path, time::Instant};

const ROWS: u32 = 65_537;

fn options(grouped: bool) -> Result<FileOptions> {
    let mut opts = trades::options();
    let fields = &mut opts.schema.fields;
    fields[1].name = "fee".into();
    fields[1].nullable = true;
    let mut venue = fields[0].clone();
    venue.id = 3;
    venue.name = "venue".into();
    venue.data_type.name = "u8".into();
    fields.push(venue);
    let mut clock = fields[1].clone();
    clock.id = 4;
    clock.name = "time".into();
    clock.nullable = false;
    clock.data_type.name = "timestamp".into();
    clock.data_type.parameters = vec!["ns".into()];
    fields.push(clock);
    if grouped {
        fields[1].codecs = vec!["sparse".into()];
        fields[2].codecs = vec!["lz4".into()];
        fields[3].codecs = vec!["lz4".into(), "delta-lz4".into()];
        opts.enable_page_codecs()?;
    }
    Ok(opts)
}

struct Measurement {
    bytes: u64,
    write: f64,
    read: f64,
    check: f64,
    hash: blake3::Hash,
}

fn run(path: &Path, grouped: bool, verbose: bool) -> Result<Measurement> {
    let mut opts = options(grouped)?;
    let writer = Local.create_file(path, &opts)?;
    let ids: Vec<_> = (0..ROWS).map(u64::from).collect();
    let fees: Vec<_> = (0..ROWS)
        .map(|i| if i % 101 == 0 { 7 } else { 0 })
        .collect();
    let validity = vec![0b0111_1111; ids.len().div_ceil(8)];
    let venues = vec![3; ids.len()];
    let times: Vec<_> = (0..ROWS).map(|i| i64::from(i) * 1000).collect();
    let mut batch = trades::columns(&ids, &fees);
    batch.columns[1].validity = Some(&validity);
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
    let mut insert = InsertOptions::default();
    if grouped {
        insert.layout.push(LayoutHint::AdaptiveGranularity {
            max_rows: 1024.try_into().map_err(|_| Error::InvalidSchema)?,
            target_bytes: 32768.try_into().map_err(|_| Error::InvalidSchema)?,
        });
    }
    let start = Instant::now();
    writer.insert_columns(Batch::durable(vec![batch]), &insert)?;
    let write = start.elapsed().as_secs_f64() * 1e6;
    drop(writer);

    let tool = Inspector::open(path)?;
    let start = Instant::now();
    let report = tool.execute(Command::Check, Mode::ReadOnly, false)?;
    let check = start.elapsed().as_secs_f64() * 1e6;
    if verbose {
        for entry in report.iter().filter(|d| d.component == "pages") {
            println!("{}", entry.message);
        }
    }
    drop(tool);
    opts.storage.read_only = true;
    let reader = Local.open_file(path, &opts)?;
    let snapshot = reader.snapshot()?;
    let query = Query::all(reader.schema());
    let start = Instant::now();
    let rows = reader
        .read(&snapshot, &query)?
        .collect::<Result<Vec<_>>>()?;
    let read = start.elapsed().as_secs_f64() * 1e6;
    assert_eq!(rows.len(), ids.len());
    let mut hash = blake3::Hasher::new();
    for (i, row) in rows.iter().enumerate() {
        let mut expected = trades::trade(ids[i], fees[i]);
        if i % 8 == 7 {
            expected[1] = Cell::Null;
        }
        expected.extend([Cell::U8(3), Cell::I64(times[i])]);
        assert_eq!(*row, expected);
        hash.update(&ids[i].to_le_bytes());
        hash.update(&[u8::from(row[1] != Cell::Null)]);
        hash.update(&if row[1] == Cell::Null { 0_i64 } else { fees[i] }.to_le_bytes());
        hash.update(&[venues[i]]);
        hash.update(&times[i].to_le_bytes());
    }
    Ok(Measurement {
        bytes: path.metadata()?.len(),
        write,
        read,
        check,
        hash: hash.finalize(),
    })
}

fn median(mut times: Vec<f64>) -> f64 {
    times.sort_unstable_by(f64::total_cmp);
    times[times.len() / 2]
}

fn main() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let mode = args.next().ok_or(Error::Unsupported)?;
    if mode == "create" {
        let path = args.next().ok_or(Error::Unsupported)?;
        let result = run(Path::new(&path), true, true)?;
        println!(
            "rows={ROWS} file_bytes={} hash={}",
            result.bytes, result.hash
        );
        return Ok(());
    }
    let dir = tempfile::tempdir()?;
    let mut reference = None;
    for grouped in [false, true] {
        let name = if grouped { "grouped" } else { "raw" };
        if mode != "bench" && mode != name {
            continue;
        }
        let mut samples = Vec::new();
        for i in 0..8 {
            let path = dir.path().join(format!("{name}-{i}"));
            let sample = run(&path, grouped, i == 0)?;
            assert_eq!(sample.hash, *reference.get_or_insert(sample.hash));
            if i > 0 {
                samples.push(sample);
            }
        }
        let first = &samples[0];
        println!(
            "{name} rows={ROWS} bytes={} write_us={:.1} read_us={:.1} check_us={:.1} hash={}",
            first.bytes,
            median(samples.iter().map(|m| m.write).collect()),
            median(samples.iter().map(|m| m.read).collect()),
            median(samples.iter().map(|m| m.check).collect()),
            first.hash
        );
    }
    reference.ok_or(Error::Unsupported)?;
    Ok(())
}
