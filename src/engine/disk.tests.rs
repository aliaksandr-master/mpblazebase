use super::*;
#[path = "disk/import.tests.rs"]
mod imports;
use crate::storage::{Access, Capability, Filesystem, FilesystemFactory, Profile};
use std::{
    cell::{Cell, RefCell},
    fs, io,
    rc::Rc,
};

#[derive(Default, Clone)]
struct Fake(Rc<State>);

#[derive(Default)]
struct State {
    bytes: RefCell<Vec<u8>>,
    stable: RefCell<Vec<u8>>,
    operations: RefCell<Vec<&'static str>>,
    failure: Cell<Option<usize>>,
    partial: Cell<usize>,
    interrupt: Cell<bool>,
    error_once: Cell<bool>,
    unavailable_length: Cell<bool>,
    read_end: Cell<u64>,
    read_calls: Cell<usize>,
    read_bytes: Cell<usize>,
    written_bytes: Cell<usize>,
    read_limit: Cell<Option<usize>>,
}

impl Fake {
    fn step(&self, name: &'static str) -> Result<()> {
        let mut operations = self.0.operations.borrow_mut();
        operations.push(name);
        if self.0.failure.get() == Some(operations.len()) {
            return Err(io::Error::other(name).into());
        }
        Ok(())
    }

    fn restart(&self, persisted: bool) -> Result<Disk<Self>> {
        let bytes = if persisted {
            &self.0.stable
        } else {
            &self.0.bytes
        };
        let fresh = Self::default();
        fresh.0.bytes.replace(bytes.borrow().clone());
        let disk = Disk::recover(fresh)?;
        disk.visit(disk.generation(), |_| Ok(()))?;
        Ok(disk)
    }

    fn fail(&self, operation: usize, partial: usize) {
        self.0.operations.borrow_mut().clear();
        self.0.failure.set(Some(operation));
        self.0.partial.set(partial);
    }

    fn rewrite_slot_field(&self, offset: u64, field: usize, value: u64) {
        let start = usize::try_from(offset).unwrap();
        let mut bytes = self.0.bytes.borrow_mut();
        let root = &mut bytes[start..start + SLOT_BYTES];
        root[field..field + 8].copy_from_slice(&value.to_le_bytes());
        let hash = blake3::hash(&root[..SLOT_BODY]);
        root[SLOT_BODY..].copy_from_slice(hash.as_bytes());
    }
}

impl File for Fake {
    fn read_at(&self, offset: u64, buffer: &mut [u8]) -> Result<usize> {
        self.0.read_calls.set(self.0.read_calls.get() + 1);
        self.0
            .read_end
            .set(self.0.read_end.get().max(offset + buffer.len() as u64));
        if self.0.error_once.replace(false) {
            return Err(io::Error::from(io::ErrorKind::PermissionDenied).into());
        }
        if self.0.interrupt.replace(false) {
            return Err(io::Error::from(io::ErrorKind::Interrupted).into());
        }
        let bytes = self.0.bytes.borrow();
        let buf = bytes
            .get(usize::try_from(offset).unwrap()..)
            .unwrap_or_default();
        let count = buf
            .len()
            .min(buffer.len())
            .min(self.0.read_limit.get().unwrap_or(5));
        buffer[..count].copy_from_slice(&buf[..count]);
        self.0.read_bytes.set(self.0.read_bytes.get() + count);
        Ok(count)
    }

    fn write_at(&self, offset: u64, bytes: &[u8]) -> Result<()> {
        let result = self.step("write");
        let start = usize::try_from(offset).unwrap();
        let mut data = self.0.bytes.borrow_mut();
        let size = if result.is_err() {
            self.0.partial.get().min(bytes.len())
        } else {
            bytes.len()
        };
        let end = start + size;
        if data.len() < end {
            data.resize(end, 0);
        }
        data[start..end].copy_from_slice(&bytes[..size]);
        self.0.written_bytes.set(self.0.written_bytes.get() + size);
        result
    }

    fn set_len(&self, _: u64) -> Result<()> {
        panic!("unexpected resize")
    }
    fn sync_data(&self) -> Result<()> {
        self.sync_all()
    }
    fn sync_all(&self) -> Result<()> {
        self.step("file")?;
        self.0.stable.replace(self.0.bytes.borrow().clone());
        Ok(())
    }
}

impl Backend for Fake {
    fn trim_tail(&self, length: u64) -> Result<()> {
        self.step("trim")?;
        self.0
            .bytes
            .borrow_mut()
            .truncate(usize::try_from(length).unwrap());
        self.sync_all()
    }

    fn len(&self) -> Result<u64> {
        if self.0.unavailable_length.get() {
            return Err(io::Error::other("metadata unavailable").into());
        }
        Ok(self.0.bytes.borrow().len() as u64)
    }
    fn sync_parent(&self) -> Result<()> {
        self.step("parent")
    }
}

fn seeded() -> Disk<Fake> {
    let mut disk = Disk::initialize(Fake::default(), b"meta").unwrap();
    disk.append(b"first", 1).unwrap();
    disk
}

#[path = "disk/tests/frames.rs"]
mod frames;

#[path = "disk/rewrite.tests.rs"]
mod rewrite_tests;

#[test]
fn io_budget_for_append_and_lending_scan() -> Result<()> {
    use crate::{
        accelerators::Values,
        engine::{Header, data, tests::trades},
    };
    let header = Header::requested(&trades::options())?;
    let fake = Fake::default();
    fake.0.read_limit.set(Some(usize::MAX));
    let mut disk = Disk::initialize(fake.clone(), &header.encode()?)?;
    let ids: Vec<_> = (0..32_768_u64).collect();
    let prices = vec![-17; ids.len()];
    let payload = data::encode_columns(&header.schema, trades::columns(&ids, &prices))?;
    let frame_bytes = payload.len() + 40;
    for _ in 0..3 {
        fake.0.written_bytes.set(0);
        fake.0.operations.borrow_mut().clear();
        disk.append(&payload, ids.len())?;
        assert_eq!(fake.0.written_bytes.get(), frame_bytes + SLOT_BYTES);
        assert_eq!(
            *fake.0.operations.borrow(),
            ["write", "write", "write", "file", "write", "file"]
        );
        assert_eq!(fake.0.read_calls.get(), 0);
    }
    let pinned = disk.prefix();
    let mut frames = disk.frames(pinned)?;
    disk.append(&payload, ids.len())?;
    assert_eq!(fake.0.read_bytes.get(), 0);
    let mut batch = data::FrameBatch::default();
    for index in 1..=3 {
        assert!(frames.advance()?);
        let bytes = frames.payload();
        assert_eq!(batch.load(&header.schema, bytes)?, ids.len());
        let mut start = 0;
        while !batch.exhausted() {
            let rows = batch.batch(bytes)?.data;
            let end = start + rows.rows;
            let Values::U64(keys) = rows.columns[0].values else {
                panic!()
            };
            let Values::I64(values) = rows.columns[1].values else {
                panic!()
            };
            assert_eq!(keys, &ids[start..end]);
            assert_eq!(values, &prices[start..end]);
            if cfg!(target_endian = "little") {
                for ptr in [keys.as_ptr().cast(), values.as_ptr().cast()] {
                    assert!(bytes.as_ptr_range().contains(&ptr));
                }
            }
            for col in rows.columns {
                assert!(
                    bytes
                        .as_ptr_range()
                        .contains(&col.validity.unwrap().as_ptr())
                );
            }
            start = end;
        }
        assert_eq!(start, ids.len());
        assert_eq!(fake.0.read_bytes.get(), index * frame_bytes);
        assert!(fake.0.read_calls.get() <= 2 * index);
    }
    assert!(!frames.advance()?);
    assert_eq!(fake.0.read_end.get(), pinned.end);
    assert_eq!(fake.0.read_bytes.get(), 3 * frame_bytes);
    Ok(())
}

#[test]
#[ignore = "CPU controls for the dist I/O benchmark"]
fn measure_write_cpu() -> Result<()> {
    use crate::engine::{Header, data, tests::trades};
    use std::{hint::black_box, time::Instant};

    let header = Header::requested(&trades::options())?;
    let disk = Disk::initialize(Fake::default(), &header.encode()?)?;
    for rows in [4096, 32768] {
        let ids = (0..rows).map(|id| id as u64).collect::<Vec<_>>();
        let prices = vec![100; rows];
        let expected = data::encode_columns(&header.schema, trades::columns(&ids, &prices))?;
        let digest = disk.prefix().next(&expected)?.hash;
        // Measure the pipeline without a device. The last control traverses
        // the already prepared pages and frame with both v2 integrity checks.
        let mut times = [Vec::new(), Vec::new(), Vec::new(), Vec::new(), Vec::new()];
        for i in 0..=96 {
            let parts = if i % 2 == 0 { 1 } else { 16 };
            let columns = ids
                .chunks(rows / parts)
                .zip(prices.chunks(rows / parts))
                .map(|(x, y)| trades::columns(x, y))
                .collect();
            let start = Instant::now();
            let plan = data::ColumnPlan::new(&header.schema, black_box(columns))?;
            let validation = start.elapsed();
            let payload = plan.encode()?;
            let encoded = start.elapsed();
            let next = disk.prefix().next(&payload)?;
            let total = start.elapsed();
            assert_eq!(next.hash, digest);
            assert_eq!(payload, expected);
            let control = Instant::now();
            let count = data::validate_payload(&header.schema, black_box(&expected))?;
            let reference = disk.prefix().next(&expected)?;
            let verified = control.elapsed();
            assert_eq!(count, rows);
            assert_eq!(reference.hash, digest);
            if i > 0 {
                times[0].push(validation);
                times[1].push(encoded.checked_sub(validation).unwrap());
                times[2].push(total.checked_sub(encoded).unwrap());
                times[3].push(total);
                times[4].push(verified);
            }
        }
        for (name, mut samples) in [
            "validate",
            "encode_pages",
            "frame_hash",
            "write_cpu",
            "verify_cpu",
        ]
        .into_iter()
        .zip(times)
        {
            samples.sort_unstable();
            println!(
                "rows={rows} {name} n=96 p50_us={:.3} p95_us={:.3}",
                samples[47].as_secs_f64() * 1e6,
                samples[91].as_secs_f64() * 1e6
            );
        }
    }
    Ok(())
}

#[test]
fn create_and_reopen_require_the_file_and_parent_barriers() {
    for stop in 1..=4 {
        let fake = Fake::default();
        fake.fail(stop, 1);
        assert!(Disk::initialize(fake.clone(), b"meta").is_err());
        if stop <= 2 {
            assert!(matches!(fake.restart(false), Err(Error::Corrupt)));
        }
    }
    let fake = Fake::default();
    Disk::initialize(fake.clone(), b"meta").unwrap();
    assert_eq!(
        *fake.0.operations.borrow(),
        ["write", "write", "file", "parent"]
    );
    let initial = fake.restart(true).unwrap();
    assert_eq!(initial.generation(), 0);
    let report = initial.root_diagnostics();
    assert_eq!(report.len(), 2);
    assert_eq!(report[1].message, "slot=1 empty");
    for stop in 1..=2 {
        fake.fail(stop, 0);
        assert!(
            Disk::recover(fake.clone())
                .unwrap()
                .confirm_recovery()
                .is_err()
        );
    }
    fake.fail(3, 0);
    Disk::recover(fake.clone())
        .unwrap()
        .confirm_recovery()
        .unwrap();
    assert_eq!(*fake.0.operations.borrow(), ["file", "parent"]);
    fake.fail(1, 0);
    Disk::recover(fake.clone()).unwrap();
    assert!(fake.0.operations.borrow().is_empty());
}

#[test]
fn rejected_opens_never_confirm_an_unverified_root() -> Result<()> {
    use crate::engine::{Header, tests::trades, validate_open};
    let expected = Header::requested(&trades::options())?;
    let fake = Fake::default();
    let disk = Disk::initialize(fake.clone(), &expected.encode()?)?;
    fake.fail(3, 0);
    let mut other = Header::requested(&trades::options())?;
    other.partition += 1;
    assert!(matches!(
        validate_open(&disk, &other, false),
        Err(Error::ContractMismatch)
    ));
    validate_open(&disk, &expected, true)?;
    assert!(fake.0.operations.borrow().is_empty());
    validate_open(&disk, &expected, false)?;
    assert_eq!(*fake.0.operations.borrow(), ["file", "parent"]);
    for stop in 1..=2 {
        fake.fail(stop, 0);
        assert!(matches!(
            validate_open(&disk, &expected, false),
            Err(Error::Io(_))
        ));
    }
    Ok(())
}

#[test]
fn open_and_inspect_only_read_metadata_even_with_a_committed_body() -> Result<()> {
    use crate::engine::{Header, data, inspect_usage, tests::trades, validate_open, verify};
    let expected = Header::requested(&trades::options())?;
    let fake = Fake::default();
    let mut disk = Disk::initialize(fake.clone(), &expected.encode()?)?;
    let payload = data::encode(&expected.schema, &[trades::trade(2, 7)])?;
    disk.append(&payload, 1)?;
    disk.append(&payload, 1)?;
    let end = usize::try_from(disk.prefix().end).unwrap();
    fake.0.bytes.borrow_mut()[end - 1] ^= 1;
    fake.0.operations.borrow_mut().clear();
    let recovered = Disk::recover(fake.clone())?;
    let (header, usage) = validate_open(&recovered, &expected, true)?;
    assert_eq!((usage.rows, usage.bytes), (2, 2 * payload.len()));
    assert_eq!(inspect_usage(&recovered, &header)?, usage);
    assert!(fake.0.operations.borrow().is_empty());
    assert_eq!(validate_open(&recovered, &expected, false)?.1, usage);
    assert_eq!(recovered.generation(), 2);
    assert_eq!(*fake.0.operations.borrow(), ["file", "parent"]);
    assert_eq!(fake.0.read_end.get(), disk.initial.end);
    assert!(matches!(verify(&recovered, &header), Err(Error::Corrupt)));
    assert_eq!(fake.0.read_end.get(), disk.prefix().end);
    Ok(())
}

#[test]
fn writer_rejects_impossible_usage_before_sync_and_check_detects_plausible_mismatch() -> Result<()>
{
    use crate::engine::{Header, data, tests::trades, validate_open, verify};
    let expected = Header::requested(&trades::options())?;
    let fake = Fake::default();
    let mut disk = Disk::initialize(fake.clone(), &expected.encode()?)?;
    let payload = data::encode(&expected.schema, &[trades::trade(2, 7)])?;
    disk.append(&payload, 2)?;
    let recovered = Disk::recover(fake.clone())?;
    validate_open(&recovered, &expected, true)?;
    assert!(matches!(verify(&recovered, &expected), Err(Error::Corrupt)));

    let max = data::MAX_CELLS / expected.schema.fields.len();
    for rows in [max, max + 1] {
        let root = Root {
            rows: rows as u64,
            ..disk.root
        };
        fake.write_at(STRIDE, &root.slot(disk.initial.hash))?;
        fake.0.operations.borrow_mut().clear();
        let recovered = Disk::recover(fake.clone())?;
        let result = validate_open(&recovered, &expected, false);
        if rows == max {
            assert_eq!(result?.1.rows, max);
        } else {
            assert!(matches!(result, Err(Error::Corrupt)));
            assert!(fake.0.operations.borrow().is_empty());
        }
    }
    Ok(())
}

#[test]
fn pinned_prefix_rejects_a_different_valid_chain_at_the_same_offset() -> Result<()> {
    let mut disk = seeded();
    let pinned = disk.prefix();
    disk.append(b"second", 1)?;
    disk.append(b"third", 1)?;
    assert!(matches!(
        disk.visit_prefix(
            Prefix {
                generation: 4,
                ..pinned
            },
            |_, _| Ok(())
        ),
        Err(Error::InvalidSnapshot)
    ));
    disk.visit_prefix(pinned, |_, payload| {
        assert_eq!(payload, b"first");
        Ok(())
    })?;
    assert_eq!(disk.file.0.read_end.get(), pinned.end);
    let mut other = Disk::initialize(Fake::default(), b"meta")?;
    other.append(b"other", 1)?;
    assert_eq!(other.prefix().end, pinned.end);
    let start = usize::try_from(disk.initial.end).unwrap();
    disk.file
        .write_at(disk.initial.end, &other.file.0.bytes.borrow()[start..])?;
    assert!(matches!(
        disk.visit_prefix(pinned, |_, _| Ok(())),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn generation_zero_must_match_the_initial_prefix() -> Result<()> {
    let disk = Disk::initialize(Fake::default(), b"meta")?;
    let initial = disk.initial;
    for root in [
        Root {
            prefix: Prefix {
                hash: [0; 32],
                ..initial
            },
            ..disk.root
        },
        Root {
            prefix: Prefix {
                end: initial.end + 1,
                ..initial
            },
            ..disk.root
        },
        Root {
            rows: 1,
            ..disk.root
        },
    ] {
        disk.file.write_at(0, &root.slot(initial.hash))?;
        assert!(matches!(
            Root::newest(disk.file.as_ref(), initial, u64::MAX, disk.header()),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn checksummed_root_requires_an_exact_extent_and_nonempty_frames() -> Result<()> {
    assert_eq!(
        (VERSION, SLOT_BYTES, SLOT_BODY, FRAME_OVERHEAD),
        (2, 136, 104, 40)
    );
    let mut disk = Disk::initialize(Fake::default(), b"meta")?;
    let initial = disk.initial;
    for rows in [0, 1_000_001] {
        assert!(matches!(disk.append(b"x", rows), Err(Error::Unsupported)));
    }
    disk.append(b"x", 1_000_000)?;
    assert_eq!(
        Disk::recover(disk.file.as_ref().clone())?.usage()?.rows,
        1_000_000
    );
    let root = disk.root;
    let slot = root.slot(initial.hash);
    assert_eq!(&slot[88..96], &1_000_000u64.to_le_bytes());
    assert_eq!(&slot[96..104], &1u64.to_le_bytes());
    assert_eq!(&slot[104..], blake3::hash(&slot[..104]).as_bytes());
    for payload_bytes in [0, 1, FRAME_LIMIT, FRAME_LIMIT + 1] {
        let end = initial.end + FRAME_OVERHEAD + payload_bytes;
        let prefix = Prefix { end, ..root.prefix };
        let candidate = Root {
            prefix,
            payload_bytes,
            ..root
        };
        disk.file.write_at(STRIDE, &candidate.slot(initial.hash))?;
        let result = Root::newest(disk.file.as_ref(), initial, end, disk.header());
        if matches!(payload_bytes, 1 | FRAME_LIMIT) {
            assert_eq!(result?.0.payload_bytes, payload_bytes);
        } else {
            assert!(matches!(result, Err(Error::Corrupt)));
        }
    }
    for bad in [
        Root { rows: 0, ..root },
        Root {
            rows: 1_000_001,
            ..root
        },
        Root {
            payload_bytes: 2,
            ..root
        },
        Root {
            payload_bytes: u64::MAX,
            ..root
        },
        Root {
            prefix: Prefix {
                generation: u64::MAX,
                ..root.prefix
            },
            ..root
        },
    ] {
        disk.file.write_at(STRIDE, &bad.slot(initial.hash))?;
        assert!(matches!(
            Root::newest(disk.file.as_ref(), initial, u64::MAX, disk.header()),
            Err(Error::Corrupt)
        ));
    }
    assert!(matches!(
        Root {
            rows: u64::MAX,
            ..root
        }
        .next(b"x", 1),
        Err(Error::OutOfSpace)
    ));
    assert!(matches!(
        Root {
            payload_bytes: u64::MAX,
            ..root
        }
        .next(b"x", 1),
        Err(Error::OutOfSpace)
    ));
    Ok(())
}

#[test]
fn failed_metadata_read_blocks_recovery_and_live_scans() {
    let disk = seeded();
    disk.file.0.unavailable_length.set(true);
    assert!(matches!(
        disk.visit(1, |_| panic!("unexpected row")),
        Err(Error::Io(_))
    ));
    assert!(matches!(
        Disk::recover(disk.file.as_ref().clone()),
        Err(Error::Io(_))
    ));
}

#[test]
fn truncation_after_open_never_delivers_a_partial_scan() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("truncated");
    let mut disk = Disk::create(&path, b"meta")?;
    disk.append(b"first", 1)?;
    disk.append(b"second", 1)?;
    let external = fs::OpenOptions::new().write(true).open(&path)?;
    external.set_len(external.metadata()?.len() - 1)?;
    assert!(matches!(
        disk.visit(2, |_| panic!("unexpected row")),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn interrupted_second_append_exposes_exactly_one_complete_prefix() {
    for (index, size) in [8, 6, 32, 0, SLOT_BYTES, 0].into_iter().enumerate() {
        for partial in 0..=size {
            let mut disk = seeded();
            disk.file.fail(index + 1, partial);
            let error = disk.append(b"second", 1).unwrap_err();
            assert_eq!(matches!(error, Error::UnknownOutcome), index >= 4);
            assert_eq!(disk.generation(), 1);
            assert_eq!(disk.file.restart(true).unwrap().generation(), 1);
            let recovered = disk.file.restart(false).unwrap();
            let complete = index == 5 || (index == 4 && partial == SLOT_BYTES);
            assert_eq!(recovered.generation(), if complete { 2 } else { 1 });
            let mut rows = Vec::new();
            recovered
                .visit(recovered.generation(), |payload| {
                    rows.push(payload.to_vec());
                    Ok(())
                })
                .unwrap();
            let mut expected = vec![b"first".to_vec()];
            if complete {
                expected.push(b"second".to_vec());
            }
            assert_eq!(rows, expected);
        }
    }
    let mut disk = seeded();
    disk.file.0.operations.borrow_mut().clear();
    disk.append(b"second", 1).unwrap();
    assert_eq!(
        *disk.file.0.operations.borrow(),
        ["write", "write", "write", "file", "write", "file"]
    );
    assert_eq!(disk.file.restart(true).unwrap().generation(), 2);
}

#[test]
fn positioned_io_retries_interrupts_and_short_transfers() {
    let disk = seeded();
    disk.file.0.interrupt.set(true);
    let recovered = Disk::recover(disk.file.as_ref().clone()).unwrap();
    assert_eq!(recovered.header(), b"meta");
    let mut bytes = vec![];
    let mut interrupted = true;
    local::write_all(50, b"any payload", |at, src| {
        if std::mem::take(&mut interrupted) {
            return Err(io::ErrorKind::Interrupted.into());
        }
        assert_eq!(at, 50 + bytes.len() as u64);
        let n = src.len().min(2);
        bytes.extend_from_slice(&src[..n]);
        Ok(n)
    })
    .unwrap();
    assert_eq!(bytes, b"any payload");
    assert!(
        matches!(local::write_all(1, b"x", |_, _| Ok(0)), Err(Error::Io(e)) if e.kind() == io::ErrorKind::WriteZero)
    );
    assert!(matches!(
        local::write_all(u64::MAX, b"x", |_, _| panic!()),
        Err(Error::OutOfSpace)
    ));
    let mut buf = vec![0; usize::try_from(disk.root.prefix.end).unwrap() + 1];
    assert!(matches!(
        read(disk.file.as_ref(), 0, &mut buf),
        Err(Error::Corrupt)
    ));
}

#[test]
fn committed_data_and_header_damage_never_select_the_old_root() {
    let mut disk = seeded();
    let start = usize::try_from(disk.root.prefix.end).unwrap();
    disk.append(b"second", 1).unwrap();
    let data = &disk.file.0.bytes;
    let original = data.borrow().clone();
    let header = usize::try_from(HEADER).unwrap();
    for pos in header..original.len() {
        data.borrow_mut()[pos] ^= 0x80;
        assert!(
            matches!(disk.file.restart(false), Err(Error::Corrupt)),
            "bad byte {pos}"
        );
        data.borrow_mut()[pos] ^= 0x80;
    }
    for len in (header..original.len()).rev() {
        data.borrow_mut().truncate(len);
        assert!(
            matches!(disk.file.restart(false), Err(Error::Corrupt)),
            "length {len}"
        );
    }
    data.replace(original);
    for size in [0, FRAME_LIMIT + 1, u64::MAX] {
        data.borrow_mut()[start..start + 8].copy_from_slice(&size.to_le_bytes());
        assert!(matches!(disk.file.restart(false), Err(Error::Corrupt)));
    }
    assert!(matches!(
        disk.visit(3, |_| Ok(())),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        disk.visit(1, |_| Err(Error::ContractMismatch)),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(disk.append(b"", 1), Err(Error::Unsupported)));
    assert!(matches!(
        Prefix {
            generation: u64::MAX,
            ..disk.prefix()
        }
        .next(b"a"),
        Err(Error::OutOfSpace)
    ));
    assert!(matches!(
        Prefix {
            end: i64::MAX as u64,
            ..disk.prefix()
        }
        .next(b"a"),
        Err(Error::OutOfSpace)
    ));
}

#[test]
fn checksummed_but_invalid_root_and_header_are_not_interrupted_writes() {
    let disk = seeded();
    let data = &disk.file.0.bytes;
    let original = data.borrow().clone();
    for (field, value) in [
        (0, 0),
        (8, 1),
        (8, disk.initial.end),
        (8, disk.root.prefix.end + 1),
        (16, 1),
        (24, 0),
        (56, 0),
    ] {
        disk.file.rewrite_slot_field(STRIDE, field, value);
        let err = disk.file.restart(false).err().unwrap();
        if field == 16 {
            assert!(matches!(err, Error::Unsupported));
        } else {
            assert!(matches!(err, Error::Corrupt));
        }
        data.replace(original.clone());
    }
    let header = usize::try_from(HEADER).unwrap();
    let digest = usize::try_from(disk.initial.end - DIGEST).unwrap();
    data.borrow_mut()[header + 8] = 1;
    let hash = blake3::hash(&data.borrow()[header..digest]);
    data.borrow_mut()[digest..digest + 32].copy_from_slice(hash.as_bytes());
    assert!(matches!(disk.file.restart(false), Err(Error::Unsupported)));
    data.replace(original);
    data.borrow_mut()[..header].fill(0);
    assert!(matches!(disk.file.restart(false), Err(Error::Corrupt)));
}

#[test]
fn both_slots_must_match_their_identity_but_only_the_newest_sets_requirements() -> Result<()> {
    let mut disk = seeded();
    disk.append(b"second", 1)?;
    let file = disk.file.as_ref();
    file.rewrite_slot_field(STRIDE, 16, 1);
    assert_eq!(Disk::recover(file.clone())?.generation(), 2);
    file.rewrite_slot_field(0, 16, 1);
    assert!(matches!(
        Disk::recover(file.clone()),
        Err(Error::Unsupported)
    ));
    file.rewrite_slot_field(0, 16, 0);
    file.rewrite_slot_field(STRIDE, 24, 0);
    assert!(matches!(Disk::recover(file.clone()), Err(Error::Corrupt)));
    file.write_at(STRIDE, &disk.root.slot(disk.initial.hash))?;
    assert!(matches!(Disk::recover(file.clone()), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn local_profile_rejects_unsupported_modes_without_creating_a_file() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("store");
    let name = path.to_str().unwrap();
    for (access, profile, read_only) in [
        (Access::Direct, "local", false),
        (Access::Mmap, "local", false),
        (Access::Auto, "other", false),
        (Access::Positioned, "local", true),
    ] {
        let settings = Profile {
            name: profile.into(),
            access,
            read_only,
        };
        assert!(matches!(
            LocalFs.create(name, &settings),
            Err(Error::Unsupported)
        ));
    }
    assert!(matches!(
        Disk::create(&path, &vec![0; usize::try_from(HEADER_LIMIT + 1).unwrap()]),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        Disk::create(Path::new(&format!("{name}/")), b"x"),
        Err(Error::Unsupported)
    ));
    assert!(!path.exists());
    assert!(
        LocalFs
            .capabilities(path.join("missing").to_str().unwrap())
            .is_err()
    );
}

#[test]
fn raw_positioned_access_and_shared_exclusive_locks() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("store");
    let name = path.to_str().unwrap();
    let mut profile = Profile {
        name: "local".into(),
        access: Access::Auto,
        read_only: false,
    };
    let caps = LocalFs.capabilities(name)?;
    assert!(matches!(
        caps.as_slice(),
        [
            Capability::Positioned,
            Capability::SyncData,
            Capability::SyncAll,
            Capability::DurablePublication
        ]
    ));
    let file = LocalFs.create(name, &profile)?;
    assert!(
        matches!(LocalFs.create(name, &profile), Err(Error::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists)
    );
    assert!(matches!(LocalFs.open(name, &profile), Err(Error::Conflict)));
    file.set_len(8)?;
    file.set_len(8)?;
    assert!(matches!(file.set_len(7), Err(Error::Unsupported)));
    file.write_at(4, b"data")?;
    file.sync_data()?;
    file.sync_all()?;
    LocalFs.sync_parent(name)?;
    assert_eq!(LocalFs.capabilities(name)?.len(), caps.len());
    profile.read_only = true;
    profile.access = Access::Positioned;
    assert!(matches!(LocalFs.open(name, &profile), Err(Error::Conflict)));
    drop(file);
    let reader = LocalFs.open(name, &profile)?;
    let reader2 = LocalFs.open(name, &profile)?;
    assert!(matches!(
        LocalFile::open(&path, false),
        Err(Error::Conflict)
    ));
    let mut actual = [0; 8];
    assert_eq!(reader.read_at(4, &mut actual)?, 4);
    assert_eq!(&actual[..4], b"data");
    assert_eq!(reader2.read_at(8, &mut actual)?, 0);
    assert!(reader2.read_at(u64::MAX, &mut actual).is_err());
    assert!(reader2.write_at(0, b"oops").is_err());
    assert!(reader2.set_len(10).is_err());
    assert!(reader2.sync_all().is_err());
    assert!(reader2.sync_data().is_err());
    assert!(
        LocalFs
            .sync_parent(path.join("missing/new").to_str().unwrap())
            .is_err()
    );
    assert_eq!(
        LocalFs.capabilities(temp.path().to_str().unwrap())?.len(),
        1
    );
    Ok(())
}

#[test]
fn locked_writer_hides_a_pending_root_until_drop() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("store");
    let mut writer = Disk::create(&path, b"meta")?;
    writer.append(b"first", 1)?;
    let mut frames = writer.frames(writer.prefix())?;
    let pending = writer.root.next(b"second", 1)?;
    writer
        .file
        .write_at(0, &pending.slot(writer.initial.hash))?;
    assert!(matches!(Disk::open(&path, true), Err(Error::Conflict)));
    assert!(matches!(Disk::open(&path, false), Err(Error::Conflict)));
    drop(writer);
    assert!(matches!(Disk::open(&path, false), Err(Error::Conflict)));
    assert!(frames.advance()?);
    assert_eq!(frames.payload(), b"first");
    drop(frames);
    assert!(matches!(Disk::open(&path, true), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn torn_slot_and_orphan_tail_survive_read_only_open_without_repairs() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("store");
    let mut disk = Disk::create(&path, b"meta")?;
    disk.append(b"first", 1)?;
    disk.append(b"orphaned second append", 1)?;
    disk.file.write_at(0, &[0; 12])?;
    drop(disk);
    let before = fs::read(&path)?;
    let reader = Disk::open(&path, true)?;
    assert_eq!(reader.generation(), 1);
    reader.visit(1, |payload| {
        assert_eq!(payload, b"first");
        Ok(())
    })?;
    drop(reader);
    assert_eq!(fs::read(&path)?, before);
    let mut writer = Disk::open(&path, false)?;
    writer.append(b"two", 1)?;
    writer.append(b"three", 1)?;
    writer.sync_data()?;
    drop(writer);
    let disk = Disk::open(&path, true)?;
    assert_eq!(disk.generation(), 3);
    let mut seen = Vec::new();
    disk.visit(2, |payload| {
        seen.extend_from_slice(payload);
        Ok(())
    })?;
    assert_eq!(seen, b"firsttwo");
    disk.visit(3, |_| Ok(()))
}

#[test]
fn lengths_and_permanent_read_errors_are_checked_before_retry() -> Result<()> {
    assert_eq!((HEADER_LIMIT, FRAME_LIMIT), (1_048_576, 67_108_864));
    let disk = seeded();
    let file = disk.file.as_ref();
    let at = disk.initial.end + 8;
    let bound = disk.root.prefix.end;
    let mut scratch = Vec::new();
    body(file, at, 5, 5, bound, &mut scratch)?;
    assert_eq!(scratch, b"first");
    assert!(matches!(
        body(file, at, 5, 4, bound, &mut scratch),
        Err(Error::Corrupt)
    ));
    assert!(matches!(
        body(file, at, 5, 6, bound - 1, &mut scratch),
        Err(Error::Corrupt)
    ));
    assert!(matches!(
        body(file, u64::MAX, 5, 6, bound, &mut scratch),
        Err(Error::Corrupt)
    ));
    file.0.error_once.set(true);
    assert!(
        matches!(read(file,0,&mut [0;1]),Err(Error::Io(e)) if e.kind()==io::ErrorKind::PermissionDenied)
    );
    let mut fail = true;
    let result = local::write_all(0, b"test", |_, bytes| {
        if std::mem::take(&mut fail) {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        Ok(bytes.len())
    });
    assert!(matches!(result,Err(Error::Io(e)) if e.kind()==io::ErrorKind::PermissionDenied));
    Ok(())
}

#[test]
fn format_boundaries_and_sync_failure() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("max-header");
    let header = vec![42; 1_048_576];
    let disk = Disk::create(&path, &header)?;
    assert_eq!(disk.initial.end, 32_768 + 24 + 1_048_576 + 32);
    drop(disk);
    assert_eq!(Disk::open(&path, true)?.header(), header);
    let disk = seeded();
    disk.file.fail(1, 0);
    assert!(matches!(disk.sync_data(), Err(Error::Io(_))));
    let bytes = vec![0u8; 67_108_865];
    assert!(matches!(
        disk.prefix().next(&bytes),
        Err(Error::Unsupported)
    ));
    assert_eq!(
        disk.prefix().next(&bytes[..67_108_864])?.end,
        disk.root.prefix.end + 67_108_904
    );
    Ok(())
}

#[test]
fn prefix_does_not_read_past_its_length_word() {
    for remaining in [0, 7, 8] {
        let mut disk = seeded();
        disk.root.prefix.end = disk.initial.end + remaining;
        disk.file.0.error_once.set(true);
        let result = disk.visit(1, |_| Ok(()));
        if remaining < 8 {
            assert!(matches!(result, Err(Error::Corrupt)));
        } else {
            assert!(matches!(result, Err(Error::Io(_))));
        }
    }
}

#[test]
fn check_reconciles_the_spare_root_with_the_same_chain() -> Result<()> {
    use crate::engine::{Header, data, tests::trades, validate_open, verify};
    let header = Header::requested(&trades::options())?;
    let fake = Fake::default();
    let mut disk = Disk::initialize(fake.clone(), &header.encode()?)?;
    let payload = data::encode(&header.schema, &[trades::trade(2, 7)])?;
    for generation in 0..=3 {
        let spare = disk.root;
        disk.append(&payload, 1)?;
        let offset = generation % 2 * STRIDE;
        let mut wrong_hash = spare;
        wrong_hash.prefix.hash[0] ^= 1;
        for bad in [
            wrong_hash,
            Root {
                rows: spare.rows + 1,
                ..spare
            },
            Root {
                payload_bytes: spare.payload_bytes + 1,
                ..spare
            },
            Root {
                prefix: Prefix {
                    end: spare.prefix.end + 1,
                    ..spare.prefix
                },
                ..spare
            },
        ] {
            fake.write_at(offset, &bad.slot(disk.initial.hash))?;
            let reopened = Disk::recover(fake.clone())?;
            validate_open(&reopened, &header, true)?;
            assert!(matches!(verify(&reopened, &header), Err(Error::Corrupt)));
        }
        fake.write_at(offset, &spare.slot(disk.initial.hash))?;
        verify(&Disk::recover(fake.clone())?, &header)?;
    }
    fake.rewrite_slot_field(STRIDE, 0, 1);
    assert!(matches!(
        verify(&Disk::recover(fake)?, &header),
        Err(Error::Corrupt)
    ));
    Ok(())
}
