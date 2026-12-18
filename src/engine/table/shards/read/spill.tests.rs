use super::super::{
    ShardRoute,
    tests::{fixture, row},
};
use super::*;
use crate::engine::MemoryBudget;
use std::{num::NonZeroUsize, sync::atomic::Ordering};

#[test]
fn cancellation_and_corruption_discard_private_runs() -> Result<()> {
    let (_dir, table) = fixture()?;
    let schema = &table.slots[0].1.definition.schema;
    let dir = tempfile::tempdir()?;
    let work = ShardWork {
        budget: &MemoryBudget::new(1 << 20),
        sort_bytes: 1024,
        spill_directory: Some(dir.path()),
        max_spill_bytes: 1 << 20,
    };
    for cancel in [true, false] {
        let query = ShardQuery::new(vec![19_700_101], NonZeroUsize::MIN);
        let mut runs = Runs::new(&work, schema, 1)?;
        for ordinal in 0..3 {
            let position = Position {
                time: 0,
                route: ShardRoute {
                    partition: 19_700_101,
                    shard: 0,
                },
                ordinal,
            };
            runs.push(&query, position, row(1, 0, None, None))?;
        }
        let file = runs.file.as_ref().unwrap();
        assert_eq!(dir.path().read_dir()?.count(), 0);
        if cancel {
            query.cancelled.store(true, Ordering::Relaxed);
        } else {
            file.write_all_at(&[0xff], 0)?;
        }
        let result = runs.finish(&query, |_, _| panic!("unexpected output"));
        if cancel {
            assert!(matches!(result, Err(Error::Io(e)) if e.kind() == io::ErrorKind::Interrupted));
        } else {
            assert!(matches!(result, Err(Error::Corrupt)));
        }
        assert_eq!(dir.path().read_dir()?.count(), 0);
    }
    Ok(())
}

// Fault after a real write, between the first record body and its digest.
// A cancelled merge must stop before starting the second record.
struct Interrupt<'a> {
    file: File,
    query: &'a ShardQuery,
    no_space: bool,
    calls: usize,
}

impl Write for Interrupt<'_> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        self.calls += 1;
        if self.no_space && self.calls == 2 {
            return Err(rustix::io::Errno::NOSPC.into());
        }
        self.file.write_all(buf)?;
        if !self.no_space {
            self.query.cancelled.store(true, Ordering::Relaxed);
        }
        Ok(buf.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        self.file.flush()
    }
}

#[test]
fn short_merge_failure_drops_both_unlinked_files() -> Result<()> {
    use std::os::unix::fs::MetadataExt;
    let (_dir, table) = fixture()?;
    let schema = &table.slots[0].1.definition.schema;
    let dir = tempfile::tempdir()?;
    let work = ShardWork {
        budget: &MemoryBudget::new(1 << 20),
        sort_bytes: 1024,
        spill_directory: Some(dir.path()),
        max_spill_bytes: 1 << 20,
    };
    for no_space in [true, false] {
        let q = ShardQuery::new(vec![19_700_101], NonZeroUsize::MIN);
        let mut runs = Runs::new(&work, schema, 1)?;
        for ordinal in 0..3 {
            let position = Position {
                time: 0,
                route: ShardRoute {
                    partition: 19_700_101,
                    shard: 0,
                },
                ordinal,
            };
            runs.push(&q, position, row(1, 0, None, None))?;
        }
        let source = runs.file.as_ref().unwrap();
        let mut sink = Interrupt {
            file: scratch(&work)?,
            query: &q,
            no_space,
            calls: 0,
        };
        assert_eq!(source.metadata()?.nlink(), 0);
        assert_eq!(sink.file.metadata()?.nlink(), 0);
        let result = runs.merge(&q, source, &mut sink, 0..1, 1..2);
        if no_space {
            assert!(
                matches!(result, Err(Error::Io(e)) if e.raw_os_error() == Some(rustix::io::Errno::NOSPC.raw_os_error()))
            );
        } else {
            assert!(matches!(result, Err(Error::Io(e)) if e.kind() == io::ErrorKind::Interrupted));
        }
        assert_eq!(sink.calls, 2);
    }
    assert_eq!(dir.path().read_dir()?.count(), 0);
    Ok(())
}
