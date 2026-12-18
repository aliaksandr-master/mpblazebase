use super::*;
use crate::{
    accelerators::{FileFactory, Values},
    engine::{Local, tests::trades},
    write::{Batch, Writer},
};
use std::num::NonZeroUsize;

#[test]
fn shared_admission_evicts_only_as_needed() -> Result<()> {
    let budget = MemoryBudget::new(1_000_000);
    let pool = Pages {
        namespace: Arc::new(()),
        limit: 1_000_000,
        budget: budget.clone(),
    };
    let stamp = (1, 2, 3);
    for i in 0..257 {
        pool.store(stamp, i, &[1, 2]);
    }
    pool.store(stamp, 1, &[1, 2]);
    assert_eq!(budget.stats().evictions, 1);
    assert_eq!(pool.lookup(stamp, 0, 2), None);
    assert_eq!(pool.lookup(stamp, 1, 2), Some(vec![1, 2]));
    assert_eq!(pool.lookup((1, 3, 3), 1, 2), None);
    assert!(matches!(
        budget.reserve(usize::MAX),
        Err(Error::Backpressure)
    ));
    assert_eq!(budget.stats().evictions, 1);
    let all = budget.reserve(1_000_000)?;
    assert_eq!(budget.stats().evictions, 257);
    pool.store(stamp, 1, &[1]);
    assert_eq!(budget.stats().cached, 0);
    std::thread::scope(|scope| {
        let clone = budget.clone();
        scope.spawn(move || assert!(matches!(clone.reserve(1), Err(Error::Backpressure))));
    });
    drop(all);
    assert_eq!(budget.used(), 0);
    assert_eq!(budget.peak(), 1_000_000);
    Ok(())
}

fn ids(snapshot: &ManagedSnapshot<'_>, query: &Query) -> Result<Vec<u64>> {
    let mut cursor = snapshot.cursor(query, &[])?;
    assert!(!cursor.diagnostics().is_empty());
    let mut ids = Vec::new();
    while let Some(batch) = cursor.next_batch()? {
        let Values::U64(values) = &batch.data.columns[0].values else {
            return Err(Error::Corrupt);
        };
        ids.extend_from_slice(values);
    }
    Ok(ids)
}

#[test]
fn private_cache_tracks_the_pin_and_detects_rewrites() -> Result<()> {
    use std::os::unix::fs::FileExt;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let file = Local.create_file(&path, &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(3, 20)]))?;
    let budget = MemoryBudget::new(2_000_000);
    let mut query = Query::all(file.schema());
    query.index = Some("pages".into());
    let first = file.managed_snapshot(&budget, 4096)?;
    assert_eq!(ids(&first, &query)?, [3]);
    assert_eq!(budget.stats().misses, 2);
    assert_eq!(ids(&first, &query)?, [3]);
    assert_eq!(budget.stats().hits, 2);
    file.accept(Batch::durable(vec![trades::trade(1, 99)]))?;
    let next = file.managed_snapshot(&budget, 4096)?;
    assert_eq!(ids(&next, &query)?, [1, 3]);
    assert_eq!(ids(&first, &query)?, [3]);
    assert_eq!(budget.stats().hits, 2);
    let page = &file.catalog(&first.guard)?.pages[0].block;
    let raw = std::fs::OpenOptions::new().write(true).open(path)?;
    raw.write_all_at(&[0xff], page.offset)?;
    // Also change file length, independent of filesystem timestamp resolution.
    raw.set_len(raw.metadata()?.len() + 1)?;
    assert!(matches!(ids(&first, &query), Err(Error::Corrupt)));
    drop((next, first));
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn cursors_share_admission_and_release_on_failure_and_cancel() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    for chunk in 0..4 {
        file.accept(Batch::durable(
            (0..1024)
                .map(|id| trades::trade(id * 4 + chunk, 1))
                .collect(),
        ))?;
    }
    let mut query = Query::all(file.schema());
    query.index = Some("pages".into());
    assert!(matches!(
        file.managed_snapshot(&MemoryBudget::new(1), 0),
        Err(Error::Backpressure)
    ));
    let probe = MemoryBudget::new(usize::MAX);
    let pin = file.managed_snapshot(&probe, 0)?;
    let cost = probe.used();
    let hints = [ScanHint::Parallel {
        max_workers: NonZeroUsize::new(4).unwrap(),
    }];
    let budget = MemoryBudget::new(cost * 2);
    let snapshot = file.managed_snapshot(&budget, 0)?;
    let cursor = snapshot.cursor(&query, &[])?;
    assert!(matches!(
        snapshot.cursor(&query, &[]),
        Err(Error::Backpressure)
    ));
    drop(cursor);
    assert!(matches!(
        snapshot.cursor(&query, &hints),
        Err(Error::Backpressure)
    ));
    assert_eq!(budget.used(), cost);
    let mut bad = Query::all(file.schema());
    bad.projection.clear();
    assert!(matches!(
        snapshot.cursor(&bad, &[]),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(budget.used(), cost);
    drop(snapshot);
    assert_eq!(budget.used(), 0);
    let mut worker = pin.cursor(&query, &hints)?;
    assert!(worker.next_batch()?.is_some());
    let metrics = worker.metrics().unwrap();
    assert_eq!(metrics.workers, 1);
    assert_eq!(metrics.prefetch_requests, 0);
    worker.cancel();
    assert!(worker.next_batch()?.is_none());
    drop(worker);
    assert_eq!(probe.used(), cost);
    assert_eq!(probe.stats().cached, 0);
    Ok(())
}

#[test]
fn local_capacity_and_zero_cache_do_not_change_results() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(5, 1)]))?;
    let budget = MemoryBudget::new(1_000_000);
    let mut query = Query::all(file.schema());
    query.index = Some("pages".into());
    for bytes in [0, 1, size_of::<Entry>() + 9] {
        let pin = file.managed_snapshot(&budget, bytes)?;
        assert_eq!(ids(&pin, &query)?, [5]);
        assert!(budget.stats().cached <= bytes);
    }
    assert_eq!(budget.stats().evictions, 1);
    assert_eq!(budget.used(), 0);
    Ok(())
}

#[test]
fn managed_queue_competes_with_reads_and_releases_after_drain() -> Result<()> {
    use crate::engine::{Buffered, QueueOptions, QueueTuning};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("journal");
    let config = QueueOptions::default();
    let tuning = QueueTuning {
        idle_delay: config.max_delay,
        workers: 2,
    };
    let budget = MemoryBudget::new(config.queue_bytes);
    let options = trades::options();
    let other = Local.create_file(&dir.path().join("strict"), &options)?;
    let pin = other.managed_snapshot(&budget, 0)?;
    assert!(matches!(
        Buffered::create_managed(&path, &options, config, tuning, &budget),
        Err(Error::Backpressure)
    ));
    assert!(!path.exists());
    drop(pin);
    let writer = Buffered::create_managed(&path, &options, config, tuning, &budget)?;
    assert_eq!(budget.used(), config.queue_bytes);
    assert!(matches!(
        other.managed_snapshot(&budget, 0),
        Err(Error::Backpressure)
    ));
    writer.accept(Batch::durable(vec![trades::trade(2, 1)]))?;
    writer.shutdown()?;
    drop(writer);
    assert_eq!(budget.used(), 0);
    let reopened = Buffered::open_managed(&path, &options, config, tuning, &budget)?;
    assert_eq!(budget.used(), config.queue_bytes);
    drop(reopened);
    assert_eq!(budget.used(), 0);
    Ok(())
}
