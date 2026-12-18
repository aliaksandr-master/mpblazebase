use super::*;
use crate::{
    concurrency::Snapshots,
    engine::tests::trades::{options, trade},
    query::{Query, Reader},
};

const TIMEOUT: Duration = Duration::from_secs(10);

fn tuning(workers: usize) -> QueueTuning {
    QueueTuning {
        workers,
        idle_delay: TIMEOUT,
    }
}

fn config() -> QueueOptions {
    QueueOptions {
        max_delay: TIMEOUT,
        ..QueueOptions::default()
    }
}

fn request(first: u64, count: u64) -> Batch<Row> {
    Batch {
        retry_id: None,
        operations: (first..first + count).map(|id| trade(id, 17)).collect(),
        ordering: Ordering::Ordered,
        durability: Durability::Buffered,
    }
}

fn verify(owner: &Buffered, count: u64) -> Result<()> {
    let guard = owner.snapshot()?;
    let rows = owner
        .read(&guard, &Query::all(owner.schema()))?
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(rows, request(0, count).operations);
    Ok(())
}

#[test]
fn pipeline_overlaps_one_group_with_sync_and_discards_on_failure() -> Result<()> {
    for fail in [false, true] {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("groups");
        let settings = QueueOptions {
            batch_rows: 256,
            ..config()
        };
        let owner = Buffered::create_tuned(&path, &options(), settings, tuning(3))?;
        let (entered, waiting) = mpsc::channel();
        let (resume, gate) = mpsc::channel();
        let gate = Mutex::new(gate);
        owner.file.state()?.disk.before_data_sync = Some(Box::new(move || {
            entered.send(()).unwrap();
            gate.into_inner().unwrap().recv_timeout(TIMEOUT).unwrap();
            if fail {
                Err(std::io::Error::other("sync failed").into())
            } else {
                Ok(())
            }
        }));
        Writer::accept(&owner, request(0, 256))?;
        waiting.recv_timeout(TIMEOUT).unwrap();
        let first = AsyncWriter::barrier(&owner, 1);
        Writer::accept(&owner, request(256, 256))?;
        let second = AsyncWriter::force_sync(&owner);
        Writer::accept(&owner, request(512, 256))?;
        let shared = &owner.owner.shared;
        let (state, timeout) = shared
            .changed
            .wait_timeout_while(shared.lock()?, TIMEOUT, |s| s.pipeline.prepared < 2)
            .unwrap();
        assert!(!timeout.timed_out());
        assert_eq!(state.pipeline.prepared, 2);
        assert_eq!(state.pipeline.parallel, 2);
        assert_eq!(state.pipeline.reused, 1);
        assert_eq!(state.queued_rows, 256);
        assert_eq!(state.metrics.pending_rows, 768);
        assert_eq!(state.metrics.durable_through, 0);
        assert_eq!(state.pipeline.peak_rows, 768);
        assert!(state.pipeline.peak_bytes <= settings.queue_bytes);
        drop(state);
        assert!(matches!(
            owner.shutdown_timeout(Duration::ZERO),
            Err(Error::Io(_))
        ));
        resume.send(()).unwrap();
        if fail {
            assert!(matches!(owner.shutdown(), Err(Error::UnknownOutcome)));
            for ticket in 1..=3 {
                assert!(matches!(
                    Writer::status(&owner, ticket)?,
                    Status::Failed(Error::UnknownOutcome)
                ));
            }
            assert_eq!(owner.pipeline_metrics()?.prepared, 2);
        } else {
            owner.shutdown()?;
            for ticket in 1..=3 {
                assert!(
                    matches!(Writer::status(&owner, ticket)?, Status::Durable(commit) if commit == ticket)
                );
            }
            assert_eq!(owner.pipeline_metrics()?.prepared, 3);
            verify(&owner, 768)?;
        }
        drop((first, second));
        assert_eq!(owner.metrics()?.queue_bytes, 0);
        drop(owner);
        let reopened = Buffered::open_tuned(&path, &options(), settings, tuning(1))?;
        verify(&reopened, if fail { 0 } else { 768 })?;
        reopened.shutdown()?;
    }
    Ok(())
}

#[test]
fn pipeline_stops_at_cutoffs_and_preserves_retry_identity() -> Result<()> {
    for workers in [1, 2, 4] {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("retry");
        let settings = QueueOptions {
            retention: Some(Duration::from_secs(300)),
            reorder: true,
            ..config()
        };
        let owner = Buffered::create_tuned(&path, &options(), settings, tuning(workers))?;
        let batch = |id, row| Batch {
            retry_id: Some([id; 16]),
            ..request(row, 1)
        };
        let first = Writer::accept(&owner, batch(1, 1))?;
        assert_eq!(Writer::accept(&owner, batch(1, 1))?, first);
        Writer::accept(&owner, batch(2, 0))?;
        drop(AsyncWriter::force_sync(&owner));
        Writer::accept(&owner, batch(3, 2))?;
        assert_eq!(Writer::barrier(&owner, 2)?.durable_through, Some(2));
        let last = Writer::accept(
            &owner,
            Batch {
                durability: Durability::Durable,
                ..batch(4, 3)
            },
        )?;
        assert_eq!(Writer::barrier(&owner, last)?.durable, 2);
        assert_eq!(owner.metrics()?.late_rows, 1);
        assert_eq!(owner.pipeline_metrics()?.parallel, 0);
        assert_eq!(owner.pipeline_metrics()?.reused, 1);
        owner.shutdown()?;
        drop(owner);
        let recovered = Buffered::open(&path, &options(), settings)?;
        assert_eq!(Writer::accept(&recovered, batch(1, 1))?, first);
        assert!(matches!(
            Writer::accept(&recovered, batch(1, 2)),
            Err(Error::Conflict)
        ));
        verify(&recovered, 4)?;
        recovered.shutdown()?;
    }
    Ok(())
}

#[test]
fn pipeline_rejects_bad_limits_and_bounds_admission() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("limits");
    for invalid in [
        tuning(0),
        tuning(65),
        QueueTuning {
            workers: 1,
            idle_delay: Duration::ZERO,
        },
        QueueTuning {
            workers: 2,
            idle_delay: TIMEOUT * 2,
        },
    ] {
        assert!(matches!(
            Buffered::create_tuned(&path, &options(), config(), invalid),
            Err(Error::ContractMismatch)
        ));
        assert!(!path.exists());
    }
    let settings = QueueOptions {
        queue_bytes: 1400,
        ..config()
    };
    let owner = Buffered::create_tuned(&path, &options(), settings, tuning(2))?;
    assert!(matches!(
        Writer::accept(&owner, request(0, 10)),
        Err(Error::Backpressure)
    ));
    let ticket = Writer::accept(&owner, request(0, 1))?;
    assert_eq!(ticket, 1);
    assert!(matches!(
        Writer::accept(&owner, request(1, 1)),
        Err(Error::Backpressure)
    ));
    owner.shutdown()?;
    assert_eq!(owner.metrics()?.durable_through, 1);
    Ok(())
}

#[test]
fn pipeline_flushes_after_idle_and_fences_preparation_errors() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("timer");
    let owner = Buffered::create_tuned(
        &path,
        &options(),
        config(),
        QueueTuning {
            workers: 1,
            idle_delay: Duration::from_millis(1),
        },
    )?;
    Writer::accept(&owner, request(0, 1))?;
    let shared = &owner.owner.shared;
    let (state, timeout) = shared
        .changed
        .wait_timeout_while(shared.lock()?, TIMEOUT / 2, |s| {
            s.metrics.durable_through == 0
        })
        .unwrap();
    assert!(!timeout.timed_out());
    drop(state);
    owner.shutdown()?;
    drop(owner);

    let owner = Buffered::open_tuned(&path, &options(), config(), tuning(3))?;
    Writer::accept(&owner, request(1, 1))?;
    owner
        .owner
        .shared
        .lock()?
        .jobs
        .front_mut()
        .unwrap()
        .input
        .rows[0]
        .clear();
    assert!(matches!(
        Writer::force_sync(&owner),
        Err(Error::UnknownOutcome)
    ));
    assert_eq!(owner.metrics()?.durable_through, 1);
    assert!(matches!(owner.shutdown(), Err(Error::UnknownOutcome)));
    drop(owner);
    let reopened = Buffered::open(&path, &options(), config())?;
    verify(&reopened, 1)?;
    reopened.shutdown()
}

#[test]
fn pipeline_disconnects_the_preparer_on_panic_or_preflight_failure() -> Result<()> {
    for panic_at_sync in [false, true] {
        let temp = tempfile::tempdir()?;
        let path = temp.path().join("fenced");
        let owner = Buffered::create_tuned(&path, &options(), config(), tuning(2))?;
        if panic_at_sync {
            owner.file.state()?.disk.before_data_sync =
                Some(Box::new(|| panic!("sync interrupted")));
        } else {
            owner.file.shutdown()?;
        }
        Writer::accept(&owner, request(0, 1))?;
        drop(AsyncWriter::force_sync(&owner));
        let shared = &owner.owner.shared;
        let (state, timeout) = shared
            .changed
            .wait_timeout_while(shared.lock()?, TIMEOUT, |s| s.phase != Phase::Failed)
            .unwrap();
        assert!(!timeout.timed_out());
        assert_eq!(state.reserved_disk, 0);
        drop(state);
        assert!(matches!(owner.shutdown(), Err(Error::UnknownOutcome)));
        drop(owner);
        let recovered = Buffered::open(&path, &options(), config())?;
        verify(&recovered, 0)?;
        recovered.shutdown()?;
    }
    Ok(())
}

#[test]
fn pipeline_does_not_cache_oversized_pages() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("binary");
    let mut opts = options();
    opts.schema.fields[1].data_type.name = "binary".into();
    let settings = QueueOptions {
        queue_bytes: 200 << 10,
        ..config()
    };
    let owner = Buffered::create_tuned(&path, &opts, settings, tuning(1))?;
    for id in 0..2 {
        let row = vec![Cell::U64(id), Cell::Binary(vec![1; 32 << 10])];
        Writer::accept(&owner, Batch::durable(vec![row]))?;
    }
    assert_eq!(owner.pipeline_metrics()?.reused, 0);
    owner.shutdown()
}

#[test]
fn pipeline_never_extends_an_expired_oldest_deadline() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let owner = Buffered::create_tuned(&temp.path().join("age"), &options(), config(), tuning(2))?;
    Writer::accept(&owner, request(0, 1))?;
    Writer::accept(&owner, request(1, 1))?;
    let shared = &owner.owner.shared;
    shared.lock()?.jobs.front_mut().unwrap().arrived -= TIMEOUT;
    shared.changed.notify_all();
    let (state, timeout) = shared
        .changed
        .wait_timeout_while(shared.lock()?, TIMEOUT / 2, |s| {
            s.metrics.durable_through < 2
        })
        .unwrap();
    assert!(!timeout.timed_out());
    assert_eq!(state.metrics.last_group, 2);
    drop(state);
    owner.shutdown()
}
