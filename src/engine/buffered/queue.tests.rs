use super::*;
use crate::engine::tests::trades::{options, trade};
use std::task::{Context, Poll, Wake, Waker};

fn slow() -> QueueOptions {
    QueueOptions {
        max_delay: Duration::from_secs(60),
        ..QueueOptions::default()
    }
}

fn batch(id: u64) -> Batch<Row> {
    Batch {
        retry_id: None,
        operations: vec![trade(id, 17)],
        ordering: Ordering::Unordered,
        durability: Durability::Buffered,
    }
}

fn retry(id: u64) -> Batch<Row> {
    Batch {
        retry_id: Some([9; 16]),
        ..batch(id)
    }
}

struct Wakeup(thread::Thread);
impl Wake for Wakeup {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }
}

fn run<T>(mut future: Wait<'_, T>) -> Result<T> {
    let waker = Waker::from(Arc::new(Wakeup(thread::current())));
    let mut cx = Context::from_waker(&waker);
    let start = Instant::now();
    loop {
        if let Poll::Ready(value) = future.as_mut().poll(&mut cx) {
            return value;
        }
        assert!(start.elapsed() < Duration::from_secs(10));
        thread::park_timeout(Duration::from_millis(100));
    }
}

#[test]
fn out_of_order_publication_and_unpolled_barrier() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("bypass");
    let file = Buffered::create(&path, &options(), slow())?;
    assert_eq!(Writer::force_sync(&file)?.durable_through, None);
    assert!(matches!(Writer::barrier(&file, 0), Err(Error::Conflict)));
    let first = Writer::accept(&file, batch(1))?;
    let second = Writer::accept(
        &file,
        Batch {
            durability: Durability::Durable,
            ..batch(2)
        },
    )?;
    assert!(matches!(Writer::status(&file, first)?, Status::Accepted));
    assert!(matches!(Writer::status(&file, second)?, Status::Durable(1)));
    assert_eq!(file.metrics()?.barrier_lag, 2);
    let barrier = AsyncWriter::force_sync(&file);
    let third = run(AsyncWriter::accept(&file, batch(3)))?;
    let progress = run(barrier)?;
    assert_eq!(progress.durable_through, Some(second));
    assert_eq!(progress.durable, 2);
    assert!(matches!(
        run(AsyncWriter::wait(&file, third, Durability::Buffered))?,
        Status::Accepted
    ));
    assert!(matches!(
        run(AsyncWriter::wait(&file, first, Durability::Committed))?,
        Status::Durable(2)
    ));
    assert_eq!(file.metrics()?.late_rows, 1);
    assert!(!file.cancel(third)?);
    drop(file);
    let file = Buffered::open(&path, &options(), slow())?;
    assert_eq!(run(AsyncWriter::barrier(&file, third))?.durable, 3);
    assert!(matches!(Writer::status(&file, second)?, Status::Durable(1)));
    Writer::accept(
        &file,
        Batch {
            durability: Durability::Committed,
            ..batch(2)
        },
    )?;
    assert_eq!(file.metrics()?.late_rows, 1);
    file.sync_all()?;
    file.sync_data()?;
    file.shutdown()
}

#[test]
fn retry_reservation_survives_races_lost_ack_and_reopen() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("retry");
    let config = QueueOptions {
        retention: Some(Duration::from_secs(60)),
        ..slow()
    };
    let file = Buffered::create(&path, &options(), config)?;
    assert!(matches!(
        Writer::accept(&file, batch(1)),
        Err(Error::Unsupported)
    ));
    thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| assert!(matches!(Writer::accept(&file, retry(9)), Ok(1))));
        }
    });
    assert!(matches!(
        Writer::accept(&file, retry(2)),
        Err(Error::Conflict)
    ));
    assert_eq!(file.metrics()?.conflicts, 1);
    assert_eq!(file.metrics()?.retry_hits, 7);
    let pending = file.file.state()?;
    drop(AsyncWriter::accept(
        &file,
        Batch {
            durability: Durability::Durable,
            ..retry(9)
        },
    ));
    assert_eq!(file.metrics()?.pending_rows, 1);
    drop(pending);
    assert_eq!(Writer::barrier(&file, 1)?.durable, 1);
    drop(file);
    let file = Buffered::open(&path, &options(), config)?;
    assert_eq!(
        run(AsyncWriter::accept(
            &file,
            Batch {
                durability: Durability::Durable,
                ..retry(9)
            }
        ))?,
        1
    );
    assert!(matches!(
        Writer::accept(&file, retry(1)),
        Err(Error::Conflict)
    ));
    assert_eq!(file.metrics()?.accepted, 1);
    Ok(())
}

#[test]
fn expiring_receipts_and_ordered_fences() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = Buffered::create(
        &tmp.path().join("ordered"),
        &options(),
        QueueOptions {
            retention: Some(Duration::from_nanos(1)),
            ..slow()
        },
    )?;
    let first = Writer::accept(
        &file,
        Batch {
            ordering: Ordering::Ordered,
            ..retry(1)
        },
    )?;
    let next = run(AsyncWriter::accept(
        &file,
        Batch {
            retry_id: Some([5; 16]),
            durability: Durability::Durable,
            ..batch(2)
        },
    ))?;
    assert_eq!(file.metrics()?.last_group, 2);
    assert_eq!(file.metrics()?.durable_through, next);
    assert!(matches!(Writer::status(&file, first)?, Status::Durable(1)));
    thread::sleep(Duration::from_millis(1));
    assert_eq!(Writer::accept(&file, retry(3))?, next + 1);
    file.flush()
}

#[test]
fn admission_accounts_for_spare_capacity_and_drains_on_pressure() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let mut b = batch(1);
    let cost = reservation(&b);
    b.operations.reserve(9);
    b.operations[0].reserve(10);
    assert!(reservation(&b) > cost * 2);
    let file = Buffered::create(
        &tmp.path().join("full"),
        &options(),
        QueueOptions {
            queue_bytes: cost + 1,
            ..slow()
        },
    )?;
    assert!(matches!(Writer::accept(&file, b), Err(Error::Backpressure)));
    Writer::accept(&file, batch(1))?;
    assert_eq!(file.metrics()?.queue_bytes, cost);
    assert!(matches!(
        Writer::accept(&file, batch(2)),
        Err(Error::Backpressure)
    ));
    wait_until_durable(&file, 1)?;
    assert_eq!(file.metrics()?.queue_bytes, 0);
    let mut binary = batch(1);
    binary.operations[0] = vec![
        Cell::Binary(Vec::with_capacity(150)),
        Cell::Utf8(String::with_capacity(7)),
    ];
    assert_eq!(reservation(&binary), cost + 157);
    assert!(matches!(
        Writer::accept(&file, binary),
        Err(Error::ContractMismatch)
    ));
    file.shutdown()
}

fn wait_until_durable(file: &Buffered, ticket: Ticket) -> Result<()> {
    let start = Instant::now();
    while file.metrics()?.durable_through < ticket {
        assert!(start.elapsed() < Duration::from_secs(5));
        thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

#[test]
fn timer_and_row_threshold_drain_without_a_barrier() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    for (name, config) in [
        (
            "time",
            QueueOptions {
                max_delay: Duration::from_millis(10),
                ..slow()
            },
        ),
        (
            "rows",
            QueueOptions {
                batch_rows: 1,
                ..slow()
            },
        ),
        (
            "bytes",
            QueueOptions {
                queue_bytes: reservation(&batch(1)),
                ..slow()
            },
        ),
    ] {
        let file = Buffered::create(&tmp.path().join(name), &options(), config)?;
        Writer::accept(&file, batch(1))?;
        wait_until_durable(&file, 1)?;
    }
    Ok(())
}

#[test]
fn bounded_waiters_shutdown_and_dropped_waits() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = Buffered::create(
        &tmp.path().join("blocked"),
        &options(),
        QueueOptions {
            max_waiters: 1,
            ..slow()
        },
    )?;
    let lock = file.file.state()?;
    let ticket = Writer::accept(&file, batch(1))?;
    let pending = AsyncWriter::wait(&file, ticket, Durability::Durable);
    assert!(matches!(
        run(AsyncWriter::force_sync(&file)),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        Writer::accept(&file, Batch::durable(vec![trade(3, 3)])),
        Err(Error::Backpressure)
    ));
    drop(pending);
    let mut wait = AsyncWriter::barrier(&file, ticket);
    assert!(
        wait.as_mut()
            .poll(&mut Context::from_waker(Waker::noop()))
            .is_pending()
    );
    assert!(
        matches!(file.shutdown_timeout(Duration::from_millis(1)),Err(Error::Io(e)) if e.kind()==std::io::ErrorKind::TimedOut)
    );
    assert!(matches!(
        Writer::accept(&file, batch(2)),
        Err(Error::StaleOwner)
    ));
    assert_eq!(file.metrics()?.pending_rows, 1);
    drop(lock);
    assert_eq!(run(wait)?.durable_through, Some(ticket));
    file.shutdown_timeout(Duration::from_secs(10))?;
    file.shutdown()
}

#[test]
fn failed_publication_fences_admission_and_prefix() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = Buffered::create(&tmp.path().join("failed"), &options(), slow())?;
    Writer::accept(&file, Batch::durable(vec![trade(1, 1)]))?;
    file.file.shutdown()?;
    let ticket = Writer::accept(&file, batch(2))?;
    assert!(matches!(
        Writer::force_sync(&file),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(
        Writer::status(&file, ticket)?,
        Status::Failed(Error::UnknownOutcome)
    ));
    assert!(matches!(
        run(AsyncWriter::wait(&file, ticket, Durability::Durable)),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(
        Writer::accept(&file, batch(3)),
        Err(Error::UnknownOutcome)
    ));
    assert_eq!(Writer::barrier(&file, 1)?.durable, 1);
    assert!(matches!(file.shutdown(), Err(Error::UnknownOutcome)));
    Ok(())
}

#[test]
fn overlapping_cuts_split_groups_even_before_first_poll() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = Buffered::create(&tmp.path().join("cuts"), &options(), slow())?;
    // Stall only the journal. Both cutoffs and all subsequent requests must
    // register while publication is blocked, without polling either future.
    let lock = file.file.state()?;
    Writer::accept(&file, batch(1))?;
    let first = AsyncWriter::force_sync(&file);
    Writer::accept(&file, batch(2))?;
    let second = AsyncWriter::force_sync(&file);
    Writer::accept(&file, batch(3))?;
    let later = AsyncWriter::accept(
        &file,
        Batch {
            durability: Durability::Durable,
            ..batch(4)
        },
    );
    drop(lock);
    assert_eq!(run(later)?, 4);
    assert_eq!(run(second)?.durable_through, Some(2));
    assert_eq!(run(first)?.durable_through, Some(1));
    assert!(matches!(Writer::status(&file, 3)?, Status::Accepted));
    assert_eq!(file.metrics()?.durable_through, 2);
    assert_eq!(Writer::force_sync(&file)?.durable, 4);
    assert_eq!(file.owner.shared.lock()?.reserved_disk, 0);
    Ok(())
}

#[test]
fn retries_cannot_extend_durable_expiry() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = Buffered::create(
        &tmp.path().join("expiry"),
        &options(),
        QueueOptions {
            retention: Some(Duration::from_secs(30)),
            ..slow()
        },
    )?;
    let ticket = Writer::accept(&file, retry(2))?;
    Writer::force_sync(&file)?;
    let expiry = file.owner.shared.lock()?.retries[&[9; 16]].expires;
    assert!(expiry.is_some());
    assert_eq!(Writer::accept(&file, retry(2))?, ticket);
    assert_eq!(file.owner.shared.lock()?.retries[&[9; 16]].expires, expiry);
    Ok(())
}

#[test]
fn recovered_gaps_are_unknown_and_row_limit_is_atomic() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("gap");
    let config = QueueOptions {
        batch_rows: 2,
        ..slow()
    };
    let raw = journal::create(&path, &options())?;
    journal::publish(
        &raw,
        vec![Submission {
            ticket: 2,
            rows: vec![trade(2, 7)],
            retry_id: None,
            hash: None,
            admitted_at: journal::now()?,
        }],
        config,
    )?;
    drop(raw);
    let file = Buffered::open(&path, &options(), config)?;
    assert!(matches!(Writer::status(&file, 1), Err(Error::Conflict)));
    assert!(matches!(Writer::status(&file, 2)?, Status::Durable(1)));
    assert!(matches!(
        Writer::accept(
            &file,
            Batch {
                operations: vec![trade(1, 1); 3],
                ..batch(1)
            }
        ),
        Err(Error::Backpressure)
    ));
    let lock = file.file.state()?;
    assert_eq!(Writer::accept(&file, batch(3))?, 3);
    assert_eq!(
        Writer::accept(
            &file,
            Batch {
                operations: vec![trade(4, 4); 2],
                ..batch(4)
            }
        )?,
        4
    );
    drop(lock);
    assert!(matches!(
        Writer::force_sync(&file),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(file.status(4)?, Status::Durable(3)));
    assert_eq!(file.metrics()?.durable_through, 0);
    assert_eq!(file.metrics()?.last_group, 2);
    Ok(())
}

#[test]
fn reject_before_reserving_disk_identity_or_ticket() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = Buffered::create(
        &tmp.path().join("limits"),
        &options(),
        QueueOptions {
            retention: Some(Duration::from_secs(30)),
            ..slow()
        },
    )?;
    file.owner.shared.lock()?.usage.bytes = 4 * data::MAX_BYTES;
    assert!(matches!(
        run(AsyncWriter::accept(&file, retry(2))),
        Err(Error::Backpressure)
    ));
    assert_eq!(file.metrics()?.queue_bytes, 0);
    {
        let mut state = file.owner.shared.lock()?;
        assert!(state.retries.is_empty());
        state.usage = Usage::default();
        state.metrics.accepted = u64::MAX;
    }
    assert!(matches!(
        Writer::accept(&file, retry(3)),
        Err(Error::OutOfSpace)
    ));
    assert!(matches!(file.cancel(0), Err(Error::Conflict)));
    assert!(matches!(
        run(AsyncWriter::wait(&file, 0, Durability::Durable)),
        Err(Error::Conflict)
    ));
    Ok(())
}

#[test]
fn sticky_failure_reaches_blocked_and_async_admissions() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    for blocking in [false, true] {
        let file = Buffered::create(&tmp.path().join(blocking.to_string()), &options(), slow())?;
        file.file.shutdown()?;
        let batch = Batch::durable(vec![trade(2, 7)]);
        let result = if blocking {
            Writer::accept(&file, batch)
        } else {
            run(AsyncWriter::accept(&file, batch))
        };
        assert!(matches!(result, Err(Error::UnknownOutcome)));
        assert!(matches!(
            run(AsyncWriter::force_sync(&file)),
            Err(Error::UnknownOutcome)
        ));
        assert!(matches!(file.flush(), Err(Error::UnknownOutcome)));
        assert_eq!(file.metrics()?.durable_through, 0);
    }
    Ok(())
}

#[test]
fn poisoned_admission_rejects_all_handle_operations_and_joins() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let path = tmp.path().join("poison");
    let file = Buffered::create(&path, &options(), slow())?;
    thread::scope(|scope| {
        let failed = scope.spawn(|| {
            let _state = file.owner.shared.lock().ok();
            panic!("simulated admission failure");
        });
        assert!(failed.join().is_err());
    });
    for outcome in [
        file.metrics().map(drop),
        Writer::accept(&file, batch(1)).map(drop),
        Writer::status(&file, 1).map(drop),
        file.cancel(1).map(drop),
        file.sync_data(),
        file.shutdown(),
    ] {
        assert!(matches!(outcome, Err(Error::UnknownOutcome)));
    }
    drop(file);
    Buffered::open(&path, &options(), slow())?.shutdown()
}

#[test]
fn disk_pressure_drains_pending_reservations() -> Result<()> {
    let tmp = tempfile::tempdir()?;
    let file = Buffered::create(&tmp.path().join("pressure"), &options(), slow())?;
    Writer::accept(&file, batch(1))?;
    file.owner.shared.lock()?.usage.bytes = 4 * data::MAX_BYTES;
    assert!(matches!(
        Writer::accept(&file, batch(2)),
        Err(Error::Backpressure)
    ));
    wait_until_durable(&file, 1)?;
    assert_eq!(Writer::accept(&file, batch(2))?, 2);
    let mut synthetic = State::default();
    assert!(matches!(
        synthetic.reserve(slow(), 1, 1, 1, data::MAX_BYTES),
        Err(Error::Backpressure)
    ));
    assert_eq!(synthetic.reserved_disk, 0);
    file.shutdown()
}

#[test]
fn publisher_releases_admission_lock_before_waking() -> Result<()> {
    struct CheckLock(Arc<Buffered>, mpsc::Sender<bool>);
    impl Wake for CheckLock {
        fn wake(self: Arc<Self>) {
            let file = self.0.as_ref();
            let free = file.owner.shared.state.try_lock().is_ok();
            let safe = matches!(file.shutdown(), Err(Error::Backpressure))
                && matches!(
                    file.shutdown_timeout(Duration::ZERO),
                    Err(Error::Backpressure)
                )
                && matches!(Writer::force_sync(file), Err(Error::Backpressure))
                && matches!(
                    Writer::accept(file, Batch::durable(vec![trade(2, 1)])),
                    Err(Error::Backpressure)
                );
            let _ = self.1.send(free && safe);
        }
    }

    let tmp = tempfile::tempdir()?;
    let file = Arc::new(Buffered::create(
        &tmp.path().join("wake"),
        &options(),
        slow(),
    )?);
    let gate = file.file.state()?;
    let (tx, rx) = mpsc::channel();
    let waker = Waker::from(Arc::new(CheckLock(file.clone(), tx)));
    let mut accept = AsyncWriter::accept(file.as_ref(), Batch::durable(vec![trade(1, 1)]));
    assert!(
        accept
            .as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    drop(gate);
    assert!(matches!(rx.recv_timeout(Duration::from_secs(5)), Ok(true)));
    assert_eq!(run(accept)?, 1);
    Ok(())
}

#[test]
fn late_completion_seen_after_timeout_is_still_late() -> Result<()> {
    let shared = Shared {
        _charge: None,
        state: Mutex::default(),
        changed: Condvar::new(),
        options: slow(),
        tuning: None,
    };
    thread::scope(|scope| -> Result<()> {
        let waiter = scope.spawn(|| shared.stop(Some(Duration::from_millis(50))));
        let mut state = shared.lock()?;
        while state.phase == Phase::Running {
            state = shared
                .changed
                .wait(state)
                .map_err(|_| Error::UnknownOutcome)?;
        }
        // Keep the lock across the deadline. The caller observes Stopped
        // after regaining the lock even though its timeout already elapsed.
        thread::sleep(Duration::from_millis(60));
        state.phase = Phase::Stopped(Instant::now());
        drop(state);
        shared.changed.notify_all();
        assert!(
            matches!(waiter.join().map_err(|_|Error::UnknownOutcome)?, Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::TimedOut)
        );
        shared.stop(Some(Duration::ZERO))
    })
}

impl Buffered {
    pub(in crate::engine) fn interrupt_publisher(&self) -> Result<()> {
        self.file.shutdown()
    }
}
