use super::*;
use crate::engine::{
    QueueOptions,
    buffered::Submission,
    journal,
    tests::trades::{options, trade},
};
use std::{path::Path, time::Duration};

const CONTRACT: [u8; 32] = [7; 32];
const FIRST: Epoch = Epoch {
    session: [1; 16],
    number: 1,
};

fn queue() -> QueueOptions {
    QueueOptions {
        retention: Some(Duration::from_secs(120)),
        max_delay: Duration::from_secs(60),
        ..QueueOptions::default()
    }
}

fn create(path: &Path) -> Result<Broker> {
    Broker::new(
        Buffered::create(path, &options(), queue())?,
        CONTRACT,
        FIRST.session,
    )
}

fn request(op: Op, epoch: Epoch) -> Request {
    Request::new(op, CONTRACT, epoch)
}

fn batch(epoch: Epoch, id: u8, price: i64) -> Result<Request> {
    Ok(Request {
        id: [id; 16],
        payload: data::encode(&options().schema, &[trade(u64::from(id), price)])?,
        ..request(Op::Submit, epoch)
    })
}

fn call(broker: &Broker, req: Request) -> Result<Reply> {
    let mut reply = Err(Error::UnknownOutcome);
    broker.handle(req, |result| {
        reply = result;
        Ok(())
    })?;
    reply
}

fn barrier(broker: &Broker, epoch: Epoch, ticket: u64) -> Result<u64> {
    call(
        broker,
        Request {
            ticket,
            ..request(Op::Barrier, epoch)
        },
    )
    .map(|reply| reply.value)
}

#[test]
fn delayed_acknowledgement_keeps_its_epoch_and_handoff_drains_the_ticket() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let broker = create(&temp.path().join("journal"))?;
    let hello = call(&broker, request(Op::Hello, Epoch::default()))?;
    assert_eq!(hello.stats.epoch, FIRST);
    assert_eq!(call(&broker, request(Op::Sync, FIRST))?.value, 0);
    let delayed = batch(FIRST, 2, 200)?;
    broker.handle(batch(FIRST, 1, 100)?, |reply| {
        let next = broker.handoff(FIRST)?;
        assert_eq!(next, Epoch { number: 2, ..FIRST });
        let old = reply?;
        assert_eq!(old.stats.epoch, FIRST);
        assert_eq!((old.stats.pending, old.stats.durable, old.value), (1, 0, 1));
        let current = broker.stats()?;
        assert_eq!(
            (current.pending, current.durable, current.accepted),
            (0, 1, 1)
        );
        assert!(matches!(call(&broker, delayed), Err(Error::StaleOwner)));
        assert!(matches!(broker.handoff(FIRST), Err(Error::StaleOwner)));
        assert!(matches!(barrier(&broker, FIRST, 1), Err(Error::StaleOwner)));
        assert!(matches!(barrier(&broker, next, 1), Err(Error::Conflict)));
        assert_eq!(broker.stats()?.fenced, 3);
        assert_eq!(call(&broker, batch(next, 2, 200)?)?.value, 2);
        assert_eq!(barrier(&broker, next, 2)?, 2);
        assert_eq!(call(&broker, batch(next, 1, 100)?)?.value, 1);
        assert_eq!(barrier(&broker, next, 1)?, 2);
        let third = broker.handoff(next)?;
        assert!(matches!(barrier(&broker, third, 1), Err(Error::Conflict)));
        Ok(())
    })?;
    broker.shutdown()
}

#[test]
fn concurrent_retries_share_one_admission_and_one_published_row() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let broker = create(&temp.path().join("journal"))?;
    let start = std::sync::Barrier::new(2);
    std::thread::scope(|scope| -> Result<()> {
        let submit = || {
            start.wait();
            call(&broker, batch(FIRST, 1, 23)?).map(|reply| reply.value)
        };
        let other = scope.spawn(submit);
        assert_eq!(submit()?, 1);
        assert_eq!(other.join().unwrap()?, 1);
        Ok(())
    })?;
    assert_eq!(barrier(&broker, FIRST, 1)?, 1);
    let reply = call(&broker, request(Op::Read, FIRST))?;
    assert_eq!((reply.stats.accepted, reply.stats.retries), (1, 1));
    assert_eq!(
        data::decode(&options().schema, &reply.payload)?,
        [trade(1, 23)]
    );
    broker.shutdown()
}

#[test]
fn lost_response_retry_conflict_and_recovered_ticket() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("journal");
    let broker = create(&path)?;
    let lost = broker.handle(batch(FIRST, 7, 42)?, |result| {
        assert_eq!(result?.value, 1);
        Err(Error::UnknownOutcome)
    });
    assert!(matches!(lost, Err(Error::UnknownOutcome)));
    let retry = call(&broker, batch(FIRST, 7, 42)?)?;
    assert_eq!(
        (retry.value, retry.stats.retries, retry.stats.accepted),
        (1, 1, 1)
    );
    assert!(matches!(
        call(&broker, batch(FIRST, 7, 0)?),
        Err(Error::Conflict)
    ));
    assert!(matches!(barrier(&broker, FIRST, 2), Err(Error::Conflict)));
    broker.shutdown()?;
    broker.shutdown()?;
    assert!(matches!(broker.stats(), Err(Error::StaleOwner)));
    assert!(matches!(
        call(&broker, batch(FIRST, 8, 0)?),
        Err(Error::StaleOwner)
    ));
    assert!(matches!(broker.handoff(FIRST), Err(Error::StaleOwner)));
    drop(broker);
    let epoch = Epoch {
        session: [2; 16],
        ..FIRST
    };
    let file = Buffered::open(&path, &options(), queue())?;
    let broker = Broker::new(file, CONTRACT, epoch.session)?;
    assert!(matches!(
        call(&broker, batch(FIRST, 7, 42)?),
        Err(Error::StaleOwner)
    ));
    assert!(matches!(barrier(&broker, epoch, 1), Err(Error::Conflict)));
    let receipt = call(&broker, batch(epoch, 7, 42)?)?;
    assert_eq!(
        (receipt.stats.epoch, receipt.stats.accepted, receipt.value),
        (epoch, 1, 1)
    );
    assert_eq!(barrier(&broker, epoch, 1)?, 1);
    broker.shutdown()
}

#[test]
fn reader_holds_pin_during_delivery_without_delaying_handoff() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let broker = create(&temp.path().join("journal"))?;
    let empty = call(&broker, request(Op::Read, FIRST))?;
    assert_eq!(empty.value, 0);
    assert_eq!(empty.payload, [] as [u8; 0]);
    call(&broker, batch(FIRST, 4, 400)?)?;
    assert_eq!(call(&broker, request(Op::Sync, FIRST))?.value, 1);
    let result = broker.handle(request(Op::Read, FIRST), |reply| {
        let next = broker.handoff(FIRST)?;
        assert_eq!(broker.stats()?.pins, 1);
        call(&broker, batch(next, 5, 500)?)?;
        assert_eq!(barrier(&broker, next, 2)?, 2);
        let old = reply?;
        assert_eq!((old.stats.pins, old.stats.epoch, old.value), (1, FIRST, 1));
        assert_eq!(
            data::decode(&options().schema, &old.payload)?,
            [trade(4, 400)]
        );
        Err(Error::UnknownOutcome)
    });
    assert!(matches!(result, Err(Error::UnknownOutcome)));
    let current = broker.stats()?;
    assert_eq!(current.pins, 0);
    assert!(matches!(
        call(&broker, request(Op::Read, FIRST)),
        Err(Error::StaleOwner)
    ));
    let read = call(&broker, request(Op::Read, current.epoch))?;
    assert_eq!(read.value, 2);
    assert_eq!(
        data::decode(&options().schema, &read.payload)?,
        [trade(4, 400), trade(5, 500)]
    );
    broker.shutdown()
}

#[test]
fn malformed_rows_and_incompatible_clients_never_reach_admission() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let broker = create(&temp.path().join("journal"))?;
    for op in [Op::Hello, Op::Submit, Op::Barrier, Op::Sync, Op::Read] {
        let req = Request::new(op, [0; 32], FIRST);
        assert!(matches!(call(&broker, req), Err(Error::ContractMismatch)));
    }
    let empty = request(Op::Submit, FIRST);
    assert!(matches!(call(&broker, empty), Err(Error::Corrupt)));
    // Flip a padding bit outside the visible validity mask, with a matching
    // MPG1 checksum. The decoder still returns the same logical row.
    let mut forged = batch(FIRST, 4, 400)?;
    let page = 12 + 2 * (9 + blake3::OUT_LEN);
    let bytes = &mut forged.payload;
    bytes[page] ^= 0x80;
    let digest = blake3::Hasher::new()
        .update(&bytes[..21])
        .update(&bytes[page..page + 9])
        .finalize();
    bytes[21..21 + blake3::OUT_LEN].copy_from_slice(digest.as_bytes());
    assert_eq!(data::decode(&options().schema, bytes)?, [trade(4, 400)]);
    assert!(matches!(call(&broker, forged), Err(Error::Corrupt)));
    let inspect = Request::new(Op::Inspect, [0; 32], Epoch::default());
    assert_eq!(
        call(&broker, inspect)?.stats,
        OwnerStats {
            epoch: FIRST,
            ..OwnerStats::default()
        }
    );
    broker.shutdown()
}

#[test]
fn snapshot_budget_includes_every_group_and_field() -> Result<()> {
    let limit = Usage {
        bytes: data::MAX_BYTES,
        rows: data::MAX_CELLS / 2,
    };
    check_size(limit, 2)?;
    for usage in [
        Usage {
            bytes: limit.bytes + 1,
            ..limit
        },
        Usage {
            rows: limit.rows + 1,
            ..limit
        },
        Usage {
            rows: usize::MAX,
            ..limit
        },
    ] {
        assert!(matches!(check_size(usage, 2), Err(Error::Backpressure)));
    }
    Ok(())
}

#[test]
fn a_gap_in_the_prefix_permanently_fences_admission() -> Result<()> {
    enum Drain {
        Sync,
        Barrier,
        Handoff,
    }

    let temp = tempfile::tempdir()?;
    let path = temp.path().join("journal");
    let raw = journal::create(&path, &options())?;
    journal::publish(
        &raw,
        vec![Submission {
            ticket: 2,
            rows: vec![trade(4, 400)],
            retry_id: Some([4; 16]),
            hash: None,
            admitted_at: journal::now()?,
        }],
        queue(),
    )?;
    drop(raw);
    // Bypass the authority's startup check to exercise a failed live drain.
    for drain in [Drain::Sync, Drain::Barrier, Drain::Handoff] {
        let file = Buffered::open(&path, &options(), queue())?;
        let broker = Broker::new(file, CONTRACT, FIRST.session)?;
        let result = match drain {
            Drain::Barrier => {
                let retry = call(&broker, batch(FIRST, 4, 400)?)?;
                barrier(&broker, FIRST, retry.value)
            }
            Drain::Sync => call(&broker, request(Op::Sync, FIRST)).map(|reply| reply.value),
            Drain::Handoff => broker.handoff(FIRST).map(|epoch| epoch.number),
        };
        assert!(matches!(result, Err(Error::UnknownOutcome)));
        assert!(matches!(broker.stats(), Err(Error::UnknownOutcome)));
        assert!(matches!(broker.handoff(FIRST), Err(Error::UnknownOutcome)));
        assert!(matches!(
            call(&broker, batch(FIRST, 5, 500)?),
            Err(Error::UnknownOutcome)
        ));
        let diagnostic = call(&broker, request(Op::Inspect, FIRST))?.stats;
        assert_eq!(
            (diagnostic.epoch, diagnostic.accepted, diagnostic.durable),
            (FIRST, 2, 0)
        );
        assert!(matches!(broker.shutdown(), Err(Error::UnknownOutcome)));
    }
    Ok(())
}

#[test]
fn lost_gate_and_exhausted_epoch_never_restart_an_old_session() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let broker = create(&temp.path().join("journal"))?;
    let last = Epoch {
        number: u64::MAX,
        ..FIRST
    };
    broker.lock()?.epoch = last;
    assert!(matches!(broker.handoff(last), Err(Error::OutOfSpace)));
    assert_eq!(broker.stats()?.epoch, last);
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _guard = broker.gate.lock().unwrap();
                    panic!("simulated admission failure")
                })
                .join()
                .is_err()
        );
    });
    assert!(broker.stats().is_err());
    assert!(broker.handoff(last).is_err());
    assert!(broker.shutdown().is_err());
    assert!(matches!(
        call(&broker, batch(last, 7, 10)?),
        Err(Error::UnknownOutcome)
    ));
    Ok(())
}

#[test]
fn a_gap_blocks_both_authority_startup_and_shutdown() -> Result<()> {
    use super::super::LocalAuthority;
    use crate::process::Profile;
    use std::{fs, os::unix::fs::PermissionsExt};
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
    let path = root.join("journal");
    let raw = journal::create(&path, &options())?;
    journal::publish(
        &raw,
        vec![Submission {
            ticket: 2,
            rows: vec![trade(4, 400)],
            retry_id: Some([4; 16]),
            hash: None,
            admitted_at: journal::now()?,
        }],
        queue(),
    )?;
    drop(raw);
    let socket = root.join("s");
    let policy = Profile::MultiProcess {
        coordinator: LocalAuthority::NAME.into(),
    };
    let caps = LocalAuthority::capabilities(&path)?;
    assert!(matches!(
        LocalAuthority::open(&path, &socket, &options(), queue(), &policy, &caps),
        Err(Error::UnknownOutcome)
    ));
    assert!(!socket.try_exists()?);
    let broker = Broker::new(
        Buffered::open(&path, &options(), queue())?,
        CONTRACT,
        FIRST.session,
    )?;
    assert!(matches!(broker.shutdown(), Err(Error::UnknownOutcome)));
    assert!(matches!(broker.stats(), Err(Error::UnknownOutcome)));
    Ok(())
}

#[test]
fn a_failed_async_publisher_cannot_confirm_ownership() -> Result<()> {
    use super::super::{LocalAuthority, socket};
    use crate::process::Coordinator;
    use std::{fs, os::unix::fs::PermissionsExt, sync::Arc};
    let temp = tempfile::tempdir()?;
    let root = temp.path().canonicalize()?;
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
    let broker = Arc::new(create(&root.join("journal"))?);
    let owner = LocalAuthority {
        _server: socket::bind(&root.join("s"))?,
        broker: broker.clone(),
        lease: Mutex::default(),
    };
    let fence = owner.acquire()?;
    broker.file.interrupt_publisher()?;
    call(&broker, batch(FIRST, 1, 1)?)?;
    assert!(matches!(
        broker.file.force_sync(),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(owner.stats(), Err(Error::UnknownOutcome)));
    assert!(matches!(owner.validate(&fence), Err(Error::UnknownOutcome)));
    assert!(matches!(owner.release(fence), Err(Error::UnknownOutcome)));
    assert!(matches!(
        call(&broker, request(Op::Hello, Epoch::default())),
        Err(Error::UnknownOutcome)
    ));
    assert_eq!(call(&broker, request(Op::Inspect, FIRST))?.stats.pending, 1);
    Ok(())
}

#[test]
fn damaged_snapshot_and_oversized_prefix_release_remote_pins() -> Result<()> {
    use std::{
        fs::OpenOptions,
        io::{Seek, SeekFrom, Write},
    };
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("journal");
    let broker = create(&path)?;
    call(&broker, batch(FIRST, 1, 1)?)?;
    assert_eq!(barrier(&broker, FIRST, 1)?, 1);
    let mut guard = broker.file.snapshot()?;
    guard.usage.bytes = data::MAX_BYTES + 1;
    assert!(matches!(broker.copy(&guard), Err(Error::Backpressure)));
    drop(guard);
    let mut raw = OpenOptions::new().write(true).open(path)?;
    raw.seek(SeekFrom::End(-24))?;
    raw.write_all(&[0; 24])?;
    raw.sync_all()?;
    assert!(matches!(
        call(&broker, request(Op::Read, FIRST)),
        Err(Error::Corrupt)
    ));
    assert_eq!(broker.stats()?.pins, 0);
    broker.shutdown()
}

#[test]
fn stopped_queue_cannot_be_promoted_or_serve_a_live_client() -> Result<()> {
    let temp = tempfile::tempdir()?;
    let stopped = Buffered::create(&temp.path().join("stopped"), &options(), queue())?;
    stopped.shutdown()?;
    assert!(matches!(
        Broker::new(stopped, CONTRACT, FIRST.session),
        Err(Error::UnknownOutcome)
    ));
    let broker = create(&temp.path().join("journal"))?;
    broker.file.shutdown()?;
    assert!(broker.stats().is_err());
    assert!(matches!(
        call(&broker, request(Op::Hello, FIRST)),
        Err(Error::UnknownOutcome)
    ));
    Ok(())
}
