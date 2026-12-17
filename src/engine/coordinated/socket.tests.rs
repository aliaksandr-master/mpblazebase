use std::{
    fs,
    os::unix::{
        fs::{PermissionsExt, symlink},
        net::UnixListener,
    },
    path::PathBuf,
    sync::mpsc,
};

use super::*;
use crate::engine::coordinated::{Epoch, Op, OwnerStats};

fn endpoint() -> Result<(tempfile::TempDir, PathBuf)> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().canonicalize()?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
    Ok((dir, path.join("owner")))
}

fn inspect() -> Request {
    Request::new(Op::Inspect, [0; 32], Epoch::default())
}

#[test]
fn private_endpoint_is_reserved_and_never_steals_an_existing_path() -> Result<()> {
    let (dir, path) = endpoint()?;
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o750))?;
    assert!(matches!(bind(&path), Err(Error::Unsupported)));
    assert!(matches!(call(&path, &inspect()), Err(Error::Unsupported)));
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))?;
    let alias = path.with_file_name("link");
    symlink(&path, &alias)?;
    assert!(matches!(bind(&alias), Err(Error::Conflict)));
    assert!(!path.try_exists()?);
    let server = bind(&path)?;
    assert!(matches!(bind(&path), Err(Error::Conflict)));
    assert!(matches!(call(&alias, &inspect()), Err(Error::Unsupported)));
    let link = path.with_file_name("alias");
    symlink(dir.path().canonicalize()?, &link)?;
    assert!(matches!(bind(&link.join("other")), Err(Error::Unsupported)));
    assert!(matches!(
        call(&link.join("owner"), &inspect()),
        Err(Error::Unsupported)
    ));
    fs::rename(&path, path.with_file_name("old"))?;
    let replacement = UnixListener::bind(&path)?;
    drop(server);
    assert!(path.try_exists()?);
    drop(replacement);
    assert!(matches!(bind(&path), Err(Error::Conflict)));
    assert!(matches!(call(&path, &inspect()), Err(Error::Io(_))));
    Ok(())
}

#[test]
fn one_half_closed_frame_per_connection_and_distinct_failure_classes() -> Result<()> {
    let (_dir, path) = endpoint()?;
    let mut server = bind(&path)?;
    let epoch = Epoch {
        session: [1; 16],
        number: 1,
    };
    server.start(move |mut stream| {
        let Ok(request) = wire::read_request(&mut stream) else {
            return;
        };
        let reply = match request.op {
            Op::Inspect => Ok(Reply {
                stats: OwnerStats {
                    epoch,
                    ..OwnerStats::default()
                },
                payload: vec![5; 1 << 20],
                ..Reply::default()
            }),
            Op::Read => Err(Error::StaleOwner),
            _ => {
                let _ = stream.write_all(b"truncated");
                return;
            }
        };
        let _ = wire::write_reply(&mut stream, reply);
        let _ = stream.flush();
    })?;
    assert!(matches!(server.start(|_| {}), Err(Error::Conflict)));
    let reply = call(&path, &inspect())?;
    assert_eq!(reply.stats.epoch, epoch);
    assert_eq!(reply.payload, vec![5; 1 << 20]);
    let mut request = Request::new(Op::Read, [1; 32], epoch);
    assert!(matches!(call(&path, &request), Err(Error::StaleOwner)));
    request.op = Op::Sync;
    assert!(matches!(call(&path, &request), Err(Error::UnknownOutcome)));
    request.ticket = 1;
    assert!(matches!(call(&path, &request), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn disconnect_during_request_is_uncertain() -> Result<()> {
    let (_dir, path) = endpoint()?;
    let mut server = bind(&path)?;
    server.start(|stream| {
        let _ = stream.read_exact(&mut [0]);
    })?;
    let mut request = Request::new(
        Op::Submit,
        [1; 32],
        Epoch {
            session: [1; 16],
            number: 1,
        },
    );
    request.payload = vec![3; 1 << 20];
    assert!(matches!(call(&path, &request), Err(Error::UnknownOutcome)));
    Ok(())
}

#[test]
fn one_deadline_covers_partial_reads_and_the_response() -> Result<()> {
    let (stream, mut peer) = UnixStream::pair()?;
    stream.set_nonblocking(true)?;
    let mut channel = Connection::new(stream, None);
    peer.write_all(b"a")?;
    let deadline = channel.deadline;
    let mut first = [0];
    channel.read_exact(&mut first)?;
    assert_eq!(first, *b"a");
    assert_eq!(channel.deadline, deadline);
    channel.deadline = Instant::now() + Duration::from_millis(20);
    assert!(matches!(channel.read(&mut [0]), Err(e) if e.kind() == io::ErrorKind::TimedOut));
    assert!(matches!(channel.write(b"a"), Err(e) if e.kind() == io::ErrorKind::TimedOut));
    Ok(())
}

#[test]
fn dropping_server_interrupts_and_joins_all_four_stalled_handlers() -> Result<()> {
    let (_dir, path) = endpoint()?;
    let mut server = bind(&path)?;
    let (ready, entered) = mpsc::channel();
    let (finished, exited) = mpsc::channel();
    server.start(move |stream| {
        let _ = ready.send(());
        let _ = finished.send(stream.read(&mut [0]).map_err(|e| e.kind()));
    })?;
    let mut peers = Vec::new();
    for _ in 0..4 {
        peers.push(UnixStream::connect(&path)?);
        entered.recv_timeout(TIMEOUT).map_err(io::Error::other)?;
    }
    peers.push(UnixStream::connect(&path)?);
    assert_eq!(
        entered.recv_timeout(Duration::from_millis(20)),
        Err(mpsc::RecvTimeoutError::Timeout)
    );
    let start = Instant::now();
    drop(server);
    assert!(start.elapsed() < TIMEOUT / 2);
    assert!(!path.try_exists()?);
    assert_eq!(
        exited.try_iter().collect::<Vec<_>>(),
        vec![Err(io::ErrorKind::ConnectionAborted); 4]
    );
    assert!(matches!(
        entered.try_recv(),
        Err(mpsc::TryRecvError::Disconnected)
    ));
    Ok(())
}

#[test]
fn readiness_lost_to_another_consumer_does_not_reset_the_deadline() -> Result<()> {
    let (stream, mut peer) = UnixStream::pair()?;
    stream.set_nonblocking(true)?;
    let mut connection = Connection::new(stream, None);
    peer.write_all(b"r")?;
    let mut attempts = 0;
    let deadline = connection.deadline;
    let mut byte = [0];
    assert_eq!(
        connection.transfer(PollFlags::IN, |stream| {
            attempts += 1;
            if attempts == 1 {
                return Err(io::ErrorKind::WouldBlock.into());
            }
            stream.read(&mut byte)
        })?,
        1
    );
    assert_eq!(attempts, 2);
    assert_eq!(byte, *b"r");
    assert_eq!(connection.deadline, deadline);
    Ok(())
}

#[test]
fn partial_start_never_services_queued_clients() -> Result<()> {
    let (_dir, path) = endpoint()?;
    let mut server = bind(&path)?;
    let _peer = UnixStream::connect(&path)?;
    let (tx, rx) = mpsc::channel();
    let mut launches = 0;
    let result = server.launch(
        move |_| {
            let _ = tx.send(());
        },
        |task| {
            launches += 1;
            if launches == WORKERS {
                return Err(io::Error::other("no threads left"));
            }
            thread::Builder::new().spawn(task)
        },
    );
    assert!(matches!(result, Err(Error::Io(_))));
    for handle in server.workers.drain(..) {
        assert!(handle.join().is_ok());
    }
    assert_eq!(rx.try_recv(), Err(mpsc::TryRecvError::Disconnected));
    Ok(())
}

#[test]
fn interrupted_wait_and_transient_accept_failure_keep_the_worker_alive() -> Result<()> {
    let (a, mut b) = UnixStream::pair()?;
    let mut waits = [
        Err(io::ErrorKind::Interrupted.into()),
        Ok(()),
        Ok(()),
        Ok(()),
        Err(io::ErrorKind::ConnectionAborted.into()),
    ]
    .into_iter();
    let mut connections = [
        Err(io::ErrorKind::WouldBlock.into()),
        Err(io::ErrorKind::ConnectionAborted.into()),
        Ok(a),
    ]
    .into_iter();
    let mut calls = 0;
    listen(
        || waits.next().unwrap(),
        || connections.next().unwrap(),
        |mut stream| {
            calls += 1;
            stream.write_all(b"ok").unwrap();
        },
    );
    let mut bytes = [0; 2];
    b.read_exact(&mut bytes)?;
    assert_eq!(bytes, *b"ok");
    assert_eq!(calls, 1);
    Ok(())
}
