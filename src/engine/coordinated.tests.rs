use super::*;
use crate::{
    engine::{Cell, tests::trades},
    storage::FilesystemFactory,
};
use std::{
    fs,
    io::Write,
    net::Shutdown,
    os::unix::{fs::PermissionsExt, net::UnixStream},
    time::Duration,
};

fn service() -> Result<(tempfile::TempDir, LocalAuthority, PathBuf)> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
    let endpoint = root.join("s");
    let path = root.join("journal");
    let mut schema = trades::options().schema;
    schema.fields.push(crate::schema::Field {
        id: 3,
        name: "revision".into(),
        ..schema.fields[0].clone()
    });
    schema.revision_field = Some(3);
    let options = FileOptions::versioned([42; 16], 7, schema);
    let profile = Profile::MultiProcess {
        coordinator: LocalAuthority::NAME.into(),
    };
    let queue = QueueOptions {
        retention: Some(Duration::from_secs(30)),
        ..QueueOptions::default()
    };
    let caps = LocalAuthority::capabilities(&path)?;
    let denied = |opts: &FileOptions, sock: &Path| {
        LocalAuthority::create(&path, sock, opts, queue, &profile, &caps)
    };
    let plain = LocalFs.capabilities(path.to_str().ok_or(Error::Unsupported)?)?;
    assert!(LocalAuthority::create(&path, &endpoint, &options, queue, &profile, &plain).is_err());
    assert!(denied(&options, &path).is_err());
    let mut invalid = trades::options();
    invalid.storage.read_only = true;
    assert!(denied(&invalid, &endpoint).is_err());
    assert!(!path.exists());
    let authority = denied(&options, &endpoint)?;
    Ok((dir, authority, endpoint))
}

#[test]
fn replacing_rows_and_bad_requests_use_the_same_owner() -> Result<()> {
    let (_dir, authority, endpoint) = service()?;
    let mut options = trades::options();
    assert!(matches!(
        RemoteWriter::connect(&endpoint, &options),
        Err(Error::ContractMismatch)
    ));
    options.schema.fields.push(crate::schema::Field {
        id: 3,
        name: "revision".into(),
        ..options.schema.fields[0].clone()
    });
    options.schema.revision_field = Some(3);
    let options = FileOptions::versioned([42; 16], 7, options.schema);
    let client = RemoteWriter::connect(&endpoint, &options)?;
    assert_eq!(client.snapshot()?.rows, Vec::<Row>::new());
    let row = |v, p| vec![Cell::U64(7), Cell::I64(p), Cell::U64(v)];
    assert!(client.accept([0; 16], &[]).is_err());
    assert!(client.accept([0; 16], &[trades::trade(1, 1)]).is_err());
    let mut stream = UnixStream::connect(&endpoint)?;
    stream.write_all(&[0; 8])?;
    stream.shutdown(Shutdown::Write)?;
    assert!(wire::read_reply(&mut stream).is_err());
    assert_eq!(authority.stats()?.accepted, 0);
    let a = client.accept([1; 16], &[row(3, 10), row(2, 20)])?;
    assert_eq!(client.barrier(a)?, 1);
    let before = client.snapshot()?;
    assert_eq!(before.rows, [row(3, 10)]);
    let next = authority.handoff(client.epoch())?;
    let fresh = RemoteWriter::connect(&endpoint, &options)?;
    assert_eq!(fresh.epoch(), next);
    assert!(client.snapshot().is_err());
    assert!(client.force_sync().is_err());
    assert!(fresh.barrier(a).is_err());
    fresh.accept([2; 16], &[row(4, 30)])?;
    assert_eq!(fresh.force_sync()?, 2);
    assert_eq!(fresh.snapshot()?.rows, [row(4, 30)]);
    assert_eq!(before.rows, [row(3, 10)]);
    authority.shutdown()?;
    assert!(authority.acquire().is_err());
    assert!(RemoteWriter::connect(&endpoint, &options).is_err());
    Ok(())
}

#[test]
fn ambiguous_success_on_the_wrong_epoch_or_operation_is_never_an_acknowledgement() {
    let epoch = Epoch {
        session: [1; 16],
        number: 2,
    };
    for (op, value, bytes) in [
        (Op::Submit, 0, 0),
        (Op::Submit, 1, 1),
        (Op::Read, 0, 1),
        (Op::Read, 1, 0),
        (Op::Barrier, 0, 0),
        (Op::Barrier, 2, 0),
        (Op::Sync, 0, 0),
        (Op::Sync, 1, 0),
        (Op::Sync, 2, 0),
        (Op::Hello, 1, 0),
        (Op::Inspect, 0, 1),
    ] {
        let mut req = Request::new(op, [0; 32], epoch);
        req.ticket = 1;
        let reply = Reply {
            stats: OwnerStats {
                epoch,
                accepted: 2,
                durable: 1,
                pending: 1,
                ..OwnerStats::default()
            },
            value,
            payload: vec![0; bytes],
        };
        assert!(matches!(req.check(reply), Err(Error::UnknownOutcome)));
    }
    let sync = Request::new(Op::Sync, [0; 32], epoch);
    assert!(matches!(
        sync.check(Reply::default()),
        Err(Error::UnknownOutcome)
    ));
}

#[test]
fn a_poisoned_lease_never_allows_an_unverified_handoff() -> Result<()> {
    let (_dir, authority, _) = service()?;
    let token = authority.acquire()?;
    let epoch = authority.stats()?.epoch;
    std::thread::scope(|scope| {
        assert!(
            scope
                .spawn(|| {
                    let _lease = authority.lease.lock().unwrap();
                    panic!("lease owner interrupted");
                })
                .join()
                .is_err()
        );
    });
    assert!(authority.acquire().is_err());
    assert!(authority.validate(&token).is_err());
    assert!(authority.release(token).is_err());
    assert!(authority.handoff(epoch).is_err());
    assert_eq!(authority.stats()?.epoch, epoch);
    authority.shutdown()
}

#[test]
fn unavailable_endpoints_and_profiles_cannot_revalidate_leases() -> Result<()> {
    use std::os::unix::ffi::OsStrExt;
    let (dir, authority, endpoint) = service()?;
    let fence = authority.acquire()?;
    authority.shutdown()?;
    assert!(!authority.validate(&fence)?);
    assert!(authority.release(fence).is_err());
    let missing = dir.path().join("gone");
    assert!(RemoteWriter::inspect(&missing).is_err());
    assert!(LocalAuthority::capabilities(&missing.join("missing")).is_err());
    assert!(LocalAuthority::capabilities(Path::new(std::ffi::OsStr::from_bytes(&[255]))).is_err());
    let mut opts = trades::options();
    opts.storage.read_only = true;
    assert!(RemoteWriter::connect(&endpoint, &opts).is_err());
    opts.storage.read_only = false;
    opts.schema.fields[0].name = "x".repeat(1024 * 1024);
    assert!(RemoteWriter::connect(&endpoint, &opts).is_err());
    let profile = Profile::MultiProcess {
        coordinator: LocalAuthority::NAME.into(),
    };
    let queue = QueueOptions {
        retention: Some(Duration::from_secs(30)),
        ..QueueOptions::default()
    };
    let caps = LocalAuthority::capabilities(&missing)?;
    let open = |path: &Path| {
        LocalAuthority::create(
            path,
            &dir.path().join("other"),
            &trades::options(),
            queue,
            &profile,
            &caps,
        )
    };
    assert!(open(&missing.join("missing")).is_err());
    assert!(open(&dir.path().join("journal")).is_err());
    assert!(open(dir.path()).is_err());
    assert!(!dir.path().join("other").try_exists()?);
    Ok(())
}

#[test]
fn malformed_snapshot_from_an_endpoint_does_not_create_an_empty_result() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let root = dir.path().canonicalize()?;
    fs::set_permissions(&root, fs::Permissions::from_mode(0o700))?;
    let endpoint = root.join("s");
    let mut server = socket::bind(&endpoint)?;
    server.start(|mut stream| {
        let req = wire::read_request(&mut stream).unwrap();
        let stats = OwnerStats {
            epoch: Epoch {
                session: [1; 16],
                number: 1,
            },
            accepted: 1,
            durable: 1,
            ..OwnerStats::default()
        };
        let reply = match req.op {
            Op::Read => Reply {
                stats,
                value: 1,
                payload: vec![0; 4],
            },
            _ => Reply {
                stats,
                ..Reply::default()
            },
        };
        wire::write_reply(&mut stream, Ok(reply)).unwrap();
    })?;
    let client = RemoteWriter::connect(&endpoint, &trades::options())?;
    assert!(matches!(client.snapshot(), Err(Error::Corrupt)));
    Ok(())
}
