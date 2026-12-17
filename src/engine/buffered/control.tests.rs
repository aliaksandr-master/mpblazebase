use std::{fs, os::unix::fs::PermissionsExt, path::Path};

use super::*;
use crate::{
    engine::{QueueOptions, tests::trades},
    write::{Batch, Durability},
};

fn owner(dir: &Path) -> Result<Arc<Buffered>> {
    let options = QueueOptions {
        max_delay: Duration::from_secs(30),
        ..QueueOptions::default()
    };
    Ok(Arc::new(Buffered::create(
        &dir.join("file"),
        &trades::options(),
        options,
    )?))
}

fn submit(owner: &Buffered) -> Result<u64> {
    owner.accept(Batch {
        durability: Durability::Buffered,
        ..Batch::durable(vec![trades::trade(2, 5)])
    })
}

#[test]
fn owner_requires_admin_and_dry_run_never_publishes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let owner = owner(dir.path())?;
    let ticket = submit(&owner)?;
    let before = fs::read(dir.path().join("file"))?;
    assert!(matches!(
        owner.execute(Command::ForceSync, Mode::ReadOnly, false),
        Err(Error::Unsupported)
    ));
    assert!(matches!(
        owner.execute(Command::Compact, Mode::Administrative, true),
        Err(Error::Unsupported)
    ));
    let preview = owner.execute(Command::ForceSync, Mode::Administrative, true)?;
    assert_eq!(preview[0].message, format!("preview accepted={ticket}"));
    let diagnostic = owner.diagnostics(Mode::ReadOnly)?;
    assert!(diagnostic[0].message.contains("durable_through=0"));
    assert_eq!(before, fs::read(dir.path().join("file"))?);
    let synced = owner.execute(Command::ForceSync, Mode::Administrative, false)?;
    assert_eq!(synced[0].message, format!("durable_through={ticket}"));
    assert_eq!(owner.metrics()?.durable_through, ticket);
    Ok(())
}

#[test]
fn only_private_directories_and_unused_paths_are_allowed() -> Result<()> {
    use std::os::unix::fs::symlink;
    let dir = tempfile::tempdir()?;
    let path = dir.path().canonicalize()?;
    let owner = owner(&path)?;
    let socket = path.join("sync");
    fs::set_permissions(&path, fs::Permissions::from_mode(0o755))?;
    assert!(owner.serve_control(&socket).is_err());
    assert!(ControlSocket::force_sync(&socket).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
    for bad in [
        Path::new("/").to_owned(),
        path.join("missing/sync"),
        path.join("x".repeat(256)),
        path.join("x".repeat(108)),
    ] {
        assert!(owner.serve_control(&bad).is_err());
        assert!(ControlSocket::force_sync(&bad).is_err());
    }
    assert!(owner.serve_control(&path.join("file")).is_err());
    let alias = path.join("alias");
    symlink(&socket, &alias)?;
    assert!(owner.serve_control(&alias).is_err());
    assert!(alias.is_symlink());
    assert!(!socket.try_exists()?);
    let link = path.join("link");
    symlink(&path, &link)?;
    assert!(owner.serve_control(&link.join("sync")).is_err());
    assert!(owner.serve_control(&socket.join(".")).is_err());
    let server = owner.serve_control(&socket)?;
    assert!(owner.serve_control(&socket).is_err());
    assert!(ControlSocket::force_sync(&alias).is_err());
    assert_eq!(ControlSocket::force_sync(&socket)?, 0);
    let long = path.join("y".repeat(108));
    fs::rename(&socket, &long)?;
    assert!(ControlSocket::force_sync(&long).is_err());
    fs::rename(&long, &socket)?;
    fs::remove_file(&socket)?;
    fs::write(&socket, b"replacement")?;
    drop(server);
    assert_eq!(fs::read(&socket)?, b"replacement");
    let stale = path.join("stale");
    drop(std::os::unix::net::UnixListener::bind(&stale)?);
    assert!(ControlSocket::force_sync(&stale).is_err());
    assert!(owner.serve_control(&stale).is_err());
    Ok(())
}

#[test]
fn malformed_frames_cannot_trigger_or_acknowledge_a_barrier() -> Result<()> {
    use std::{
        io::{Read, Write},
        net::Shutdown,
        os::unix::net::{UnixListener, UnixStream},
    };

    let dir = tempfile::tempdir()?;
    let path = dir.path().canonicalize()?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
    let file = owner(&path)?;
    let socket = path.join("sync");
    let guard = file.serve_control(&socket)?;
    let ticket = submit(&file)?;
    for bad in [b"bad".as_slice(), b"MPB1FAIL", b"MPB1SYNC!"] {
        let mut stream = UnixStream::connect(&socket)?;
        stream.set_read_timeout(Some(TIMEOUT))?;
        stream.write_all(bad)?;
        stream.shutdown(Shutdown::Write)?;
        assert_eq!(stream.read(&mut [0])?, 0);
    }
    let mut idle = UnixStream::connect(&socket)?;
    idle.set_read_timeout(Some(TIMEOUT))?;
    assert_eq!(idle.read(&mut [0])?, 0);
    assert_eq!(file.metrics()?.durable_through, 0);
    assert_eq!(ControlSocket::force_sync(&socket)?, ticket);
    drop(guard);
    let listener = UnixListener::bind(&socket)?;
    listener.set_nonblocking(true)?;
    for reply in [
        b"FAKEDONE12345678".as_slice(),
        b"MPB1DONE12345678!",
        b"MPB1DONE",
        b"",
    ] {
        thread::scope(|scope| {
            scope.spawn(|| {
                let start = Instant::now();
                let mut client = loop {
                    if let Ok((client, _)) = listener.accept() {
                        break client;
                    }
                    assert!(start.elapsed() < TIMEOUT);
                    thread::sleep(Duration::from_millis(1));
                };
                client.set_nonblocking(false).unwrap();
                client.set_read_timeout(Some(TIMEOUT)).unwrap();
                let mut request = Vec::new();
                client.read_to_end(&mut request).unwrap();
                assert_eq!(request, b"MPB1SYNC");
                client.write_all(reply).unwrap();
            });
            assert!(matches!(
                ControlSocket::force_sync(&socket),
                Err(Error::Corrupt | Error::UnknownOutcome)
            ));
        });
    }
    Ok(())
}

#[test]
fn pressure_never_acknowledges_a_barrier() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().canonicalize()?;
    fs::set_permissions(&path, fs::Permissions::from_mode(0o700))?;
    let file = Arc::new(Buffered::create(
        &path.join("file"),
        &trades::options(),
        QueueOptions {
            max_waiters: 1,
            ..QueueOptions::default()
        },
    )?);
    let socket = path.join("sync");
    let _guard = file.serve_control(&socket)?;
    let lock = file.file.state()?;
    let ticket = submit(&file)?;
    let pending = crate::write::AsyncWriter::wait(&*file, ticket, Durability::Durable);
    assert!(matches!(
        file.execute(Command::ForceSync, Mode::Administrative, false),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        ControlSocket::force_sync(&socket),
        Err(Error::UnknownOutcome)
    ));
    drop(pending);
    drop(lock);
    assert_eq!(ControlSocket::force_sync(&socket)?, ticket);
    Ok(())
}

#[test]
fn poisoned_signal_state_cannot_install_or_report_success() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = owner(dir.path())?;
    thread::scope(|scope| {
        let failed = scope.spawn(|| {
            let _guard = file.signals.lock().unwrap();
            panic!("simulated signal setup failure");
        });
        assert!(failed.join().is_err());
    });
    assert!(matches!(file.signal_result(), Err(Error::UnknownOutcome)));
    assert!(matches!(file.install_signals(), Err(Error::UnknownOutcome)));
    Ok(())
}

fn wait_for_signal(file: &Buffered) -> Result<()> {
    let start = Instant::now();
    while file.signal_result()?.is_none() {
        assert!(start.elapsed() < TIMEOUT * 2);
        thread::sleep(Duration::from_millis(5));
    }
    Ok(())
}

#[test]
fn signal_notifies_only_the_opted_in_child() -> Result<()> {
    const CHILD: &str = "MPB_SIGNAL_TEST";
    if let Some(value) = std::env::var_os(CHILD) {
        let dir = tempfile::tempdir()?;
        let file = owner(dir.path())?;
        assert!(file.signal_result()?.is_none());
        assert!(file.install_signals_timeout(Duration::ZERO).is_err());
        file.install_signals()?;
        assert!(matches!(file.install_signals(), Err(Error::Conflict)));
        let ticket = submit(&file)?;
        signal_hook::low_level::raise(if value == "int" { SIGINT } else { SIGTERM })?;
        wait_for_signal(&file)?;
        assert_eq!(file.metrics()?.durable_through, ticket);
        assert!(submit(&file).is_err());
        assert!(file.signal_result()?.is_none());
        drop(file);
        let pending = tempfile::tempdir()?;
        let file = owner(pending.path())?;
        file.install_signals()?;
        let weak = Arc::downgrade(&file);
        drop(file);
        assert!(weak.upgrade().is_none());
        let blocked = tempfile::tempdir()?;
        let file = owner(blocked.path())?;
        let lock = file.file.state()?;
        file.install_signals_timeout(Duration::from_millis(1))?;
        let ticket = submit(&file)?;
        signal_hook::low_level::raise(SIGTERM)?;
        assert!(
            matches!(wait_for_signal(&file), Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::TimedOut)
        );
        drop(lock);
        file.shutdown_timeout(TIMEOUT)?;
        assert_eq!(file.metrics()?.durable_through, ticket);
        return Ok(());
    }
    for kind in ["int", "term"] {
        let result = std::process::Command::new(std::env::current_exe()?)
            .args(["--exact", thread::current().name().unwrap()])
            .env(CHILD, kind)
            .output()?;
        assert!(
            result.status.success() && String::from_utf8_lossy(&result.stdout).contains("1 passed"),
            "{result:?}"
        );
    }
    Ok(())
}
