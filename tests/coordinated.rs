//! One test process avoids temporary inheritance of unrelated file locks.
pub mod common;
use common::{options, trade};
use mpblaze_base::{
    Error, Result,
    engine::{Buffered, LocalAuthority, QueueOptions, RemoteWriter},
    process::{Coordinator, Fence, Profile},
    storage::Capability,
};
use std::{
    fs,
    io::{Read, Write},
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    process::{Command, Stdio},
    thread,
    time::{Duration, Instant},
};
const CHILD: &str = "MPB_OWNER_CASE";
fn config() -> QueueOptions {
    QueueOptions {
        retention: Some(Duration::from_secs(300)),
        max_delay: Duration::from_secs(10),
        ..QueueOptions::default()
    }
}
fn profile() -> Profile {
    Profile::MultiProcess {
        coordinator: LocalAuthority::NAME.into(),
    }
}
fn owner(root: &Path, create: bool) -> Result<LocalAuthority> {
    let path = root.join("journal");
    let socket = root.join("s");
    let caps = LocalAuthority::capabilities(&path)?;
    let open = if create {
        LocalAuthority::create
    } else {
        LocalAuthority::open
    };
    open(&path, &socket, &options(), config(), &profile(), &caps)
}
fn command(root: &Path, case: &str) -> Result<Command> {
    let mut command = Command::new(std::env::current_exe()?);
    command
        .args(["--exact", "coordinated_processes"])
        .env(CHILD, case)
        .current_dir(root);
    Ok(command)
}
fn wait_for(root: &Path, name: &str) {
    let start = Instant::now();
    while !root.join(name).exists() {
        assert!(
            start.elapsed() < Duration::from_secs(15),
            "waiting for {name}"
        );
        thread::sleep(Duration::from_millis(5));
    }
}
fn child(case: &str) -> Result<()> {
    let root = std::env::current_dir()?;
    let socket = root.join("s");
    match case {
        "owner" | "crash" => {
            let authority = owner(&root, true)?;
            let writer = RemoteWriter::connect(&socket, &options())?;
            let ticket = writer.accept([1; 16], &[trade(7, 100)])?;
            assert_eq!(writer.barrier(ticket)?, 1);
            if case == "crash" {
                std::process::exit(73);
            }
            fs::write("ready", [])?;
            std::io::stdin().read_exact(&mut [0])?;
            authority.shutdown()
        }
        "a" | "b" => {
            let client = RemoteWriter::connect(&socket, &options())?;
            let id = if case == "a" { 2 } else { 3 };
            let ticket = client.accept([id; 16], &[trade(7, i64::from(id))])?;
            assert_eq!(ticket.epoch(), client.epoch());
            let pending = format!("{case}.pending");
            fs::write(&pending, ticket.number().to_string())?;
            fs::rename(pending, case)?;
            std::io::stdin().read_exact(&mut [0])?;
            assert!(matches!(
                client.accept([9; 16], &[trade(7, 9)]),
                Err(Error::StaleOwner)
            ));
            assert!(matches!(client.barrier(ticket), Err(Error::StaleOwner)));
            Ok(())
        }
        _ => Err(Error::Unsupported),
    }
}

fn opt_in(root: &Path) -> Result<()> {
    let path = root.join("journal");
    let socket = root.join("s");
    let caps = LocalAuthority::capabilities(&path)?;
    assert!(
        caps.iter()
            .any(|c| matches!(c, Capability::CoordinatedWrites))
    );
    let start = |q, p: &Profile, c: &[Capability]| {
        LocalAuthority::create(&path, &socket, &options(), q, p, c)
    };
    assert!(start(config(), &Profile::SingleProcess, &caps).is_err());
    assert!(
        start(
            config(),
            &Profile::MultiProcess {
                coordinator: "missing".into()
            },
            &caps
        )
        .is_err()
    );
    assert!(start(config(), &profile(), &[]).is_err());
    assert!(start(QueueOptions::default(), &profile(), &caps).is_err());
    assert!(!path.exists() && !socket.exists());
    Ok(())
}

fn resume(mut child: std::process::Child) -> Result<()> {
    child.stdin.take().ok_or(Error::Corrupt)?.write_all(&[1])?;
    let output = child.wait_with_output()?;
    assert!(output.status.success(), "{output:?}");
    assert!(String::from_utf8_lossy(&output.stdout).contains("1 passed"));
    Ok(())
}
fn reject_aliases(root: &Path) -> Result<()> {
    let path = root.join("journal");
    assert!(Buffered::open(&path, &options(), config()).is_err());
    assert!(
        LocalAuthority::open(
            &path,
            &root.join("other"),
            &options(),
            config(),
            &profile(),
            &LocalAuthority::capabilities(&path)?
        )
        .is_err()
    );
    let alias = root.join("alias");
    fs::hard_link(&path, &alias)?;
    assert!(Buffered::open(&alias, &options(), config()).is_err());
    fs::remove_file(&alias)?;
    symlink(&path, &alias)?;
    assert!(Buffered::open(&alias, &options(), config()).is_err());

    Ok(())
}

fn lifecycle(root: &Path) -> Result<()> {
    let socket = root.join("s");
    let path = root.join("journal");
    opt_in(root)?;
    let original = command(root, "owner")?
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    wait_for(root, "ready");
    let old = RemoteWriter::connect(&socket, &options())?;
    let lost = old.accept([1; 16], &[trade(7, 100)])?;
    let copy = old.snapshot()?;
    let before = fs::read(&path)?;
    reject_aliases(root)?;
    assert_eq!(before, fs::read(&path)?);
    resume(original)?;
    assert!(!socket.exists());
    assert!(old.force_sync().is_err());
    let authority = owner(root, false)?;
    let client = RemoteWriter::connect(&socket, &options())?;
    assert_ne!(old.epoch().session, client.epoch().session);
    let lost_fence = || Fence {
        owner: format!("{:032x}", u128::from_be_bytes(old.epoch().session)),
        epoch: 1,
    };
    let lease = authority.acquire()?;
    assert!(authority.acquire().is_err());
    assert!(!authority.validate(&lost_fence())?);
    assert!(authority.release(lost_fence()).is_err());
    assert!(authority.validate(&lease)?);
    assert!(matches!(
        old.accept([9; 16], &[trade(7, 9)]),
        Err(Error::StaleOwner)
    ));
    assert!(matches!(client.barrier(lost), Err(Error::StaleOwner)));
    assert_eq!(client.accept([1; 16], &[trade(7, 100)])?.number(), 1);
    assert!(matches!(
        client.accept([1; 16], &[trade(7, 101)]),
        Err(Error::Conflict)
    ));
    assert_eq!(before, fs::read(&path)?);
    let mut children = Vec::new();
    for case in ["a", "b"] {
        children.push(
            command(root, case)?
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()?,
        );
    }
    for case in ["a", "b"] {
        wait_for(root, case);
    }
    let mut tickets = [
        fs::read_to_string(root.join("a"))?,
        fs::read_to_string(root.join("b"))?,
    ];
    tickets.sort();
    assert_eq!(tickets, ["2", "3"]);
    assert_eq!(authority.stats()?.accepted, 3);
    let duplicate = Fence {
        owner: lease.owner.clone(),
        epoch: lease.epoch,
    };
    authority.release(lease)?;
    assert!(!authority.validate(&duplicate)?);
    assert!(authority.release(duplicate).is_err());
    assert_eq!(authority.stats()?.durable, 3);
    let bytes = fs::read(&path)?;
    for child in children {
        resume(child)?;
    }
    assert_eq!(bytes, fs::read(&path)?);
    let stats = RemoteWriter::inspect(&socket)?;
    assert!(stats.fenced >= 5);
    assert_eq!((stats.epoch.number, stats.pins, stats.pending), (2, 0, 0));
    let output = Command::new(env!("CARGO_BIN_EXE_mpblaze"))
        .arg("owner-status")
        .arg(&socket)
        .output()?;
    assert!(output.status.success(), "{output:?}");
    assert!(
        String::from_utf8_lossy(&output.stdout)
            .contains("epoch=2 accepted=3 durable=3 pending=0 pins=0")
    );
    let current = RemoteWriter::connect(&socket, &options())?;
    assert_eq!(current.snapshot()?.rows.len(), 3);
    assert_eq!(copy.rows, [trade(7, 100)]);
    let fence = authority.acquire()?;
    assert!(authority.handoff(old.epoch()).is_err());
    assert!(authority.validate(&fence)?);
    authority.handoff(current.epoch())?;
    assert!(!authority.validate(&fence)?);
    authority.shutdown()?;
    assert!(current.snapshot().is_err());
    Ok(())
}

#[test]
fn coordinated_processes() -> Result<()> {
    if let Ok(case) = std::env::var(CHILD) {
        return child(&case);
    }
    let dir = tempfile::tempdir()?;
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700))?;
    let root = dir.path().canonicalize()?;
    lifecycle(&root)?;
    let crash = root.join("crash");
    fs::create_dir(&crash)?;
    fs::set_permissions(&crash, fs::Permissions::from_mode(0o700))?;
    let output = command(&crash, "crash")?.output()?;
    assert_eq!(output.status.code(), Some(73), "{output:?}");
    assert!(owner(&crash, false).is_err());
    let endpoint = crash.join("fresh");
    let path = crash.join("journal");
    let authority = LocalAuthority::open(
        &path,
        &endpoint,
        &options(),
        config(),
        &profile(),
        &LocalAuthority::capabilities(&path)?,
    )?;
    let client = RemoteWriter::connect(&endpoint, &options())?;
    assert_eq!(client.accept([1; 16], &[trade(7, 100)])?.number(), 1);
    assert_eq!(client.snapshot()?.rows, [trade(7, 100)]);
    authority.shutdown()
}
