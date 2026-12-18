//! Keep process launches separate from other test threads holding file locks.
pub mod common;
use common::{options, trade};
use mpblaze_base::{
    Error, Result,
    accelerators::FileFactory,
    concurrency::{Snapshot, Snapshots},
    engine::Local,
    query::{Query, Reader},
    write::{Batch, Writer},
};
use std::{
    env, fs,
    io::{self, BufRead, BufReader, Read, Write},
    path::Path,
    process::{Command, Stdio},
};

#[test]
fn another_process_reads_its_copy_during_later_commits() -> Result<()> {
    const CHILD: &str = "MPB_SNAPSHOT_READER";
    if env::var_os(CHILD).is_some() {
        let mut descriptor = options();
        descriptor.storage.read_only = true;
        assert!(matches!(
            Local.open_file(Path::new("live"), &descriptor),
            Err(Error::Conflict)
        ));
        let reader = Local.open_file(Path::new("copy"), &descriptor)?;
        let guard = reader.snapshot()?;
        assert_eq!(guard.visible_through(), 1);
        io::stdout().write_all(b"\nPINNED\n")?;
        io::stdout().flush()?;
        io::stdin().read_exact(&mut [0])?;
        let latest = Local.open_file(Path::new("latest"), &descriptor)?;
        assert_eq!(latest.snapshot()?.visible_through(), 3);
        let rows = reader
            .read(&guard, &Query::all(reader.schema()))?
            .collect::<Result<Vec<_>>>()?;
        assert_eq!(rows, [trade(1, 20)]);
        return Ok(());
    }

    let dir = tempfile::tempdir()?;
    let copy = dir.path().join("copy");
    let writer = Local.create_file(&dir.path().join("live"), &options())?;
    writer.accept(Batch::durable(vec![trade(1, 20)]))?;
    assert_eq!(writer.publish_snapshot(&copy)?, 1);
    assert!(fs::metadata(&copy)?.permissions().readonly());
    let mut child = Command::new(env::current_exe()?)
        .args([
            "--exact",
            "another_process_reads_its_copy_during_later_commits",
        ])
        .env(CHILD, "1")
        .current_dir(dir.path())
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()?;
    let mut output = BufReader::new(child.stdout.take().unwrap());
    let mut line = String::new();
    while line.trim() != "PINNED" {
        line.clear();
        assert_ne!(output.read_line(&mut line)?, 0, "reader exited before pin");
    }
    writer.accept(Batch::durable(vec![trade(2, 30)]))?;
    writer.accept(Batch::durable(vec![trade(3, 40)]))?;
    assert_eq!(writer.publish_snapshot(&dir.path().join("latest"))?, 3);
    child.stdin.take().unwrap().write_all(&[1])?;
    assert!(child.wait()?.success());
    Ok(())
}
