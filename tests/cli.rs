use std::process::Command;

#[test]
fn usage_is_actionable() {
    let binary = env!("CARGO_BIN_EXE_mpblaze");
    let output = Command::new(binary).output().unwrap();
    assert!(!output.status.success());
    assert_eq!(output.stdout, b"");
    assert!(String::from_utf8_lossy(&output.stderr).contains("inspect|check"));
}

use mpblaze_base::{
    Error, Result,
    engine::{Inspector, LocalFs},
    maintenance::{Command as Operation, CommandControl, Mode},
    storage::{Access, Filesystem, Profile},
};

#[test]
fn separate_process_and_inspection_never_modify_bytes() -> Result<()> {
    use std::fs;
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("partition with spaces");
    fs::write(
        &path,
        include_bytes!("../clients/conformance/raw-v2.golden"),
    )?;
    let run = |cmd: &str| {
        Command::new(env!("CARGO_BIN_EXE_mpblaze"))
            .arg(cmd)
            .arg(&path)
            .output()
            .unwrap()
    };
    let before = fs::read(&path)?;
    assert!(!run("delete").status.success());
    let alias = temp.path().join("alias");
    fs::hard_link(&path, &alias)?;
    let writer = LocalFs.open(
        alias.to_str().unwrap(),
        &Profile {
            name: "local".into(),
            access: Access::Auto,
            read_only: false,
        },
    )?;
    let conflict = run("inspect");
    assert!(!conflict.status.success());
    assert!(String::from_utf8_lossy(&conflict.stderr).contains("Conflict"));
    drop(writer);
    let inspector = Inspector::open(&path)?;
    assert!(matches!(
        inspector.execute(Operation::Compact, Mode::ReadOnly, false),
        Err(Error::Unsupported)
    ));
    assert!(
        inspector
            .execute(Operation::Check, Mode::Administrative, true)
            .is_err()
    );
    let report = inspector.execute(Operation::Check, Mode::ReadOnly, false)?;
    for command in ["inspect", "check"] {
        let output = run(command);
        assert!(output.status.success());
        assert_eq!(output.stderr, b"");
        let text = String::from_utf8(output.stdout).unwrap();
        assert!(text.contains("partition=7 generation=2 state=OPEN rows=4"));
        assert!(text.contains("price_ticks"));
        assert!(text.contains("Positioned"));
        assert!(text.contains("root: slot=0 generation=2"));
        assert!(text.contains("root: slot=1 generation=1"));
        assert!(!text.contains("warning"));
        for event in &report {
            assert!(text.contains(&format!("{}: {}", event.component, event.message)));
        }
    }
    drop(inspector);
    assert_eq!(before, fs::read(&path)?);
    for mode in ["invalid", "empty"] {
        let mut torn = before.clone();
        if mode == "empty" {
            torn[..136].fill(0);
        } else {
            torn[0] ^= 1;
        }
        fs::write(&path, &torn)?;
        for command in ["inspect", "check"] {
            let result = run(command);
            assert_eq!(result.status.success(), command == "inspect");
            let text = String::from_utf8(result.stdout).unwrap();
            assert!(text.contains(&format!("root: slot=0 {mode}")));
            assert!(text.contains("root: slot=1 generation=1"));
            assert!(text.contains("warning: incomplete root pair"));
        }
        assert_eq!(fs::read(&path)?, torn);
    }
    let mut broken = before;
    let end = broken.len() - 34;
    broken[end] ^= 128;
    fs::write(&path, &broken)?;
    assert!(run("inspect").status.success());
    let result = run("check");
    assert!(!result.status.success());
    assert_eq!(result.stdout, b"");
    assert!(String::from_utf8_lossy(&result.stderr).contains("Corrupt"));
    assert_eq!(fs::read(&path)?, broken);
    Ok(())
}
