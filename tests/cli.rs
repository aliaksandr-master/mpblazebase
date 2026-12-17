use std::{process::Command, sync::Mutex};

// Do not launch a child while another test is closing and reacquiring a lock.
static CLI: Mutex<()> = Mutex::new(());

#[test]
fn usage_is_actionable() {
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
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
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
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

pub mod common;

#[test]
fn cli_force_sync_contacts_only_the_explicit_owner() -> Result<()> {
    use mpblaze_base::{
        engine::{Buffered, QueueOptions},
        write::{Batch, Durability, Writer},
    };
    use std::{fs, os::unix::fs::PermissionsExt, sync::Arc, time::Duration};
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);

    let temp = tempfile::tempdir()?;
    let dir = temp.path().canonicalize()?;
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))?;
    let file = dir.join("partition");
    let socket = dir.join("sync");
    let owner = Arc::new(Buffered::create(
        &file,
        &common::options(),
        QueueOptions {
            max_delay: Duration::from_secs(30),
            ..QueueOptions::default()
        },
    )?);
    let run = |arg| {
        Command::new(env!("CARGO_BIN_EXE_mpblaze"))
            .arg("force-sync")
            .arg(arg)
            .output()
    };
    assert!(!run(&socket)?.status.success());
    let original = fs::read(&file)?;
    assert!(!run(&file)?.status.success());
    assert_eq!(fs::read(&file)?, original);
    let guard = owner.serve_control(&socket)?;
    let ticket = owner.accept(Batch {
        durability: Durability::Buffered,
        ..Batch::durable(vec![common::trade(42, 123)])
    })?;
    let result = run(&socket)?;
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    assert_eq!(
        result.stdout,
        format!("force-sync: durable_through={ticket}\n").as_bytes()
    );
    assert_eq!(owner.metrics()?.durable_through, ticket);
    drop(guard);
    assert!(!socket.try_exists()?);
    assert!(!run(&socket)?.status.success());
    Ok(())
}

#[test]
fn cli_route_reports_the_saved_generation_and_never_creates_a_partition() -> Result<()> {
    use mpblaze_base::{
        config::{Control, Settings},
        engine::Local,
        query::TableFactory,
    };
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir()?;
    let mut spec = common::options();
    let clock = &mut spec.schema.fields[1];
    clock.data_type.name = "timestamp".into();
    clock.data_type.parameters = vec!["ns".into()];
    spec.schema.key_fields.push(clock.id);
    let table = Local.create(&Settings::daily(dir.path(), spec.table_id, spec.schema, 2)?)?;
    let run = |ns: &str| {
        Command::new(env!("CARGO_BIN_EXE_mpblaze"))
            .arg("route")
            .arg(dir.path())
            .arg(ns)
            .output()
    };
    let epoch = run("0")?;
    assert!(epoch.status.success());
    assert!(
        String::from_utf8_lossy(&epoch.stdout)
            .contains("partition=19700101 generation=1 path=1970/01/01.mpart storage=Positioned")
    );
    let mut update = table.generate()?;
    update.version = 2;
    update.toml = update.toml.replace("generation = 1", "generation = 2");
    update.toml.push_str(
        r#"
[hints]
cache_pages = 9
"a,b" = 1
"x\n\u001b" = 2
"" = 3
"#,
    );
    table.reload(&update)?;
    let before = run("-1")?;
    assert!(before.status.success());
    let report = String::from_utf8_lossy(&before.stdout);
    assert!(report.contains("partition=19691231 generation=2 path=1969/12/31.mpart"));
    assert_eq!(report.lines().count(), 1);
    assert!(report.contains(r#"ignored_hints=["cache_pages", "a,b", "x\n\u{1b}", ""]"#));
    for bad in ["invalid", "9223372036854775808"] {
        assert!(!run(bad)?.status.success());
    }
    assert!(!dir.path().join("1969").exists());
    assert!(!dir.path().join("1970").exists());
    Ok(())
}

#[test]
fn compactable_cli_previews_do_not_switch_roots() -> Result<()> {
    use mpblaze_base::{
        accelerators::FileFactory,
        engine::Local,
        write::{Batch, Writer},
    };
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("compaction file");
    let mut profile = common::options();
    profile.enable_compaction()?;
    let file = Local.create_file(&path, &profile)?;
    file.accept(Batch::durable(vec![common::trade(2, 10)]))?;
    file.accept(Batch::durable(vec![common::trade(2, 20)]))?;
    let run = |op: &str, flags: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_mpblaze"))
            .arg(op)
            .arg(&path)
            .args(flags)
            .output()
    };
    assert!(!run("compact", &[])?.status.success());
    drop(file);
    let initial = std::fs::read(&path)?;
    let report = run("analyze", &[])?;
    assert!(report.status.success());
    assert!(String::from_utf8_lossy(&report.stdout).contains("reserve_bytes=134217728 "));
    assert!(!run("compact", &["--dry-run", "unused"])?.status.success());
    assert!(!run("compact", &["--apply"])?.status.success());
    for name in ["compact", "optimize", "defragment"] {
        let output = run(name, &["--dry-run"])?;
        assert!(output.status.success());
        assert!(String::from_utf8_lossy(&output.stdout).contains("published=false"));
        assert_eq!(std::fs::read(&path)?, initial);
    }
    assert!(run("compact", &[])?.status.success());
    assert!(run("optimize", &[])?.status.success());
    let report = run("analyze", &[])?;
    assert!(report.status.success());
    let message = String::from_utf8_lossy(&report.stdout);
    assert!(message.contains("trimmable_bytes="));
    assert!(!message.contains("trimmable_bytes=0 "));
    for name in [
        "defragment",
        "compact",
        "defragment",
        "optimize",
        "defragment",
    ] {
        let output = run(name, &[])?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(run("check", &[])?.status.success());
    }
    let report = run("analyze", &[])?;
    assert!(String::from_utf8_lossy(&report.stdout).contains("bank=0 "));
    assert_eq!(std::fs::read_dir(dir.path())?.count(), 1);
    Ok(())
}

#[test]
fn seal_cli_previews_a_closed_file_and_verifies_the_digest() -> Result<()> {
    use mpblaze_base::{
        accelerators::FileFactory,
        engine::Local,
        write::{Batch, Writer},
    };
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("archive file");
    let mut profile = common::options();
    profile.enable_sealing()?;
    let file = Local.create_file(&path, &profile)?;
    file.accept(Batch::durable(vec![common::trade(2, 20)]))?;
    let run = |op: &str, flags: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_mpblaze"))
            .arg(op)
            .arg(&path)
            .args(flags)
            .output()
    };
    assert!(!run("seal", &[])?.status.success());
    drop(file);
    let before = std::fs::read(&path)?;
    assert!(!run("verify", &[])?.status.success());
    assert!(!run("seal", &["--dryrun"])?.status.success());
    let preview = run("seal", &["--dry-run"])?;
    assert!(preview.status.success());
    assert!(String::from_utf8_lossy(&preview.stdout).contains("sealed=false"));
    assert_eq!(std::fs::read(&path)?, before);
    let done = run("seal", &[])?;
    assert!(done.status.success());
    let report = String::from_utf8_lossy(&done.stdout);
    assert!(report.contains("sealed=true through=1 visible_rows=1"));
    let digest = report.trim_end().split_once("digest=").unwrap().1;
    assert_eq!(digest.len(), 64);
    for cmd in ["inspect", "check", "verify"] {
        let output = run(cmd, &[])?;
        assert!(output.status.success());
        let message = String::from_utf8_lossy(&output.stdout);
        assert!(message.contains("state=SEALED"));
        assert!(message.contains(digest));
        assert!(message.contains(if cmd == "inspect" {
            "verified=false"
        } else {
            "verified=true"
        }));
    }
    assert!(!run("compact", &[])?.status.success());
    Ok(())
}

#[test]
fn explain_view_validates_all_definitions_without_changing_the_file() -> Result<()> {
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("day");
    let config = temp.path().join("views.toml");
    let golden = include_bytes!("../clients/conformance/raw-v2.golden");
    std::fs::write(&path, golden)?;
    let call = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_mpblaze"))
            .arg("explain-view")
            .arg(&path)
            .arg(&config)
            .args(args)
            .output()
    };
    std::fs::write(
        &config,
        "generation=1\n[views.prices]\nselect=['price_ticks']\n",
    )?;
    let report = call(&["prices"])?;
    assert!(report.status.success(), "{:?}", report.stderr);
    assert!(String::from_utf8_lossy(&report.stdout).contains("required=1,2\n"));
    for args in [&[][..], &["unknown"][..], &["prices", "extra"][..]] {
        assert!(!call(args)?.status.success());
    }
    std::fs::write(
        &config,
        "generation=2\n[views.prices]\nselect=['missing']\n",
    )?;
    assert!(!call(&["prices"])?.status.success());
    assert_eq!(std::fs::read(path)?, golden);
    Ok(())
}

#[test]
fn codegen_emits_only_valid_selections_and_preserves_input() -> Result<()> {
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp = tempfile::tempdir()?;
    let path = temp.path().join("day");
    let config = temp.path().join("views.toml");
    let golden = include_bytes!("../clients/conformance/raw-v2.golden");
    std::fs::write(&path, golden)?;
    let call = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_mpblaze"))
            .arg("codegen")
            .arg(&path)
            .arg(&config)
            .args(args)
            .output()
    };
    let source = "generation=1\n[views.prices]\nselect=['price_ticks']\n[views.total]\nselect=['sum(price_ticks)']\n";
    std::fs::write(&config, source)?;
    let result = call(&["prices"])?;
    assert!(result.status.success(), "{:?}", result.stderr);
    let text = std::str::from_utf8(&result.stdout).unwrap();
    assert!(text.contains("view_prices"));
    assert!(!text.contains("view_total"));
    let both = call(&["prices", "total"])?;
    assert!(both.status.success());
    assert_eq!(both.stdout, call(&["total", "prices"])?.stdout);
    for args in [&[][..], &["prices", "unknown"], &["total", "total"]] {
        let failed = call(args)?;
        assert!(!failed.status.success());
        assert_eq!(failed.stdout, b"");
    }
    assert_eq!(std::fs::read_to_string(config)?, source);
    assert_eq!(std::fs::read(path)?, golden);
    Ok(())
}

#[path = "evolution/cli.rs"]
mod evolution;
