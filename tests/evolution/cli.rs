use super::{CLI, Command, Result, common};
use mpblaze_base::{
    config::Settings,
    engine::{Cell, EvolvingDay},
    write::{Batch, Writer},
};
use std::{
    ffi::OsStr,
    fs, io,
    os::{
        fd::OwnedFd,
        unix::{ffi::OsStrExt, net::UnixStream},
    },
    path::Path,
    process::{Output, Stdio},
};

fn prepare(root: &Path, rebuild: bool) -> Result<()> {
    let base = common::options();
    let mut schema = base.schema;
    let mut ts = schema.fields[1].clone();
    ts.id = 7;
    ts.name = "event_time".into();
    ts.data_type.name = "timestamp".into();
    ts.data_type.parameters = vec!["ns".into()];
    schema.fields.push(ts);
    schema.key_fields.push(7);
    let source = Settings::daily(root, base.table_id, schema.clone(), 7)?;
    fs::write(root.join("mpblaze.toml"), &source.toml)?;
    let owner = EvolvingDay::create(source, 19_700_101)?;
    let (_, file) = owner.current()?;
    file.accept(Batch::durable(vec![vec![
        Cell::U64(42),
        Cell::I64(10),
        Cell::I64(0),
    ]]))?;
    let id = if rebuild {
        schema.key_fields.reverse();
        [72; 16]
    } else {
        base.table_id
    };
    let mut fee = schema.fields[1].clone();
    fee.id = 8;
    fee.name = "fee".into();
    fee.nullable = true;
    schema.fields.push(fee);
    schema.version = 2;
    let next = Settings::daily(root, id, schema, 7)?;
    fs::write(
        root.join("next.toml"),
        next.toml.replacen("generation = 1", "generation = 2", 1),
    )?;
    Ok(())
}

fn call(root: &Path, action: &str, flags: &[&str]) -> io::Result<Output> {
    Command::new(env!("CARGO_BIN_EXE_mpblaze"))
        .arg(action)
        .arg(root)
        .arg("next.toml")
        .args(flags)
        .output()
}
fn data(root: &Path) -> Result<std::path::PathBuf> {
    let head = fs::read_to_string(root.join("mpblaze-day.toml"))?;
    let nonce = head
        .split_whitespace()
        .nth(3)
        .ok_or(mpblaze_base::Error::Corrupt)?;
    Ok(root.join(format!("day-19700101-{nonce}.mpart")))
}

#[test]
fn evolution_cli_distinguishes_a_preview_and_an_explicit_switch() -> Result<()> {
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for rebuild in [false, true] {
        let temp = tempfile::tempdir()?;
        let root = temp.path();
        prepare(root, rebuild)?;
        let cmd = if rebuild { "rebuild" } else { "migrate" };
        let original = fs::read(root.join("mpblaze-day.toml"))?;
        let diff = call(root, "schema-diff", &[])?;
        assert!(diff.status.success());
        let summary = String::from_utf8_lossy(&diff.stdout);
        for expected in ["add id=8", "max_rows=", "ignored_hints=", "table="] {
            assert!(summary.contains(expected));
        }
        assert!(!call(root, cmd, &["--wrong"])?.status.success());
        assert!(!call(root, "schema-diff", &["--dry-run"])?.status.success());
        assert!(!call(root, cmd, &["--dry-run", "extra"])?.status.success());
        let preview = call(root, cmd, &["--dry-run"])?;
        assert!(preview.status.success());
        assert!(String::from_utf8_lossy(&preview.stdout).contains("applied=false"));
        assert_eq!(original, fs::read(root.join("mpblaze-day.toml"))?);
        let applied = call(root, cmd, &[])?;
        assert!(applied.status.success());
        assert!(String::from_utf8_lossy(&applied.stdout).contains("applied=true"));
        assert!(!call(root, cmd, &[])?.status.success());
        assert!(!call(root, cmd, &["--dry-run"])?.status.success());
        assert!(!call(root, "schema-diff", &[])?.status.success());
        assert_eq!(EvolvingDay::open(root)?.current()?.0.version, 2);
    }
    Ok(())
}

#[test]
fn unreadable_data_or_missing_owner_cannot_cut_over() -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    assert!(!call(root, "schema-diff", &[])?.status.success());
    prepare(root, false)?;
    let original = fs::read(root.join("mpblaze-day.toml"))?;
    let mut file = fs::OpenOptions::new().write(true).open(data(root)?)?;
    file.seek(SeekFrom::End(-32))?;
    file.write_all(&[0; 32])?;
    file.sync_all()?;
    for flags in [&[][..], &["--dry-run"]] {
        let output = call(root, "migrate", flags)?;
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("Corrupt"));
        assert_eq!(fs::read(root.join("mpblaze-day.toml"))?, original);
    }
    Ok(())
}

#[test]
fn failed_diagnostic_output_is_reported_before_any_switch() -> Result<()> {
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let temp = tempfile::tempdir()?;
    let root = temp.path();
    prepare(root, false)?;
    let previous = fs::read(root.join("mpblaze-day.toml"))?;
    let file = data(root)?;
    let views = root.join("views.toml");
    fs::write(
        &views,
        "generation=1\n[views.prices]\nselect=['price_ticks']",
    )?;
    for (action, path, flags) in [
        ("check", file.as_path(), vec![]),
        ("compact", file.as_path(), vec!["--dry-run"]),
        ("migrate", root, vec!["next.toml"]),
        ("route", root, vec!["0"]),
        ("codegen", file.as_path(), vec!["views.toml", "prices"]),
        ("explain-view", file.as_path(), vec!["views.toml", "prices"]),
    ] {
        let (output, peer) = UnixStream::pair()?;
        drop(peer);
        let failed = Command::new(env!("CARGO_BIN_EXE_mpblaze"))
            .current_dir(root)
            .arg(action)
            .arg(path)
            .args(flags)
            .stdout(Stdio::from(OwnedFd::from(output)))
            .output()?;
        assert!(!failed.status.success(), "{action}");
        assert!(
            String::from_utf8_lossy(&failed.stderr).contains("mpblaze:"),
            "{action}"
        );
    }
    assert_eq!(fs::read(root.join("mpblaze-day.toml"))?, previous);
    let invalid = OsStr::from_bytes(&[0xff]);
    for action in ["codegen", "explain-view"] {
        for (path, name) in [(file.as_path(), invalid), (root, OsStr::new("prices"))] {
            let failed = Command::new(env!("CARGO_BIN_EXE_mpblaze"))
                .arg(action)
                .arg(path)
                .arg(&views)
                .arg(name)
                .output()?;
            assert!(!failed.status.success());
        }
    }
    for ns in [
        invalid,
        OsStr::new("invalid"),
        OsStr::new("9223372036854775808"),
    ] {
        assert!(
            !Command::new(env!("CARGO_BIN_EXE_mpblaze"))
                .arg("route")
                .arg(root)
                .arg(ns)
                .output()?
                .status
                .success()
        );
    }
    Ok(())
}

#[test]
fn a_damaged_last_root_cannot_silently_drop_a_confirmed_batch() -> Result<()> {
    use std::io::{Seek, SeekFrom, Write};
    let _serial = CLI
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    for versioned in [false, true] {
        for commits in [1, 2] {
            let temp = tempfile::tempdir()?;
            let root = temp.path();
            let base = common::options();
            let mut schema = base.schema;
            let mut ts = schema.fields[1].clone();
            ts.id = 7;
            ts.name = "event_time".into();
            ts.data_type.name = "timestamp".into();
            ts.data_type.parameters = vec!["ns".into()];
            schema.fields.push(ts);
            schema.key_fields.push(7);
            let config = if versioned {
                let mut rev = schema.fields[0].clone();
                rev.id = 4;
                rev.name = "revision".into();
                schema.fields.push(rev);
                schema.revision_field = Some(4);
                Settings::daily_versioned(root, base.table_id, schema, 7)?
            } else {
                Settings::daily(root, base.table_id, schema, 7)?
            };
            let owner = EvolvingDay::create(config, 19_700_101)?;
            let (_, file) = owner.current()?;
            for i in 1..=commits {
                let mut row = vec![Cell::U64(i), Cell::I64(10), Cell::I64(0)];
                if versioned {
                    row.push(Cell::U64(4));
                }
                file.accept(Batch::durable(vec![row]))?;
            }
            drop(file);
            drop(owner);
            let before = fs::read(root.join("mpblaze-day.toml"))?;
            let mut raw = fs::OpenOptions::new().write(true).open(data(root)?)?;
            let (offset, length) = if commits == 1 {
                (16384, 136)
            } else {
                (104, 32)
            };
            raw.seek(SeekFrom::Start(offset))?;
            raw.write_all(&vec![0; length])?;
            raw.sync_all()?;
            assert!(matches!(
                EvolvingDay::open(root),
                Err(mpblaze_base::Error::Corrupt)
            ));
            for cmd in ["schema-diff", "migrate", "rebuild"] {
                let result = call(root, cmd, &[])?;
                assert!(!result.status.success());
                assert!(String::from_utf8_lossy(&result.stderr).contains("Corrupt"));
            }
            assert_eq!(fs::read(root.join("mpblaze-day.toml"))?, before);
        }
    }
    Ok(())
}
