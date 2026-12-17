//! Read-only diagnostics and explicit synchronization through a live owner.
use mpblaze_base::{
    engine::{ControlSocket, DailyTable, Inspector},
    maintenance::{Command, CommandControl, Mode},
};
use std::{
    io::{self, Write},
    path::Path,
    process::ExitCode,
};

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let operation = args.next();
    let (command, path) =
        match (
            operation.as_deref().and_then(std::ffi::OsStr::to_str),
            args.next(),
            args.next(),
        ) {
            (Some("inspect"), Some(path), None) => (Command::Inspect, path),
            (Some("check"), Some(path), None) => (Command::Check, path),
            (Some("force-sync"), Some(socket), None) => {
                let through = ControlSocket::force_sync(Path::new(&socket))?;
                writeln!(io::stdout().lock(), "force-sync: durable_through={through}")?;
                return Ok(());
            }
            (Some("route"), Some(root), Some(ns)) if args.next().is_none() => {
                let ns = ns.to_str().ok_or("invalid timestamp")?.parse::<i64>()?;
                let report = DailyTable::load(Path::new(&root))?.inspect_route(ns)?;
                writeln!(io::stdout().lock(), "{report}")?;
                return Ok(());
            }
            _ => return Err(
                "usage: mpblaze <inspect|check> FILE | route ROOT TIMESTAMP_NS | force-sync SOCKET"
                    .into(),
            ),
        };
    let checking = matches!(command, Command::Check);
    let report = Inspector::open(Path::new(&path))?.execute(command, Mode::ReadOnly, false)?;
    let degraded = report.iter().any(|event| event.component == "warning");
    let mut out = io::stdout().lock();
    for event in report {
        writeln!(out, "{}: {}", event.component, event.message)?;
    }
    out.flush()?;
    if checking && degraded {
        return Err("incomplete root pair".into());
    }
    Ok(())
}

fn main() -> ExitCode {
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("mpblaze: {error}");
            ExitCode::FAILURE
        }
    }
}
