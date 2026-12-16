//! Read-only diagnostics for a single partition.
use mpblaze_base::{
    engine::Inspector,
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
    let (command, path) = match (
        operation.as_deref().and_then(std::ffi::OsStr::to_str),
        args.next(),
        args.next(),
    ) {
        (Some("inspect"), Some(path), None) => (Command::Inspect, path),
        (Some("check"), Some(path), None) => (Command::Check, path),
        _ => return Err("usage: mpblaze <inspect|check> FILE".into()),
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
