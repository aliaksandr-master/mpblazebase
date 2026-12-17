//! Local file diagnostics, maintenance and synchronization through a live owner.
use mpblaze_base::{
    codegen::EntryPoint,
    engine::{ControlSocket, DailyTable, Inspector, Partition},
    maintenance::{Command, CommandControl, Mode},
};
use std::{
    io::{self, Write},
    path::Path,
    process::ExitCode,
};

fn report(events: &[mpblaze_base::maintenance::Diagnostic]) -> io::Result<()> {
    let mut out = io::stdout().lock();
    for event in events {
        writeln!(out, "{}: {}", event.component, event.message)?;
    }
    out.flush()
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let operation = args.next();
    let (command, path) =
        match (
            operation.as_deref().and_then(std::ffi::OsStr::to_str),
            args.next(),
            args.next(),
        ) {
            (Some("codegen"), Some(path), Some(views)) if args.len() > 0 => {
                let names = args.collect::<Vec<_>>();
                let names = names.iter().map(|name| name.to_str().ok_or("invalid view name")).collect::<Result<Vec<_>, _>>()?;
                let source = Inspector::open(Path::new(&path))?.generate_views(Path::new(&views), &names, EntryPoint::CommandLine)?;
                let mut out = io::stdout().lock();
                out.write_all(&source)?;
                out.flush()?;
                return Ok(());
            }
            (Some("explain-view"), Some(path), Some(views)) if args.len() == 1 => {
                let name = args.next().ok_or("missing view name")?;
                let name = name.to_str().ok_or("invalid view name")?;
                let message = Inspector::open(Path::new(&path))?.explain_view(Path::new(&views), name)?;
                writeln!(io::stdout().lock(), "{message}")?;
                return Ok(());
            }
            (Some("analyze"), Some(path), None) => (Command::Analyze, path),
            (Some(operation @ ("compact" | "optimize" | "defragment" | "seal")), Some(path), flag)
                if flag.as_ref().is_none_or(|f| f == "--dry-run") && args.next().is_none() => {
                let command = match operation {
                    "compact" => Command::Compact,
                    "optimize" => Command::Optimize,
                    "seal" => Command::Seal,
                    _ => Command::Defragment,
                };
                let events = Partition::maintain_file(Path::new(&path), command, flag.is_some())?;
                report(&events)?;
                return Ok(());
            }
            (Some("inspect"), Some(path), None) => (Command::Inspect, path),
            (Some("verify"), Some(path), None) => (Command::Verify, path),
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
                "usage: mpblaze <inspect|check|analyze|verify> FILE | codegen FILE VIEWS NAME... | explain-view FILE VIEWS NAME | route ROOT TIMESTAMP_NS | force-sync SOCKET | <compact|optimize|defragment|seal> FILE [--dry-run]"
                    .into(),
            ),
        };
    let checking = matches!(command, Command::Check | Command::Verify);
    let events = Inspector::open(Path::new(&path))?.execute(command, Mode::ReadOnly, false)?;
    let degraded = events.iter().any(|event| event.component == "warning");
    report(&events)?;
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
