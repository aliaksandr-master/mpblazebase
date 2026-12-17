//! Local file diagnostics, maintenance and synchronization through a live owner.
#[path = "mpblaze/host_io.rs"]
mod host_io;

use mpblaze_base::{
    codegen::EntryPoint,
    engine::{ControlSocket, DailyTable, EvolvingDay, Inspector, Partition, RemoteWriter},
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

fn evolution(
    action: &str,
    root: &Path,
    candidate: &Path,
    dry_run: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let owner = EvolvingDay::open(root)?;
    let plan = match action {
        "schema-diff" => owner
            .proposed(candidate, false)
            .or_else(|_| owner.proposed(candidate, true))?,
        _ => owner.proposed(candidate, action == "rebuild")?,
    };
    let from = &plan.schema.from;
    let to = &plan.schema.to;
    let mut out = io::stdout().lock();
    writeln!(
        out,
        "generation={} next={} schema={} next_schema={} rebuild={} keys={:?}->{:?} sort={:?}->{:?}",
        plan.from.version,
        plan.to.version,
        from.version,
        to.version,
        plan.schema.rebuild,
        from.key_fields,
        to.key_fields,
        from.sort_key,
        to.sort_key
    )?;
    writeln!(out, "{}", owner.explain(&plan)?)?;
    for field in &to.fields[from.fields.len()..] {
        writeln!(
            out,
            "add id={} name={:?} type={:?} default=NULL",
            field.id, field.name, field.data_type
        )?;
    }
    if action != "schema-diff" {
        let report = if dry_run {
            owner.preview(&plan)?
        } else {
            owner.execute(&plan)?
        };
        writeln!(
            out,
            "applied={} through={} rows={} visible={} payload_bytes={} control={} digest={:02x?}",
            !dry_run,
            report.through,
            report.rows,
            report.visible,
            report.payload_bytes,
            report.control,
            report.digest
        )?;
    }
    out.flush()?;
    Ok(())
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
            (Some("bridge"), Some(mode), Some(profile)) if args.len() == 1 => {
                let file = args.next().ok_or("missing file")?;
                host_io::run(mode.to_str().ok_or("invalid mode")?, profile.to_str().ok_or("invalid profile")?, Path::new(&file))?;
                return Ok(());
            }
            (Some(action @ ("schema-diff"|"migrate"|"rebuild")),Some(root),Some(candidate)) => {
                let dry_run = match args.next() {
                    None => false,
                    Some(flag) if flag=="--dry-run" && action!="schema-diff" && args.next().is_none() => true,
                    _ => return Err("invalid migration arguments".into()),
                };
                return evolution(action, Path::new(&root), Path::new(&candidate),dry_run);
            }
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
            (Some("owner-status"),Some(socket),None) => {
                let s=RemoteWriter::inspect(Path::new(&socket))?;
                writeln!(io::stdout().lock(),"owner: session={:032x} epoch={} accepted={} durable={} pending={} pins={} fenced={} retries={}",u128::from_be_bytes(s.epoch.session),s.epoch.number,s.accepted,s.durable,s.pending,s.pins,s.fenced,s.retries)?;
                return Ok(());
            }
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
                "usage: mpblaze <inspect|check|analyze|verify> FILE | bridge <create|open|read> <append|mutable> FILE | codegen FILE VIEWS NAME... | explain-view FILE VIEWS NAME | schema-diff ROOT NEXT | <migrate|rebuild> ROOT NEXT [--dry-run] | route ROOT TIMESTAMP_NS | owner-status SOCKET | force-sync SOCKET | <compact|optimize|defragment|seal> FILE [--dry-run]"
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
