//! Create a reusable schema fixture and choose two views for generation.
#[path = "compiled/fixture.rs"]
mod fixture;

use fixture::{SOURCE, UNIT, options, quote};
use mpblaze_base::{
    Error, Result,
    accelerators::FileFactory,
    codegen::{EntryPoint, Generator},
    engine::{Local, ViewCatalog},
    write::{Batch, Writer},
};
use std::{fs::File, io::Write, path::Path, time::Instant};

fn main() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [path, views] = args.as_slice() else {
        return Err(Error::InvalidSchema);
    };
    let mut output = File::create_new(views)?;
    output.write_all(SOURCE.as_bytes())?;
    output.sync_all()?;
    drop(output);
    let file = Local.create_file(Path::new(path), &options())?;
    file.accept(Batch::durable(vec![
        quote(2, Some(120 * UNIT)),
        quote(1, Some(90 * UNIT)),
        quote(3, None),
    ]))?;
    let compiler = ViewCatalog::load(&file, Path::new(views))?.compiler()?;
    let plans = compiler.parse(SOURCE)?;
    let start = Instant::now();
    let source = compiler.generate(&plans[..2], EntryPoint::BuildScript)?;
    let elapsed = start.elapsed();
    assert_eq!(
        source,
        compiler.selected(&["totals", "above_price"], EntryPoint::CommandLine)?
    );
    println!(
        "generation_us={} bytes={}",
        elapsed.as_micros(),
        source.len()
    );
    Ok(())
}
