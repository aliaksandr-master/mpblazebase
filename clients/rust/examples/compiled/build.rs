//! Consumer build script. Put mpblaze-base in dependencies and build-dependencies.
use mpblaze_base::{codegen::EntryPoint, engine::Inspector};
use std::{
    env, fs,
    path::{Path, PathBuf},
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo::rerun-if-changed=build.rs");
    println!("cargo::rerun-if-changed=quotes.mpart");
    println!("cargo::rerun-if-changed=views.toml");
    let source = Inspector::open(Path::new("quotes.mpart"))?.generate_views(
        Path::new("views.toml"),
        &["above_price", "totals"],
        EntryPoint::BuildScript,
    )?;
    fs::write(
        PathBuf::from(env::var_os("OUT_DIR").ok_or("missing OUT_DIR")?).join("selected.rs"),
        source,
    )?;
    Ok(())
}
