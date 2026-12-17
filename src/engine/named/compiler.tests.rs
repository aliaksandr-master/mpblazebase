use super::*;
use crate::{
    accelerators::FileFactory,
    engine::{Local, tests::trades},
};

const SOURCE: &str = "generation=1\n[views.prices]\nselect=['price_ticks']\n[views.ids]\nselect=['trade_id']\n[views.count]\nselect=['count(*)']";

#[test]
fn pin_selected_plans_and_reject_tampering() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    let catalog = ViewCatalog::from_toml(&file, SOURCE)?;
    let compiler = catalog.compiler()?;
    let mut plans = compiler.parse(SOURCE)?;
    let one = compiler.selected(&["prices"], EntryPoint::BuildScript)?;
    let text = std::str::from_utf8(&one).unwrap();
    assert!(text.contains("view_prices"));
    assert!(!text.contains("view_ids"));
    assert!(text.contains(env!("CARGO_PKG_VERSION")));
    assert_ne!(
        one,
        compiler.render(
            [("prices", None)].into_iter(),
            EntryPoint::BuildScript,
            "other"
        )?
    );
    let all = compiler.generate(&plans, EntryPoint::CommandLine)?;
    plans.reverse();
    assert_eq!(all, compiler.generate(&plans, EntryPoint::BuildScript)?);
    assert!(compiler.generate(&plans, EntryPoint::Macro).is_err());
    for names in [&[][..], &["bad"], &["ids", "ids"]] {
        assert!(compiler.selected(names, EntryPoint::CommandLine).is_err());
    }
    plans[0].definition.expressions.clear();
    assert!(compiler.generate(&plans, EntryPoint::CommandLine).is_err());
    let updated = SOURCE
        .replace("generation=1", "generation=2")
        .replace("price_ticks", "trade_id");
    catalog.reload(&updated)?;
    assert_eq!(
        one,
        compiler.selected(&["prices"], EntryPoint::CommandLine)?
    );
    let current = catalog.compiler()?;
    assert_ne!(one, current.selected(&["prices"], EntryPoint::BuildScript)?);
    assert!(
        compiler
            .generate(&current.parse(&updated)?, EntryPoint::CommandLine)
            .is_err()
    );
    Ok(())
}

#[test]
fn generate_against_the_inspected_header_only() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let views = dir.path().join("views.toml");
    let file = Local.create_file(&path, &trades::options())?;
    let expected = ViewCatalog::from_toml(&file, SOURCE)?
        .compiler()?
        .selected(&["count"], EntryPoint::BuildScript)?;
    drop(file);
    std::fs::write(&views, SOURCE)?;
    let inspector = Inspector::open(&path)?;
    assert_eq!(
        expected,
        inspector.generate_views(&views, &["count"], EntryPoint::CommandLine)?
    );
    std::fs::write(&views, SOURCE.replace("price_ticks", "missing"))?;
    assert!(
        inspector
            .generate_views(&views, &["count"], EntryPoint::BuildScript)
            .is_err()
    );
    Ok(())
}

#[test]
fn wide_selections_stop_at_the_source_budget() -> Result<()> {
    let mut schema = trades::options().schema;
    let base = schema.fields[0].clone();
    schema.fields = (1..=256)
        .map(|id| crate::schema::Field {
            id,
            name: format!("trade_{id}"),
            ..base.clone()
        })
        .collect();
    let columns = schema
        .fields
        .iter()
        .map(|field| format!("'{}'", field.name))
        .collect::<Vec<_>>()
        .join(",");
    let mut document = String::from("generation=1\n");
    for id in 0..256 {
        use std::fmt::Write as _;
        writeln!(document, "[views.v{id}]\nselect=[{columns}]").unwrap();
    }
    let catalog = ViewCatalog::new(&schema, &document)?;
    let compiler = catalog.compiler()?;
    let names = compiler
        .generation
        .plans
        .keys()
        .map(String::as_str)
        .collect::<Vec<_>>();
    assert!(matches!(
        compiler.selected(&names, EntryPoint::CommandLine),
        Err(Error::OutOfSpace)
    ));
    Ok(())
}
