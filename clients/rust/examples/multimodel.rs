//! Run with `cargo run --example multimodel`. All files are private to this example.
#[path = "compiled/link.rs"]
mod compiled;
mod trades;
use mpblaze_base::{
    Error,
    accelerators::{ColumnarWriter, FileFactory, InsertOptions},
    catalog::{Catalog, Codec, Payload},
    denormalize::Materialized,
    doc::{Collection, Field, Schema, Type, Value},
    engine::Local,
    fulltext::{self, Analyzer, Index, Query},
    kv::Store,
    relations::{Limits, spec::Link},
    timeseries::{Series, Tick},
    vector::{Database, Key, Layout, Metric, Search},
    write::{Batch, Writer},
};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    demo(std::env::args().nth(1).as_deref() == Some("generate"))
}

fn demo(generate: bool) -> Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let key = 7_u64.to_be_bytes();
    let mut raw = Store::open(root.join("raw"))?;
    raw.put(&key, b"provider message")?;
    let schema = Schema::new(
        1,
        vec![
            Field::required("name", Type::String),
            Field::required("active", Type::Bool),
        ],
    )?;
    let mut docs = Collection::open(root.join("docs"), schema, &["active"])?;
    docs.put(&key, br#"{"name":"Copper","active":true}"#)?;
    let mut text = Index::open(root.join("text"), Analyzer::TermsV1)?;
    text.put(&key, "Copper futures")?;
    let mut vectors = Database::open_space(
        root.join("vectors"),
        Layout::default(),
        "metals-v1",
        2,
        Metric::Dot,
    )?;
    vectors.upsert(Some(Key::new(&key)?), &[1., 0.], "null")?;
    vectors.upsert(None, &[9., 0.], "[]")?;
    let active = docs.filter("active", &Value::Bool(true))?;
    let eligible = |k: &[u8]| active.binary_search_by(|v| v.as_slice().cmp(k)).is_ok();
    let ranked = vectors.search_where(&[1., 0.], Search::new(Metric::Dot, 1), |k| {
        eligible(k.as_bytes())
    })?;
    let hits = text.search_where(Query::Terms("copper"), 1, eligible);
    let ids: Vec<_> = ranked.iter().map(|h| h.key.as_bytes().to_vec()).collect();
    assert_eq!(ids, [key.to_vec()]);
    let winners = fulltext::fuse(&hits, &ids, 60, 1)?;
    assert_eq!(winners[0].key, key);
    let mut series = Series::open(root.join("trades"))?;
    series.upsert_batch(&[Tick {
        instrument_id: 7,
        event_ns: 99,
        sequence: 1,
        price_ticks: 412,
        volume: 20,
    }])?;
    let file = Local.create_file(&root.join("history.mpart"), &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(7, 411)]))?;
    file.insert_columns(
        Batch::durable(vec![trades::columns(&[8], &[100])]),
        &InsertOptions::default(),
    )?;

    let mut catalog = Catalog::default();
    catalog.analyst("history", &file, 1)?;
    catalog.keyed("raw", &raw, Codec::U64)?;
    catalog.keyed("docs", docs.store(), Codec::U64)?;
    catalog.keyed("text", text.store(), Codec::U64)?;
    catalog.series("trades", &series)?;
    catalog.vectors("vectors", &vectors, Codec::Binary)?;
    let link = Link::parse("left='trades'\nright='docs'\ncardinality='N:1'")?;
    if generate {
        print!("{}", link.generate(catalog.binding(&link)?)?);
        return Ok(());
    }
    let fast = compiled::execute(&catalog, Limits::default(), |_, _| Ok(()))?;
    let mut stale = Catalog::default();
    stale.series("trades", &series)?;
    stale.keyed("docs", &raw, Codec::U64)?;
    assert!(matches!(
        compiled::execute(&stale, Limits::default(), |_, _| Ok(())),
        Err(Error::ContractMismatch)
    ));
    let mut rows = Vec::new();
    let stats = catalog.execute(&link, Limits::default(), |l, r| {
        let Payload::Tick(tick) = l.ok_or(Error::Corrupt)?.payload else {
            return Err(Error::Corrupt);
        };
        let id = r.and_then(|r| r.key.as_deref()).ok_or(Error::Corrupt)?;
        let name = docs
            .project(id, "name")?
            .and_then(Value::as_str)
            .ok_or(Error::Corrupt)?;
        rows.push(Ok((
            id.to_vec(),
            format!("{name} {}", tick.price_ticks).into_bytes(),
        )));
        Ok(())
    })?;
    assert_eq!(stats, fast);
    assert_eq!(stats.rows, 1);
    let mut view = Materialized::open(root.join("view"))?;
    let saved = view.refresh(catalog.coverage(&link)?, rows)?;
    assert_eq!(saved.rows().get(&key), Some(b"Copper 412".as_slice()));
    println!(
        "{} matched trade, {:?}, {} bytes",
        stats.rows, stats.plan.algorithm, stats.plan.memory_bytes
    );
    Ok(())
}

#[test]
fn round_trip() -> Result<(), Box<dyn std::error::Error>> {
    demo(false)
}
