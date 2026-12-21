use super::*;
use crate::{
    accelerators::FileFactory,
    doc::{Collection, Field, Schema, Type},
    engine::Local,
    kv::Store,
    relations::{Cardinality, JoinAlgorithm},
    timeseries::Series,
    vector::{Database, Key as VectorKey},
    write::{Batch, Writer},
};
#[path = "../clients/rust/examples/trades.rs"]
mod trades;

fn link(left: &str, right: &str) -> Link {
    Link {
        left: left.into(),
        right: right.into(),
        kind: JoinKind::Inner,
        cardinality: Cardinality::Unconstrained,
        algorithm: JoinAlgorithm::Auto,
    }
}

#[test]
fn pins_hold_across_independent_publication() -> std::result::Result<(), Box<dyn std::error::Error>>
{
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let file = Local.create_file(&root.join("trade"), &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(2, 31)]))?;
    assert_eq!(trades::columns(&[2], &[31]).rows, 1);
    let mut kv = Store::open(root.join("kv"))?;
    let key = 2_u64.to_be_bytes();
    kv.put(&key, b"raw")?;
    let mut db = Database::open(root.join("vec"))?;
    db.upsert(Some(VectorKey::new(&key)?), &[1.], "[]")?;
    let mut series = Series::open(root.join("series"))?;
    series.upsert_batch(&[Tick {
        instrument_id: 2,
        event_ns: 1,
        sequence: 0,
        volume: 22,
        price_ticks: 31,
    }])?;
    let mut catalog = Catalog::default();
    assert!(catalog.analyst("a", &file, 7).is_err());
    catalog.analyst("a", &file, 1)?;
    catalog.analyst("price", &file, 2)?;
    catalog.keyed("k", &kv, Codec::U64)?;
    catalog.vectors("v", &db, Codec::U64)?;
    catalog.series("s", &series)?;
    file.accept(Batch::durable(vec![trades::trade(2, 32)]))?;
    let relation = link("a", "k");
    let binding = catalog.binding(&relation)?;
    let coverage = catalog.coverage(&relation)?;
    assert!(catalog.binding(&link("price", "k")).is_err());
    for name in ["s", "v", "k"] {
        let forward = link("a", name);
        for relation in [&forward, &forward.reversed()?] {
            let stats = catalog.execute(relation, Limits::default(), |l, r| {
                let a = l.ok_or(Error::Corrupt)?;
                let b = r.ok_or(Error::Corrupt)?;
                assert_eq!(a.key, b.key);
                Ok(())
            })?;
            assert_eq!(stats.rows, 1);
        }
    }
    drop(catalog);
    let mut latest = Catalog::default();
    latest.analyst("a", &file, 1)?;
    latest.keyed("k", &kv, Codec::U64)?;
    assert_eq!(latest.binding(&relation)?, binding);
    assert_ne!(latest.coverage(&relation)?, coverage);
    assert_eq!(
        latest
            .execute(&relation, Limits::default(), |_, _| Ok(()))?
            .rows,
        2
    );
    Ok(())
}

#[test]
fn foreign_keys_nullable_and_bridged() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let schema = Schema::new(
        1,
        vec![
            Field::required("name", Type::String),
            Field::required("amount", Type::I64),
            Field::optional("id", Type::U64).nullable(),
            Field::required("ok", Type::Bool),
        ],
    )?;
    let mut docs = Collection::open(dir.path(), schema, &["id"])?;
    docs.put(b"a", br#"{"name":"b","id":9,"amount":-9,"ok":true}"#)?;
    docs.put(b"b", br#"{"name":"a","id":null,"amount":1,"ok":false}"#)?;
    let mut c = Catalog::default();
    c.documents("ref_name", &docs, "name")?;
    c.documents("number", &docs, "amount")?;
    c.documents("id", &docs, "id")?;
    c.keyed("docs", docs.store(), Codec::Utf8)?;
    assert!(c.keyed("docs", docs.store(), Codec::Binary).is_err());
    assert!(c.documents("bad", &docs, "ok").is_err());
    assert!(c.documents("bad", &docs, "missing").is_err());
    for (a, b, rows) in [
        ("ref_name", "docs", 2),
        ("number", "number", 2),
        ("id", "id", 1),
    ] {
        assert_eq!(
            c.execute(&link(a, b), Limits::default(), |_, _| Ok(()))?
                .rows,
            rows
        );
    }
    let mut relation = link("docs", "docs");
    relation.cardinality = Cardinality::ManyToMany;
    let stats = c.bridge(
        &relation,
        &[(b"a", b"b"), (b"a", b"a")],
        Limits::default(),
        |_, _| Ok(()),
    )?;
    assert_eq!(stats.rows, 2);
    let cancel = std::sync::atomic::AtomicBool::new(true);
    for limits in [
        Limits {
            memory_bytes: 1,
            ..Limits::default()
        },
        Limits {
            cancel: Some(&cancel),
            ..Limits::default()
        },
    ] {
        assert!(
            c.execute(&link("docs", "docs"), limits, |_, _| Ok(()))
                .is_err()
        );
    }
    assert!(c.binding(&link("missing", "id")).is_err());
    assert!(Codec::Utf8.check(&[255]).is_err());
    assert!(Codec::U64.check(&[1]).is_err());
    Codec::Binary.check(&[255])?;
    Ok(())
}

#[test]
fn nullable_columnar_domains() -> Result<()> {
    let root = tempfile::tempdir()?;
    let mut settings = trades::options();
    for (id, kind) in [(3, "binary"), (4, "utf8"), (5, "bool")] {
        let mut field = settings.schema.fields[1].clone();
        field.id = id;
        field.name = format!("k{id}");
        field.data_type.name = kind.into();
        field.nullable = true;
        settings.schema.fields.push(field);
    }
    let file = Local.create_file(&root.path().join("typed"), &settings)?;
    let mut row = trades::trade(1, -10);
    row.extend([
        Cell::Binary(vec![1]),
        Cell::Utf8("z".to_owned()),
        Cell::Null,
    ]);
    let mut null = trades::trade(2, -11);
    null.extend([Cell::Null, Cell::Null, Cell::Null]);
    file.accept(Batch::durable(vec![row, null]))?;
    let mut c = Catalog::default();
    assert!(c.analyst("bool", &file, 5).is_err());
    for (name, field, count) in [("i", 2, 2), ("bin", 3, 1), ("text", 4, 1)] {
        c.analyst(name, &file, field)?;
        assert_eq!(
            c.execute(&link(name, name), Limits::default(), |_, _| Ok(()))?
                .rows,
            count
        );
    }
    Ok(())
}

#[test]
fn sharded_index_and_reverse_scan_match() -> Result<()> {
    use crate::{
        kv::Change,
        routing::{Layout, Routing, Sharded},
    };
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut shards = Sharded::open(
        root.join("catalog"),
        Layout {
            roots: vec![root.into()],
            slots: vec![0, 0],
            routing: Routing::FirstByte,
        },
        crate::routing::Limits::default(),
    )?;
    for outcome in shards.write(&[Change::Put(&[255], b"x"), Change::Put(b"a", b"y")])? {
        outcome.result?;
    }
    let mut local = Store::open(root.join("other"))?;
    local.put(&[255], b"z")?;
    let mut c = Catalog::default();
    c.sharded("shards", &shards, Codec::Binary)?;
    c.keyed("one", &local, Codec::Binary)?;
    let forward = link("one", "shards");
    for link in [&forward, &forward.reversed()?] {
        let stats = c.execute(link, Limits::default(), |l, r| {
            assert_eq!(l, r);
            Ok(())
        })?;
        assert_eq!(stats.rows, 1);
        assert_eq!(stats.plan.algorithm, JoinAlgorithm::Lookup);
    }
    Ok(())
}

#[test]
fn same_generation_different_contents_invalidates_materialization() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let stamps = |name: &str, price| -> Result<_> {
        let file = Local.create_file(&dir.path().join(name), &trades::options())?;
        file.accept(Batch::durable(vec![trades::trade(2, price)]))?;
        let mut catalog = Catalog::default();
        catalog.analyst("a", &file, 1)?;
        let relation = link("a", "a");
        Ok((catalog.binding(&relation)?, catalog.coverage(&relation)?))
    };
    let a = stamps("a", 31)?;
    let b = stamps("b", 32)?;
    assert_eq!(a.0, b.0);
    assert_ne!(a.1, b.1);
    Ok(())
}

#[test]
fn allocation_preflight_covers_both_lookup_and_materialized_keys() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut store = Store::open(dir.path())?;
    store.put(b"a", b"x")?;
    let mut c = Catalog::default();
    c.keyed("k", &store, Codec::Binary)?;
    for algorithm in [JoinAlgorithm::Auto, JoinAlgorithm::Hash] {
        let mut relation = link("k", "k");
        relation.algorithm = algorithm;
        let size = 2 * (size_of::<Record>() + 2);
        let limits = Limits {
            memory_bytes: size,
            ..Limits::default()
        };
        assert!(matches!(
            c.execute(&relation, limits, |_, _| Ok(())),
            Err(Error::Backpressure)
        ));
        let required = c
            .execute(&relation, Limits::default(), |_, _| Ok(()))?
            .plan
            .memory_bytes;
        let exact = Limits {
            memory_bytes: required,
            ..limits
        };
        assert_eq!(c.execute(&relation, exact, |_, _| Ok(()))?.rows, 1);
    }
    Ok(())
}

#[test]
fn sharded_documents_and_text_share_one_key_domain() -> Result<()> {
    use crate::{
        fulltext::Analyzer,
        kv::Change,
        routing::{Layout, Routing, Sharded},
    };
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let layout = Layout {
        roots: vec![root.into()],
        slots: vec![0, 0],
        routing: Routing::FirstByte,
    };
    let limits = crate::routing::Limits::default();
    let schema = Schema::new(1, vec![Field::required("active", Type::Bool)])?;
    let mut docs = Sharded::open_documents(root.join("doc"), layout.clone(), limits, &schema, &[])?;
    let mut text = Sharded::open_text(root.join("words"), layout, limits, Analyzer::TermsV1)?;
    let key = 10_u64.to_be_bytes();
    for outcome in docs.write(&[Change::Put(&key, br#"{"active":true}"#)])? {
        outcome.result?;
    }
    for outcome in text.write(&[Change::Put(&key, b"copper")])? {
        outcome.result?;
    }
    let mut c = Catalog::default();
    c.sharded("docs", &docs, Codec::U64)?;
    c.sharded("text", &text, Codec::U64)?;
    for (a, b) in [("docs", "text"), ("text", "docs")] {
        let stats = c.execute(&link(a, b), Limits::default(), |l, r| {
            assert_eq!(l, r);
            Ok(())
        })?;
        assert_eq!(stats.rows, 1);
        assert_eq!(stats.plan.algorithm, JoinAlgorithm::Lookup);
    }
    Ok(())
}

fn lookup_record(bytes: &[u8]) -> Record {
    Record {
        key: Some(bytes.to_vec()),
        payload: Payload::Lookup(bytes.to_vec()),
    }
}

#[test]
fn scan_failures_keep_all_partial_inputs_out_of_the_consumer() -> Result<()> {
    let mut c = Catalog::default();
    for name in ["ok", "bad", "failed", "ok", "invalid alias"] {
        let registration = c.register(name, Codec::Utf8, [1; 32], [2; 32], move |send| {
            send(lookup_record(b"x"))?;
            match name {
                "failed" => Err(Error::StaleOwner),
                "bad" => send(lookup_record(&[255])),
                _ => Ok(()),
            }
        });
        if name == "invalid alias" {
            assert!(matches!(registration, Err(Error::InvalidSchema)));
        } else if name == "ok" && c.sources.len() > 1 {
            assert!(matches!(registration, Err(Error::Conflict)));
        } else {
            registration?;
        }
    }
    let mut accepted = 0;
    let mut run = |relation: &Link, bytes| {
        c.execute(
            relation,
            Limits {
                memory_bytes: bytes,
                ..Limits::default()
            },
            |_, _| {
                accepted += 1;
                Ok(())
            },
        )
    };
    for name in ["missing", "invalid alias"] {
        for relation in [link("ok", name), link(name, "ok")] {
            assert!(matches!(c.binding(&relation), Err(Error::InvalidSchema)));
            assert!(matches!(
                run(&relation, usize::MAX),
                Err(Error::InvalidSchema)
            ));
        }
    }
    for (a, b) in [("failed", "ok"), ("ok", "failed")] {
        assert!(matches!(
            run(&link(a, b), usize::MAX),
            Err(Error::StaleOwner)
        ));
    }
    for (a, b) in [("bad", "ok"), ("ok", "bad")] {
        assert!(matches!(
            run(&link(a, b), usize::MAX),
            Err(Error::ContractMismatch)
        ));
    }
    let mut relation = link("ok", "ok");
    relation.algorithm = JoinAlgorithm::Lookup;
    assert!(matches!(
        run(&relation, usize::MAX),
        Err(Error::Unsupported)
    ));
    relation.algorithm = JoinAlgorithm::Hash;
    let record = lookup_record(b"x").bytes();
    for bytes in [
        record - 1,
        record,
        record * 2,
        record * 2 + 2 * size_of::<Option<&[u8]>>(),
    ] {
        assert!(matches!(run(&relation, bytes), Err(Error::Backpressure)));
    }
    assert_eq!(run(&relation, usize::MAX)?.rows, 1);
    assert_eq!(accepted, 1);
    Ok(())
}

#[test]
fn bridge_validates_both_codecs_before_scanning_and_propagates_errors() -> Result<()> {
    let scans = std::cell::Cell::new(0);
    let id = 42_u64.to_be_bytes();
    let mut c = Catalog::default();
    c.register("ids", Codec::U64, [0; 32], [0; 32], |send| {
        scans.set(scans.get() + 1);
        send(lookup_record(&id))
    })?;
    c.register("labels", Codec::Utf8, [0; 32], [0; 32], |send| {
        send(lookup_record(b"tag"))
    })?;
    let mut relation = link("ids", "labels");
    relation.cardinality = Cardinality::ManyToMany;
    let run = |edges: &[(&[u8], &[u8])], abort| {
        c.bridge(&relation, edges, Limits::default(), |l, r| {
            assert_eq!(l, Some(&lookup_record(&id)));
            assert_eq!(r, Some(&lookup_record(b"tag")));
            if abort { Err(Error::Sealed) } else { Ok(()) }
        })
    };
    assert!(matches!(
        run(&[(b"x", b"tag")], false),
        Err(Error::ContractMismatch)
    ));
    assert!(matches!(
        run(&[(&id, &[255])], false),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(scans.get(), 0);
    assert!(matches!(
        run(&[(&id, b"tag"), (&id, b"tag")], false),
        Err(Error::Conflict)
    ));
    assert!(matches!(run(&[(&id, b"tag")], true), Err(Error::Sealed)));
    assert_eq!(run(&[(&id, b"tag")], false)?.rows, 1);
    Ok(())
}

#[test]
fn index_failure_cannot_be_confused_with_a_missing_key() -> Result<()> {
    let broken = std::cell::Cell::new(false);
    let mut c = Catalog::default();
    c.register("rows", Codec::Binary, [1; 32], [2; 32], |send| {
        for i in 0..=256u16 {
            send(lookup_record(&i.to_be_bytes()))?;
        }
        Ok(())
    })?;
    c.register("map", Codec::Binary, [1; 32], [2; 32], |_| {
        Err(Error::Corrupt)
    })?;
    c.sources.get_mut("map").ok_or(Error::InvalidSchema)?.index = Some(Box::new(|key| {
        if broken.get() && key == 256_u16.to_be_bytes() {
            return Err(Error::StaleOwner);
        }
        Ok(key != 0_u16.to_be_bytes())
    }));
    let mut relation = link("rows", "map");
    relation.algorithm = JoinAlgorithm::Lookup;
    relation.kind = JoinKind::Left;
    let run = |bytes, stop, count: &mut usize| {
        c.execute(
            &relation,
            Limits {
                memory_bytes: bytes,
                ..Limits::default()
            },
            |l, r| {
                if *count == stop {
                    return Err(Error::Sealed);
                }
                if *count == 0 {
                    assert_eq!(r, None);
                } else {
                    assert_eq!(l, r);
                }
                *count += 1;
                Ok(())
            },
        )
    };
    let mut count = 0;
    let record = lookup_record(&[0, 0]).bytes();
    let bytes = 257 * record;
    for budget in [
        bytes - 1,
        bytes,
        bytes + record,
        bytes + record + 257 * size_of::<Option<&[u8]>>(),
    ] {
        assert!(matches!(
            run(budget, usize::MAX, &mut count),
            Err(Error::Backpressure)
        ));
        assert_eq!(count, 0);
    }
    broken.set(true);
    assert!(matches!(
        run(usize::MAX, usize::MAX, &mut count),
        Err(Error::StaleOwner)
    ));
    assert_eq!(count, 256);
    broken.set(false);
    count = 0;
    assert!(matches!(run(usize::MAX, 1, &mut count), Err(Error::Sealed)));
    assert_eq!(count, 1);
    count = 0;
    let stats = run(usize::MAX, usize::MAX, &mut count)?;
    assert_eq!(stats.rows, 257);
    assert_eq!(stats.plan.algorithm, JoinAlgorithm::Lookup);
    Ok(())
}

#[test]
fn adapters_propagate_read_budget_and_domain_errors()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let file = Local.create_file(&root.join("trade"), &trades::options())?;
    file.accept(Batch::durable(vec![trades::trade(2, 31)]))?;
    let mut db = Database::open(root.join("vec"))?;
    db.upsert(Some(VectorKey::new(b"x")?), &[1.], "[]")?;
    let mut series = Series::open(root.join("series"))?;
    series.upsert_batch(&[Tick {
        instrument_id: 2,
        event_ns: 1,
        sequence: 0,
        volume: 22,
        price_ticks: 31,
    }])?;
    let schema = Schema::new(1, vec![Field::required("name", Type::String)])?;
    let mut docs = Collection::open(root.join("docs"), schema, &[])?;
    docs.put(b"a", br#"{"name":"x"}"#)?;
    let mut c = Catalog::default();
    assert!(matches!(
        c.keyed("invalid", docs.store(), Codec::U64),
        Err(Error::ContractMismatch)
    ));
    c.keyed("keys", docs.store(), Codec::Utf8)?;
    c.analyst("a", &file, 1)?;
    c.documents("d", &docs, "name")?;
    c.series("s", &series)?;
    c.vectors("v", &db, Codec::Binary)?;
    assert!(matches!(
        c.vectors("v", &db, Codec::Binary),
        Err(Error::Conflict)
    ));
    c.vectors("bad", &db, Codec::I64)?;
    assert!(matches!(
        c.execute(&link("bad", "bad"), Limits::default(), |_, _| Ok(())),
        Err(Error::ContractMismatch)
    ));
    for name in ["keys", "a", "d", "s", "v"] {
        let mut relation = link(name, name);
        relation.algorithm = JoinAlgorithm::Nested;
        let run = |memory_bytes| {
            c.execute(
                &relation,
                Limits {
                    memory_bytes,
                    ..Limits::default()
                },
                |_, _| Ok(()),
            )
        };
        assert!(matches!(run(0), Err(Error::Backpressure)));
        let stats = run(usize::MAX)?;
        assert_eq!(stats.rows, 1);
        assert!(matches!(
            run(stats.plan.memory_bytes - 1),
            Err(Error::Backpressure)
        ));
        assert_eq!(run(stats.plan.memory_bytes)?, stats);
    }
    Ok(())
}

#[test]
fn interrupted_writers_cannot_be_bound_as_current_snapshots()
-> std::result::Result<(), Box<dyn std::error::Error>> {
    use crate::vector::{Layout, Metric};
    let root = tempfile::tempdir()?;
    let series_root = root.path().join("series");
    let mut series = Series::open(&series_root)?;
    series.upsert_batch(&[Tick {
        instrument_id: 1,
        event_ns: 0,
        sequence: 0,
        volume: 1,
        price_ticks: 11,
    }])?;
    std::fs::create_dir(series_root.join("HEAD.next"))?;
    assert!(series.compact().is_err());
    let layout = Layout {
        shards: 1,
        segment_bytes: 1,
        ..Layout::default()
    };
    let vectors = root.path().join("vectors");
    let mut db = Database::open_space(&vectors, layout, "x", 1, Metric::Euclid)?;
    db.upsert(None, &[1.], "null")?;
    std::fs::create_dir(vectors.join("shard-00/00000001-vectors.next"))?;
    assert!(db.upsert(None, &[2.], "null").is_err());
    let mut c = Catalog::default();
    assert!(matches!(
        c.series("series", &series),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(
        c.keyed("series", series.store(), Codec::Binary),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(
        c.vectors("vectors", &db, Codec::Binary),
        Err(Error::UnknownOutcome)
    ));
    assert!(matches!(
        c.coverage(&link("series", "vectors")),
        Err(Error::InvalidSchema)
    ));
    Ok(())
}

#[test]
fn sharded_lookups_preserve_non_routable_keys_as_misses() -> Result<()> {
    use crate::{
        kv::Change,
        routing::{Layout, Routing, Sharded},
    };
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let mut shards = Sharded::open(
        root.join("catalog"),
        Layout {
            roots: vec![root.into()],
            slots: vec![0, 0],
            routing: Routing::FirstByte,
        },
        crate::routing::Limits::default(),
    )?;
    for outcome in shards.write(&[Change::Put(b"x", b"data")])? {
        outcome.result?;
    }
    let mut c = Catalog::default();
    assert!(matches!(
        c.sharded("bad", &shards, Codec::I64),
        Err(Error::ContractMismatch)
    ));
    c.sharded("right", &shards, Codec::Binary)?;
    assert!(matches!(
        c.sharded("right", &shards, Codec::Utf8),
        Err(Error::Conflict)
    ));
    c.register("left", Codec::Binary, [0; 32], [0; 32], |send| {
        send(lookup_record(b""))?;
        send(lookup_record(&vec![1; usize::from(u16::MAX) + 1]))?;
        send(lookup_record(b"x"))
    })?;
    let mut relation = link("left", "right");
    relation.kind = JoinKind::Left;
    for algorithm in [JoinAlgorithm::Lookup, JoinAlgorithm::Hash] {
        let mut found = Vec::new();
        relation.algorithm = algorithm;
        c.execute(&relation, Limits::default(), |_, r| {
            found.push(r.is_some());
            Ok(())
        })?;
        assert_eq!(found, [false, false, true]);
    }
    let limits = Limits {
        memory_bytes: 0,
        ..Limits::default()
    };
    assert!(matches!(
        c.execute(&link("right", "left"), limits, |_, _| Ok(())),
        Err(Error::Backpressure)
    ));
    Ok(())
}

#[test]
fn materialized_bridge_and_lookup_stop_at_the_same_consumer_boundary() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut store = Store::open(dir.path())?;
    for k in [b"a", b"b"] {
        store.put(k, b"value")?;
    }
    let mut c = Catalog::default();
    c.keyed("left", &store, Codec::Utf8)?;
    c.keyed("right", &store, Codec::Utf8)?;
    let edges: &[(&[u8], &[u8])] = &[(b"a", b"a"), (b"b", b"b")];
    let mut relation = link("left", "right");
    let run = |relation: &Link,
               edges: Option<&[(&[u8], &[u8])]>,
               memory_bytes,
               stop,
               rows: &mut Vec<Key>| {
        let limits = Limits {
            memory_bytes,
            ..Limits::default()
        };
        let emit = |left: Option<&Record>, right: Option<&Record>| {
            if rows.len() == stop {
                return Err(Error::Sealed);
            }
            assert_eq!(left, right);
            rows.push(left.and_then(|v| v.key.clone()).ok_or(Error::Corrupt)?);
            Ok(())
        };
        match edges {
            Some(pairs) => c.bridge(relation, pairs, limits, emit),
            None => c.execute(relation, limits, emit),
        }
    };
    let mut rows = Vec::new();
    for (algorithm, pairs) in [
        (JoinAlgorithm::Lookup, None),
        (JoinAlgorithm::Sorted, None),
        (JoinAlgorithm::Hash, None),
        (JoinAlgorithm::Hash, Some(edges)),
    ] {
        relation.algorithm = algorithm;
        relation.cardinality = if pairs.is_some() {
            Cardinality::ManyToMany
        } else {
            Cardinality::Unconstrained
        };
        for stop in 0..=2 {
            rows.clear();
            let result = run(&relation, pairs, usize::MAX, stop, &mut rows);
            assert_eq!(rows, [b"a".to_vec(), b"b".to_vec()][..stop]);
            if stop < 2 {
                assert!(matches!(result, Err(Error::Sealed)));
            } else {
                assert_eq!(result?.rows, 2);
            }
        }
        let record_bytes = lookup_record(b"a").bytes();
        let materialized = if pairs.is_some() || algorithm != JoinAlgorithm::Lookup {
            4
        } else {
            3
        };
        for budget in [0, 2 * record_bytes, materialized * record_bytes] {
            rows.clear();
            assert!(matches!(
                run(&relation, pairs, budget, 0, &mut rows),
                Err(Error::Backpressure)
            ));
        }
    }
    for invalid in [(b"\xff", b"a"), (b"a", b"\xff")] {
        assert!(matches!(
            run(
                &relation,
                Some(&[(invalid.0, invalid.1)]),
                usize::MAX,
                0,
                &mut rows
            ),
            Err(Error::ContractMismatch)
        ));
    }
    relation.right = "missing".into();
    assert!(matches!(
        run(&relation, Some(edges), usize::MAX, 0, &mut rows),
        Err(Error::InvalidSchema)
    ));
    Ok(())
}
