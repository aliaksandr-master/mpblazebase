use super::*;
use crate::doc::{Field, Schema, Type};

fn keys(hits: &[Hit]) -> Vec<&[u8]> {
    hits.iter().map(|hit| hit.key.as_slice()).collect()
}

#[test]
fn positions_case_unicode_ties_and_repeated_words() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut index = Index::open(dir.path(), Analyzer::TermsV1)?;
    assert_eq!(index.search(Query::Terms("red"), 8), Vec::<Hit>::new());
    index.write(&[
        Change::Put(b"c", b"RED red fox"),
        Change::Put(b"b", b"red FOX red"),
        Change::Put(b"a", b"red, fox red"),
        Change::Put(b"\0", "ŁÓDŹ--東京".as_bytes()),
        Change::Put(b"z", b"..."),
    ])?;
    assert_eq!(index.counts(), (5, 11));
    assert_eq!(index.analyzer().name(), "terms-v1");
    assert_eq!(
        keys(&index.search(Query::Terms("fox absent"), 2)),
        [b"a", b"b"]
    );
    assert_eq!(keys(&index.search(Query::Phrase("red red"), 5)), [b"c"]);
    assert_eq!(
        keys(&index.search(Query::Phrase("FOX red"), 5)),
        [b"a", b"b"]
    );
    assert_eq!(keys(&index.search(Query::Phrase("red red FOX"), 5)), [b"c"]);
    assert_eq!(keys(&index.search(Query::Phrase("łódź 東京"), 5)), [b"\0"]);
    for q in ["...", "absent", "fox 東京", "fox fox", "red red red"] {
        assert_eq!(
            index.search(Query::Phrase(q), usize::MAX),
            Vec::<Hit>::new()
        );
    }
    assert_eq!(index.search(Query::Terms("red"), 0), Vec::<Hit>::new());
    assert_eq!(
        index.search(Query::Terms("red"), 5),
        index.search(Query::Terms("RED RED"), 5)
    );
    assert_eq!(
        keys(&index.search_where(Query::Terms("red"), 1, |k| k == b"c")),
        [b"c"]
    );
    Ok(())
}

#[test]
fn bm25_matches_global_reference_before_and_after_update() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut index = Index::open(dir.path(), Analyzer::TermsV1)?;
    index.write(&[
        Change::Put(b"a", b"red red"),
        Change::Put(b"b", b"blue red blue"),
        Change::Put(b"c", b"green"),
    ])?;
    let hits = index.search(Query::Terms("red"), 2);
    assert_eq!(keys(&hits), [b"a", b"b"]);
    let idf = (1.0_f64 + 1.5 / 2.5).ln();
    for (hit, expected) in hits.iter().zip([
        idf * 4.4 / 3.2,
        idf * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 * 3.0 / 2.0)),
    ]) {
        assert!((hit.score - expected).abs() < 1e-14);
    }
    assert_eq!(
        index.search_where(Query::Terms("red"), 1, |k| k == b"b"),
        hits[1..]
    );
    assert!(
        index
            .write(&[Change::Delete(b"b"), Change::Put(b"a", &[0xff])])
            .is_err()
    );
    assert!(index.put(&[], "red").is_err());
    assert_eq!(index.search(Query::Terms("red"), 2), hits);
    assert_eq!(index.store().revision(), 1);
    index.put(b"a", "blue")?;
    index.delete(b"c")?;
    assert_eq!(index.counts(), (2, 4));
    assert_eq!(index.search(Query::Terms("green"), 1), Vec::<Hit>::new());
    assert_eq!(keys(&index.search(Query::Terms("red"), 2)), [b"b"]);
    let changed = index.search(Query::Terms("red blue"), 2);
    drop(index);
    let recovered = Index::open(dir.path(), Analyzer::TermsV1)?;
    assert_eq!(recovered.search(Query::Terms("blue red"), 2), changed);
    assert_eq!(recovered.counts(), (2, 4));
    Ok(())
}

#[test]
fn analyzer_identity_rebuild_and_recovery() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let src = dir.path().join("docs");
    let dst = dir.path().join("reindexed");
    let mut index = Index::open(&src, Analyzer::TermsV1)?;
    index.put(b"a", "Rust SQL")?;
    assert_eq!(keys(&index.search(Query::Terms("rust"), 1)), [b"a"]);
    let rebuilt = index.rebuild(&dst, Analyzer::VerbatimV1)?;
    assert_eq!(rebuilt.search(Query::Terms("rust"), 1), Vec::<Hit>::new());
    assert_eq!(keys(&rebuilt.search(Query::Terms("Rust"), 1)), [b"a"]);
    drop(rebuilt);
    assert!(matches!(
        index.rebuild(&dst, Analyzer::VerbatimV1),
        Err(Error::Conflict)
    ));
    drop(index);
    assert!(Index::open(&src, Analyzer::VerbatimV1).is_err());
    assert!(Store::open(&src).is_err());
    let bad = dir.path().join("bad");
    Store::open_bound(&bad, Analyzer::TermsV1.descriptor().as_bytes())?.put(b"a", &[0xff])?;
    assert!(matches!(
        Index::open(&bad, Analyzer::TermsV1),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn typed_projection_borrows_a_consistent_source() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let schema = Schema::new(
        1,
        vec![
            Field::optional(
                "meta",
                Type::Object(vec![Field::required("title", Type::String).nullable()]),
            ),
            Field::optional("id", Type::U64),
        ],
    )?;
    let mut docs = Collection::open(dir.path(), schema, &[])?;
    docs.write(&[
        Change::Put(b"a", br#"{"meta":{"title":"alpha beta"}}"#),
        Change::Put(b"b", br#"{"meta":{"title":null}}"#),
        Change::Put(b"c", br#"{"id":123}"#),
    ])?;
    for bad in ["missing", "meta", "id"] {
        assert!(Projection::new(&docs, bad, Analyzer::TermsV1).is_err());
    }
    let projection = Projection::new(&docs, "meta.title", Analyzer::TermsV1)?;
    assert_eq!(projection.counts(), (1, 2));
    let hits = projection.search(Query::Phrase("alpha beta"), 8);
    assert_eq!(keys(&hits), [b"a"]);
    assert_eq!(projection.source().store().revision(), 1);
    docs.delete(b"a")?;
    assert_eq!(
        Projection::new(&docs, "meta.title", Analyzer::TermsV1)?.counts(),
        (0, 0)
    );
    Ok(())
}

#[test]
fn rank_fusion_uses_input_order_and_only_counts_each_key_once_per_source() -> Result<()> {
    let text = [
        Hit {
            key: vec![1],
            score: 100.0,
        },
        Hit {
            key: vec![2],
            score: 1.0,
        },
    ];
    let vectors = [vec![2], vec![3]];
    let hits = fuse(&text, &vectors, 60, 3)?;
    assert_eq!(keys(&hits), [&[2], &[1], &[3]]);
    assert!((hits[0].score - 1.0 / 61.0 - 1.0 / 62.0).abs() < 1e-15);
    assert_eq!(fuse(&text, &vectors, 60, 1)?, hits[..1]);
    assert_eq!(fuse(&text, &vectors, 0, 0)?, Vec::<Hit>::new());
    assert_eq!(keys(&fuse(&text, &[vec![2], vec![1]], 0, 2)?), [&[1], &[2]]);
    assert!(fuse(&text, &[vec![1], vec![1]], 0, 3).is_err());
    assert!(fuse(&[text[0].clone(), text[0].clone()], &[], 60, 2).is_err());
    assert!(fuse(&[], &[vec![]], 60, 5).is_err());
    Ok(())
}

#[test]
fn uneven_shards_use_same_idf_and_normalization_as_the_complete_index() -> Result<()> {
    use crate::routing::{Layout, Limits, Routing, Sharded};
    let root = tempfile::tempdir()?;
    let path = root.path();
    let mut local = Index::open(path.join("one"), Analyzer::TermsV1)?;
    let layout = Layout {
        roots: vec![path.to_owned()],
        slots: vec![0, 0],
        routing: Routing::FirstByte,
    };
    let mut shards = Sharded::open_text(
        path.join("many"),
        layout,
        Limits::default(),
        Analyzer::TermsV1,
    )?;
    let data = [
        Change::Put(b"a", b"old coin"),
        Change::Put(b"b", b"coin coin coin"),
        Change::Put(&[255], b"old coin exchange"),
    ];
    local.write(&data)?;
    for o in shards.write(&data)? {
        o.result?;
    }
    for q in [Query::Terms("old coin"), Query::Phrase("old coin")] {
        for k in 0..4 {
            assert_eq!(local.search(q, k), shards.search(q, k)?);
            assert_eq!(
                local.search_where(q, k, |x| x != b"a"),
                shards.search_where(q, k, |x| x != b"a")?
            );
        }
    }
    Ok(())
}

#[test]
fn failed_rebuild_and_fenced_write_leave_postings_unchanged() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path();
    let mut index = Index::open(path, Analyzer::TermsV1)?;
    let target = path.join("reindexed");
    let empty = index.rebuild(&target, Analyzer::VerbatimV1)?;
    assert_eq!(empty.counts(), (0, 0));
    drop(empty);
    index.put(b"a", "original text")?;
    assert!(matches!(
        index.rebuild(&target, Analyzer::TermsV1),
        Err(Error::ContractMismatch)
    ));
    std::fs::create_dir(path.join("HEAD.next"))?;
    assert!(index.store.compact().is_err());
    assert!(matches!(index.delete(b"a"), Err(Error::UnknownOutcome)));
    let hits = index.search(Query::Phrase("original text"), 1);
    assert_eq!(keys(&hits), [b"a"]);
    drop(index);
    let reopened = Index::open(path, Analyzer::TermsV1)?;
    assert_eq!(reopened.search(Query::Phrase("original text"), 1), hits);
    Ok(())
}

#[test]
fn sharded_search_orders_equal_scores_and_propagates_worker_failures() -> Result<()> {
    use crate::routing::{Layout, Limits, Routing, Sharded};
    let dir = tempfile::tempdir()?;
    let root = dir.path();
    let layout = Layout {
        roots: vec![root.to_owned()],
        slots: vec![0, 0],
        routing: Routing::FirstByte,
    };
    let two = std::num::NonZeroUsize::new(2).ok_or(Error::InvalidSchema)?;
    let limits = Limits {
        workers: two,
        io_per_device: two,
    };
    let mut shards = Sharded::open_text(root.join("both"), layout, limits, Analyzer::TermsV1)?;
    for shard in shards.write(&[Change::Put(&[255], b"coin"), Change::Put(&[1], b"coin")])? {
        shard.result?;
    }
    let q = Query::Terms("coin");
    assert_eq!(keys(&shards.search(q, 2)?), [&[1], &[255]]);
    let caller = std::thread::current().id();
    let broken = shards.search_where(q, 2, |_| {
        assert_eq!(
            std::thread::current().id(),
            caller,
            "simulated worker failure"
        );
        true
    });
    assert!(matches!(broken, Err(Error::UnknownOutcome)));
    assert_eq!(keys(&shards.search(q, 1)?), [&[1]]);
    Ok(())
}
