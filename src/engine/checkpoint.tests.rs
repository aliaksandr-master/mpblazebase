use super::*;

#[test]
fn table_ttl_requires_explicit_owner_profile_before_first_commit() -> Result<()> {
    let mut standalone = trades::options();
    standalone.enable_ttl()?;
    let mut managed = trades::options();
    managed.enable_table_ttl()?;
    let plain = Header::requested(&standalone)?;
    let owned = Header::requested(&managed)?;
    assert!(owned.ttl() && owned.table_ttl());
    assert!(!plain.table_ttl());
    assert!(!owned.matches_contract(&plain));
    assert!(!plain.matches_contract(&owned));
    assert_eq!(Header::decode(&owned.encode()?, false)?, owned);
    assert_eq!(Header::decode(&plain.encode()?, false)?, plain);
    Ok(())
}

#[test]
fn ttl_checkpoint_preserves_tail_gaps_and_empty_metadata() -> Result<()> {
    let mut options = trades::options();
    options.enable_ttl()?;
    let header = Header::requested(&options)?;
    assert!(Header::decode(&header.encode()?, false)?.ttl());
    let raw = data::encode(&header.schema, &[trades::trade(2, 1), trades::trade(4, 5)])?;
    let origins = [(1, 3), (3, 5)];
    let payload = encode_ttl(b"journal", &origins, &raw)?;
    assert!(payload.ends_with(&raw));
    assert_eq!(ttl_metadata(&payload)?, Some(b"journal".as_slice()));
    let (pages, marks, tokens) = decode(&header, &payload, 4)?;
    assert_eq!(pages, raw);
    assert_eq!(marks, []);
    assert_eq!(tokens, origins);
    assert!(decode(&Header::requested(&trades::options())?, &payload, 4).is_err());
    let payload = encode_ttl(b"retained", &[], &[])?;
    let mut stream = Stream {
        commit: 3,
        groups: 0,
        checkpoint_rows: super::super::disk::EMPTY_CHECKPOINT,
        sealed: false,
    };
    let (pages, marks, origins) = stream.next(&header, &payload, None)?;
    assert!(pages.is_empty() && marks.is_empty() && origins.is_empty());
    assert_eq!(stream.commit, 4);
    assert!(stream.next(&header, &payload, None).is_err());
    for len in 4..payload.len() {
        assert!(decode(&header, &payload[..len], 4).is_err());
    }
    assert!(encode_ttl(b"metadata", &[], &raw).is_err());
    let mut invalid = payload;
    invalid.push(1);
    assert!(decode(&header, &invalid, 4).is_err());
    invalid.resize(data::MAX_BYTES + 1, 0);
    assert!(ttl_metadata(&invalid).is_err());
    assert_eq!(rows(&[])?, 0);
    assert!(rows(b"MPG1").is_err());
    assert!(ttl_metadata(b"MPT1").is_err());
    let before = Header::requested(&options)?;
    assert!(options.enable_sealing().is_err());
    assert_eq!(before, Header::requested(&options)?);
    Ok(())
}
use crate::{
    accelerators::{FileFactory, FileOptions, IndexedReader, MultiGet},
    compaction::{Control, Policy},
    concurrency::{Snapshot, Snapshots},
    engine::{Cell, Local, tests::trades},
    mutation::{Range, Version},
    query::{Query, Reader},
    write::{Batch, Writer},
};

fn options() -> Result<FileOptions> {
    let mut schema = trades::options().schema;
    let mut revision = schema.fields[0].clone();
    revision.id = 7;
    revision.name = "revision".into();
    schema.revision_field = Some(7);
    schema.fields.push(revision);
    let mut options = FileOptions::mutable([42; 16], 7, schema);
    options.enable_compaction()?;
    Ok(options)
}

fn row(id: u64, price: i64, rev: u64) -> Vec<Cell> {
    vec![Cell::U64(id), Cell::I64(price), Cell::U64(rev)]
}

fn key(id: u64) -> Vec<u8> {
    id.to_le_bytes().to_vec()
}

#[test]
fn origin_directory_checks_positions_counts_and_profile() -> Result<()> {
    let header = Header::requested(&options()?)?;
    let rows = [row(3, 5, 1), row(4, 9, 6)];
    let marks = [Mark::Put, Mark::Patch(vec![2])];
    let delta = delta::encode(&header.schema, &rows, &marks)?;
    let origins = [(1, 2), (3, 1)];
    let frame = encode(&origins, &delta)?;
    assert_eq!(&frame[..8], b"MPC1\x02\0\0\0");
    assert_eq!(&frame[8..16], &1_u64.to_le_bytes());
    assert_eq!(&frame[16..20], &2_u32.to_le_bytes());
    assert_eq!(&frame[prefix_size(2)..], &delta);
    let (pages, tags, tokens) = decode(&header, &frame, 3)?;
    assert_eq!(tokens, origins);
    assert_eq!(tags, marks);
    assert_eq!(data::decode(&header.schema, pages)?, rows);
    for len in 0..prefix_size(2) + 12 {
        assert!(matches!(
            decode(&header, &frame[..len], 3),
            Err(Error::Corrupt)
        ));
    }
    let corrupt = |bytes: &[u8]| assert!(matches!(decode(&header, bytes, 3), Err(Error::Corrupt)));
    for (commit, index) in [(0_u64, 0_u32), (3, 1), (3, 2), (1, 333_333)] {
        let mut bytes = frame.clone();
        bytes[8..16].copy_from_slice(&commit.to_le_bytes());
        bytes[16..20].copy_from_slice(&index.to_le_bytes());
        corrupt(&bytes);
    }
    assert!(matches!(decode(&header, &frame, 2), Err(Error::Corrupt)));
    let limit = encode(&[(1, 333_332), (2, 0)], &delta)?;
    assert_eq!(decode(&header, &limit, 3)?.2, [(1, 333_332), (2, 0)]);
    let mut wrong_count = frame.clone();
    for count in [0_u32, 1, 3, u32::MAX] {
        wrong_count[4..8].copy_from_slice(&count.to_le_bytes());
        corrupt(&wrong_count);
    }
    corrupt(&encode(&origins[..1], &delta)?);
    corrupt(&encode(&origins, &data::encode(&header.schema, &rows)?)?);
    let plain = Header::requested(&trades::options())?;
    assert!(matches!(decode(&plain, &frame, 3), Err(Error::Corrupt)));
    assert!(matches!(encode(&[], &delta), Err(Error::Backpressure)));
    Ok(())
}

#[test]
fn only_the_first_frame_may_be_a_checkpoint_and_it_must_match_the_root() -> Result<()> {
    let mut options = trades::options();
    options.enable_compaction()?;
    let header = Header::requested(&options)?;
    let raw = data::encode(&header.schema, &[trades::trade(2, 1), trades::trade(4, 5)])?;
    let frame = encode(&[(1, 0), (2, 0)], &raw)?;
    for invalid in [[(1, 1), (2, 0)], [(1, 0), (1, 2)], [(1, 0), (3, 0)]] {
        let bytes = encode(&invalid, &raw)?;
        assert!(matches!(decode(&header, &bytes, 3), Err(Error::Corrupt)));
    }
    assert!(matches!(decode(&header, &frame, 3), Err(Error::Corrupt)));
    let marker = delta::encode(&header.schema, &[trades::trade(1, 0)], &[Mark::Delete])?;
    assert!(matches!(decode(&header, &marker, 1), Err(Error::Corrupt)));
    let stream = |commit, checkpoint_rows| Stream {
        commit,
        checkpoint_rows,
        groups: 0,
        sealed: false,
    };
    for (mut reader, bytes) in [
        (stream(1, 1), &frame),
        (stream(1, 0), &raw),
        (stream(0, 1), &raw),
        (stream(1, 0), &frame),
    ] {
        assert!(matches!(
            reader.next(&header, bytes, None),
            Err(Error::Corrupt)
        ));
    }
    let mut reader = stream(1, 2);
    reader.next(&header, &frame, None)?;
    reader.next(&header, &raw, None)?;
    assert!(matches!(
        reader.next(&header, &frame, None),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn sorted_origins_require_a_single_sealed_frame_and_a_complete_permutation() -> Result<()> {
    let mut options = trades::options();
    options.enable_compaction()?;
    let legacy = Header::requested(&options)?;
    options.enable_sealing()?;
    let header = Header::requested(&options)?;
    let raw = data::encode(&header.schema, &[trades::trade(2, 1), trades::trade(4, 5)])?;
    let origins = [(2, 0), (1, 0)];
    let sorted = encode_archive(&origins, &raw)?;
    let mut stream = Stream {
        commit: 1,
        checkpoint_rows: 2,
        groups: 0,
        sealed: true,
    };
    assert_eq!(stream.next(&header, &sorted, None)?.2, origins);
    assert!(matches!(
        stream.next(&header, &sorted, None),
        Err(Error::Corrupt)
    ));
    assert!(matches!(decode(&legacy, &sorted, 2), Err(Error::Corrupt)));
    let unordered = encode(&origins, &raw)?;
    assert!(matches!(
        decode(&header, &unordered, 2),
        Err(Error::Corrupt)
    ));
    for (sealed, bytes) in [
        (false, sorted),
        (true, encode(&[(1, 0), (2, 0)], &raw)?),
        (true, encode_archive(&[(1, 0), (1, 0)], &raw)?),
        (true, encode_archive(&[(2, 1), (1, 0)], &raw)?),
        (true, encode_archive(&[(3, 0), (1, 0)], &raw)?),
    ] {
        let mut reader = Stream {
            commit: 1,
            checkpoint_rows: 2,
            groups: 0,
            sealed,
        };
        assert!(matches!(
            reader.next(&header, &bytes, None),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn append_only_pins_duplicates_across_rewrites_and_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let mut options = trades::options();
    options.enable_compaction()?;
    let file = Local.create_file(&path, &options)?;
    file.accept(Batch::durable(vec![
        trades::trade(5, 7),
        trades::trade(4, 3),
    ]))?;
    file.accept(Batch::durable(vec![trades::trade(5, 6)]))?;
    let old = file.snapshot()?;
    file.compact(7, Policy::Manual)?;
    let new = file.snapshot()?;
    assert_eq!(old.visible_through(), new.visible_through());
    assert!(old.generation() < new.generation());
    for guard in [&old, &new] {
        let indexes = file.indexes(guard)?;
        assert_eq!(indexes.scope.generation, guard.generation());
        assert_eq!(indexes.scope.visible_through, 2);
        assert!(matches!(file.get(guard, &key(5)), Err(Error::Conflict)));
        let version = file.get(guard, &key(4))?.unwrap().version;
        assert_eq!((version.commit_seq, version.op_index), (1, 1));
        for index in [None, Some("full")] {
            let mut query = Query::all(file.schema());
            query.index = index.map(str::to_owned);
            assert_eq!(
                file.read(guard, &query)?.collect::<Result<Vec<_>>>()?,
                [
                    trades::trade(4, 3),
                    trades::trade(5, 7),
                    trades::trade(5, 6)
                ]
            );
        }
    }
    drop((old, new));
    file.compact(7, Policy::Manual)?;
    drop(file);
    let reopened = Local.open_file(&path, &options)?;
    let guard = reopened.snapshot()?;
    assert_eq!(reopened.catalog(&guard)?.rewrite_rows(), [0, 1, 2]);
    assert!(
        verify(&reopened.state()?.disk, &reopened.header)?
            .1
            .is_none()
    );
    Ok(())
}

#[test]
fn ordinary_append_cannot_smuggle_a_second_checkpoint_past_any_reader() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options()?)?;
    file.accept(Batch::durable(vec![row(2, 3, 5)]))?;
    file.compact(7, Policy::Manual)?;
    let old = file.snapshot()?;
    let delta = delta::encode(file.schema(), &[row(2, 1, 7)], &[Mark::Put])?;
    let bytes = encode(&[(2, 0)], &delta)?;
    file.publish(1, bytes.len(), || Ok(bytes))?;
    let corrupt = file.snapshot()?;
    let range = Range {
        start: key(1),
        end: key(3),
    };
    for index in [None, Some("full")] {
        let mut query = Query::all(file.schema());
        query.index = index.map(str::to_owned);
        assert!(matches!(file.read(&corrupt, &query), Err(Error::Corrupt)));
        assert_eq!(
            file.read(&old, &query)?.collect::<Result<Vec<_>>>()?,
            [row(2, 3, 5)]
        );
    }
    assert!(matches!(file.get(&corrupt, &key(2)), Err(Error::Corrupt)));
    assert!(matches!(
        file.mutation_coverage(&corrupt, &range),
        Err(Error::Corrupt)
    ));
    assert!(matches!(
        verify(&file.state()?.disk, &file.header),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn equal_revisions_in_an_appended_frame_use_the_next_logical_commit() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options()?)?;
    file.accept(Batch::durable(vec![row(1, 1, 2), row(1, 2, 2)]))?;
    file.accept(Batch::durable(vec![row(1, 3, 1)]))?;
    file.compact(7, Policy::Manual)?;
    let old = file.snapshot()?;
    assert_eq!(
        file.get(&old, &key(1))?.unwrap().version,
        Version {
            revision: 2,
            commit_seq: 1,
            op_index: 1
        }
    );
    file.accept(Batch::durable(vec![row(1, 4, 2), row(1, 5, 2)]))?;
    let now = file.snapshot()?;
    assert_eq!(
        file.get(&now, &key(1))?.unwrap().version,
        Version {
            revision: 2,
            commit_seq: 3,
            op_index: 1
        }
    );
    for (guard, price) in [(&old, 2), (&now, 5)] {
        for index in [None, Some("full")] {
            let mut query = Query::all(file.schema());
            query.index = index.map(str::to_owned);
            assert_eq!(
                file.read(guard, &query)?.collect::<Result<Vec<_>>>()?,
                [row(1, price, 2)]
            );
        }
    }
    Ok(())
}

#[test]
fn materialized_patches_keep_tokens_and_coverage_counts_physical_groups() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &options()?)?;
    file.accept(Batch::durable(vec![
        row(2, 12, 3),
        row(1, 4, 3),
        row(1, 3, 1),
    ]))?;
    let bytes = delta::encode(
        file.schema(),
        &[row(2, 15, 4), row(3, 0, 2), row(4, 0, 7)],
        &[
            Mark::Patch(vec![2]),
            Mark::Delete,
            Mark::Range(vec![Cell::U64(4)]),
        ],
    )?;
    file.publish(3, bytes.len(), || Ok(bytes))?;
    let old = file.snapshot()?;
    assert_eq!(file.catalog(&old)?.rewrite_rows(), [1, 3, 4, 5]);
    file.compact(7, Policy::Manual)?;
    file.accept(Batch::durable(vec![row(3, 4, 1), row(4, 6, 3)]))?;
    let guard = file.snapshot()?;
    let range = Range {
        start: key(1),
        end: key(5),
    };
    let coverage = file.mutation_coverage(&guard, &range)?;
    assert_eq!((coverage.through, coverage.watermark), (3, Some(3)));
    assert_eq!(coverage.groups.len(), 2);
    let first = &coverage.groups[0];
    assert_eq!(
        (
            first.commit,
            first.puts,
            first.patches,
            first.deletes,
            first.ranges
        ),
        (2, 1, 1, 1, 0)
    );
    assert_eq!(file.mutation_coverage(&old, &range)?.groups[0].puts, 3);
    let entries = file.multi_get(&guard, &[key(1), key(2), key(3), key(4)])?;
    for (entry, expected) in
        entries
            .into_iter()
            .zip([Some((1, 1)), Some((2, 0)), None, Some((3, 1))])
    {
        assert_eq!(
            entry?.map(|v| (v.version.commit_seq, v.version.op_index)),
            expected
        );
    }
    for index in [None, Some("full")] {
        let mut query = Query::all(file.schema());
        query.index = index.map(str::to_owned);
        assert_eq!(
            file.read(&guard, &query)?.collect::<Result<Vec<_>>>()?,
            [row(1, 4, 3), row(2, 15, 4), row(4, 6, 3)]
        );
    }
    assert_eq!(
        file.get(&guard, &key(2))?.unwrap().version,
        Version {
            revision: 4,
            commit_seq: 2,
            op_index: 0
        }
    );
    let stats = verify(&file.state()?.disk, &file.header)?.1.unwrap();
    assert!(stats.message.contains(
        "groups=2 delta_groups=1 puts=3 patches=1 deletes=1 deleted_ranges=1 clean_groups=0"
    ));
    Ok(())
}
