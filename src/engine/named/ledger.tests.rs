use super::*;
use crate::{
    accelerators::{FileFactory, FileOptions},
    compaction::{Control, Policy},
    concurrency::Snapshots,
    engine::{
        Cell, Local, Row,
        delta::{self, Mark},
        tests::trades,
    },
    write::{Batch, Writer},
};

fn token(op_index: u32) -> Version {
    Version {
        commit_seq: 51,
        op_index,
        revision: 3,
    }
}

#[test]
fn framing_and_identity_are_checked_separately() -> Result<()> {
    let mut ledger = Ledger::new();
    ledger.push(token(2), 0)?;
    ledger.push(token(0), 1)?;
    ledger.push(token(1), 0)?;
    let bytes = ledger.encode(b"states")?;
    assert_eq!(&bytes[..12], b"MPL1\x03\0\0\0\x06\0\0\0");
    assert_eq!(&bytes[12..20], &51_u64.to_le_bytes());
    assert_eq!(&bytes[20..24], &2_u32.to_le_bytes());
    assert_eq!(&bytes[24..32], &3_u64.to_le_bytes());
    assert_eq!(&bytes[54..56], &1_u16.to_le_bytes());
    let (ledger, states) = Ledger::decode(&bytes)?;
    assert_eq!(states, b"states");
    assert!(std::ptr::eq(states, Ledger::states(&bytes)?));
    assert_eq!(ledger.encode(states)?, bytes);
    for len in 0..bytes.len() {
        assert!(Ledger::states(&bytes[..len]).is_err());
        assert!(Ledger::decode(&bytes[..len]).is_err());
    }
    for (offset, value) in [(0, 0), (6, 255), (8, 2), (11, 255)] {
        let mut bad = bytes.clone();
        bad[offset] = value;
        assert!(Ledger::states(&bad).is_err());
    }
    for (offset, value) in [(12, 0), (23, 255), (32, 1), (42, 2), (54, 2)] {
        let mut bad = bytes.clone();
        bad[offset] = value;
        assert!(Ledger::states(&bad).is_ok());
        assert!(matches!(Ledger::decode(&bad), Err(Error::Corrupt)));
    }
    Ok(())
}

#[test]
fn group_ids_and_rows_are_bounded_and_origins_are_unique() -> Result<()> {
    let mut ledger = Ledger::new();
    assert!(matches!(ledger.push(token(0), 1), Err(Error::Corrupt)));
    ledger.push(token(0), 0)?;
    let same_operation = Version {
        revision: 12,
        ..token(0)
    };
    assert!(matches!(
        ledger.push(same_operation, 1),
        Err(Error::Corrupt)
    ));
    assert!(matches!(ledger.push(token(1), 2), Err(Error::Corrupt)));
    for group in 1..=u32::from(u16::MAX) {
        ledger.push(token(group), group)?;
    }
    ledger.push(token(65_536), 0)?;
    assert!(matches!(
        ledger.push(token(65_537), 65_536),
        Err(Error::Backpressure)
    ));
    assert!(matches!(
        ledger.push(token(1_000_000), 0),
        Err(Error::Corrupt)
    ));
    ledger.push(token(999_999), 65_535)?;
    let bytes = ledger.encode(&[])?;
    let (ledger, _) = Ledger::decode(&bytes)?;
    assert_eq!(ledger.groups, 65_536);
    let oversized = vec![0; LIMIT + 1];
    assert!(matches!(
        ledger.encode(&oversized[..LIMIT]),
        Err(Error::Backpressure)
    ));
    assert!(matches!(Ledger::states(&oversized), Err(Error::Corrupt)));
    Ok(())
}

#[test]
fn matching_operation_with_different_revision_requires_a_reread() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    file.accept(Batch::durable(vec![
        trades::trade(2, 1),
        trades::trade(1, 2),
    ]))?;
    let guard = file.snapshot()?;
    let catalog = file.catalog(&guard)?;
    let mut ledger = Ledger::new();
    ledger.push(catalog.version(1)?, 0)?;
    ledger.push(
        Version {
            revision: 1,
            ..catalog.version(0)?
        },
        0,
    )?;
    let delta = ledger.reconcile(catalog)?;
    assert_eq!((delta.added, delta.removed), (1, 1));
    assert_eq!(delta.dirty, BTreeSet::from([0]));
    assert_eq!(delta.pending, [1, 0]);
    Ok(())
}

#[test]
fn repeated_keys_are_disjoint_and_invalid_positions_never_contribute_twice() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("day"), &trades::options())?;
    let empty = Ledger::new().encode(b"states")?;
    let (empty, _) = Ledger::decode(&empty)?;
    let guard = file.snapshot()?;
    assert_eq!(
        empty.reconcile(file.catalog(&guard)?)?.pending,
        [] as [usize; 0]
    );
    let rows = vec![trades::trade(42, 1); 9];
    file.accept(Batch::durable(rows))?;
    let guard = file.snapshot()?;
    let mut catalog = Catalog::build(&file.header, guard.usage, file.frames(&guard)?)?;
    let added = empty.reconcile(&catalog)?;
    assert_eq!(added.pending, (0..9).collect::<Vec<_>>());
    assert_eq!((added.added, added.removed), (9, 0));
    let mut ledger = Ledger::new();
    for pos in 0..9 {
        ledger.push(catalog.version(pos)?, 0)?;
    }
    catalog.by_sort.reverse();
    let same = ledger.reconcile(&catalog)?;
    assert_eq!(same.pending, [] as [usize; 0]);
    assert_eq!(same.dirty, BTreeSet::new());
    assert_eq!((same.added, same.removed), (0, 0));
    let bytes = ledger.encode(b"states")?;
    let (reordered, states) = Ledger::changes(&bytes, 1, &catalog)?;
    assert_eq!(states, b"states");
    assert_eq!((reordered.added, reordered.removed), (0, 0));
    assert_eq!(reordered.pending, [] as [usize; 0]);
    let (ledger, _) = Ledger::decode(&bytes)?;
    catalog.by_sort.push(8);
    assert!(matches!(empty.reconcile(&catalog), Err(Error::Corrupt)));
    catalog.by_sort = vec![9];
    assert!(matches!(empty.reconcile(&catalog), Err(Error::Corrupt)));
    catalog.by_sort.clear();
    let removed = ledger.reconcile(&catalog)?;
    assert_eq!(removed.dirty, BTreeSet::from([0]));
    assert_eq!((removed.added, removed.removed), (0, 9));
    assert_eq!(removed.pending, [] as [usize; 0]);
    catalog.by_sort.resize(MAX_CELLS + 1, 0);
    assert!(matches!(
        ledger.reconcile(&catalog),
        Err(Error::Backpressure)
    ));
    Ok(())
}

fn row(id: u64, price: i64, revision: u64) -> Row {
    vec![Cell::U64(id), Cell::I64(price), Cell::U64(revision)]
}

#[test]
fn replacements_moves_and_deletions_revisit_dirty_survivors_in_snapshot_order() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let mut schema = trades::options().schema;
    let mut revision = schema.fields[0].clone();
    revision.id = 7;
    revision.name = "revision".into();
    schema.revision_field = Some(7);
    schema.fields.push(revision);
    schema.sort_key[0].field = 2;
    let mut options = FileOptions::mutable([42; 16], 7, schema);
    options.enable_compaction()?;
    let file = Local.create_file(&dir.path().join("day"), &options)?;
    file.accept(Batch::durable(vec![
        row(1, 21, 1),
        row(2, 10, 1),
        row(3, 30, 1),
        row(4, 20, 1),
        row(5, 11, 1),
    ]))?;
    let old = file.snapshot()?;
    let catalog = file.catalog(&old)?;
    assert_eq!(catalog.by_sort, [1, 4, 3, 0, 2]);
    let mut ledger = Ledger::new();
    for (&pos, group) in catalog.by_sort.iter().zip([0, 0, 1, 1, 2]) {
        ledger.push(catalog.version(pos)?, group)?;
    }
    let bytes = ledger.encode(b"states")?;
    let (ledger, _) = Ledger::decode(&bytes)?;
    let rows = [row(4, 0, 2), row(2, 32, 2), row(6, 5, 1)];
    let payload = delta::encode(file.schema(), &rows, &[Mark::Delete, Mark::Put, Mark::Put])?;
    file.publish(rows.len(), payload.len(), || Ok(payload))?;
    let current = file.snapshot()?;
    let delta = ledger.reconcile(file.catalog(&current)?)?;
    assert_eq!(delta.dirty, BTreeSet::from([0, 1]));
    assert_eq!((delta.added, delta.removed), (2, 2));
    assert_eq!(delta.pending, [7, 4, 0, 6]);
    assert_eq!(ledger.reconcile(catalog)?.pending, [] as [usize; 0]);
    drop(old);
    drop(current);
    file.compact(7, Policy::Manual)?;
    let compacted = file.snapshot()?;
    let catalog = file.catalog(&compacted)?;
    let delta = ledger.reconcile(catalog)?;
    assert_eq!(delta.dirty, BTreeSet::from([0, 1]));
    assert_eq!((delta.added, delta.removed), (2, 2));
    let versions = delta
        .pending
        .into_iter()
        .map(|pos| catalog.version(pos))
        .collect::<Result<Vec<_>>>()?;
    assert_eq!(
        versions
            .iter()
            .map(|v| (v.commit_seq, v.op_index))
            .collect::<Vec<_>>(),
        [(2, 2), (1, 4), (1, 0), (2, 1)]
    );
    Ok(())
}
