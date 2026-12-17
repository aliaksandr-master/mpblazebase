use super::*;
use crate::{
    accelerators::{FileFactory, FileOptions},
    compaction::{Control, Policy},
    concurrency::Snapshots,
    engine::{Cell, Header, Local, tests::trades},
    write::{Batch, Writer},
};

fn corrupt<T>(result: &Result<T>) {
    assert!(matches!(result, Err(Error::Corrupt)));
}

// Write a candidate with fresh physical checksums, leaving the published
// root unchanged. Each check must detect a logical error on its own.
fn candidate(source: &Partition, payload: &[u8], rows: usize) -> Result<Partition> {
    let state = source.state()?;
    let prepared = state.disk.prepare_seal(payload, rows)?;
    let view = state.disk.prepared_view(&prepared)?;
    let header = Header::decode(view.header(), true)?;
    let usage = checkpoint::verify(&view, &header)?.0;
    Ok(Partition::new(header, view, usage, true))
}

#[test]
fn canonical_digest_distinguishes_null_empty_and_absent() -> Result<()> {
    let mut options = trades::options();
    options.schema.fields[1].nullable = true;
    options.schema.fields[1].data_type.name = "utf8".into();
    options.enable_sealing()?;
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("nullable"), &options)?;
    let schema = file.schema();
    let empty = build(&file, &file.snapshot()?)?;
    assert_eq!((empty.count, empty.rows, empty.payload), (0, 0, vec![]));
    let expected = |count: u64, pages: &[u8]| {
        *blake3::hash(
            &[
                b"MPBlazeBase/MPS1/logical-rows\0".as_slice(),
                &schema.contract_hash,
                &count.to_le_bytes(),
                pages,
            ]
            .concat(),
        )
        .as_bytes()
    };
    assert_eq!(empty.digest, expected(0, &[]));
    corrupt(&verify(&file, &file.snapshot()?, 0, empty.digest));
    let missing = vec![vec![Cell::U64(7), Cell::Null]];
    let blank = vec![vec![Cell::U64(7), Cell::Utf8(String::new())]];
    let hash = digest(schema, &missing)?;
    assert_ne!(hash, empty.digest);
    assert_ne!(hash, digest(schema, &blank)?);
    file.accept(Batch::durable(missing.clone()))?;
    let output = build(&file, &file.snapshot()?)?;
    assert_eq!(output.digest, expected(1, &data::encode(schema, &missing)?));
    Ok(())
}

#[test]
fn sorted_append_preserves_ties_and_rejects_bad_positions_or_digest() -> Result<()> {
    let mut options = trades::options();
    options.schema.sort_key[0].field = 2;
    options.enable_sealing()?;
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("sorted"), &options)?;
    let rows = [
        trades::trade(9, 1),
        trades::trade(4, 2),
        trades::trade(3, 2),
    ];
    file.accept(Batch::durable(vec![rows[1].clone(), rows[0].clone()]))?;
    file.accept(Batch::durable(vec![rows[2].clone()]))?;
    let before = file.snapshot()?;
    let output = build(&file, &before)?;
    let pages = data::encode(file.schema(), &rows)?;
    let tokens = [(1, 1), (1, 0), (2, 0)];
    assert_eq!(output.payload, checkpoint::encode_archive(&tokens, &pages)?);
    assert_eq!((output.rows, output.count), (3, 3));
    file.state()?.disk.begin_seal()?;
    {
        let prepared = candidate(&file, &output.payload, 3)?;
        let after = prepared.snapshot()?;
        compare_tokens(&file, &before, &prepared, &after)?;
        verify(&prepared, &after, 3, output.digest)?;
        corrupt(&verify(&prepared, &after, 2, output.digest));
        corrupt(&verify(&prepared, &after, 3, [0; 32]));
    }
    // Swapping tokens between distinct keys passes a value-only hash.
    {
        let swapped = checkpoint::encode_archive(&[(1, 0), (1, 1), (2, 0)], &pages)?;
        let prepared = candidate(&file, &swapped, 3)?;
        let after = prepared.snapshot()?;
        verify(&prepared, &after, 3, output.digest)?;
        corrupt(&compare_tokens(&file, &before, &prepared, &after));
    }
    let mut reversed = rows;
    reversed.swap(0, 1);
    for bad in [
        checkpoint::encode_archive(&[(1, 1), (2, 0), (1, 0)], &pages)?,
        checkpoint::encode_archive(&tokens, &data::encode(file.schema(), &reversed)?)?,
    ] {
        let prepared = candidate(&file, &bad, 3)?;
        corrupt(&verify(&prepared, &prepared.snapshot()?, 3, output.digest));
    }
    Ok(())
}

fn mutable() -> Result<FileOptions> {
    let mut schema = trades::options().schema;
    let mut revision = schema.fields[0].clone();
    revision.id = 3;
    revision.name = "revision".into();
    schema.fields.push(revision);
    schema.revision_field = Some(3);
    let mut options = FileOptions::mutable([42; 16], 7, schema);
    options.enable_sealing()?;
    Ok(options)
}

fn row(id: u64, price: i64, revision: u64) -> Row {
    vec![Cell::U64(id), Cell::I64(price), Cell::U64(revision)]
}

fn mutations(file: &Partition, rows: &[Row], marks: &[Mark]) -> Result<()> {
    let bytes = delta::encode(file.schema(), rows, marks)?;
    file.publish(rows.len(), bytes.len(), || Ok(bytes))?;
    Ok(())
}

#[test]
fn sorted_mutations_preserve_patch_delete_and_range_after_compaction() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("patch"), &mutable()?)?;
    let rows = [row(1, 2, 2), row(7, 5, 1), row(3, 0, 1), row(4, 0, 2)];
    let tags = [
        Mark::Patch(vec![2]),
        Mark::Put,
        Mark::Delete,
        Mark::Range(vec![Cell::U64(6)]),
    ];
    file.accept(Batch::durable(vec![rows[1].clone(), row(1, 1, 1)]))?;
    mutations(&file, &rows[2..3], &tags[2..3])?;
    file.compact(7, Policy::Manual)?;
    mutations(
        &file,
        &[rows[3].clone(), rows[0].clone()],
        &[tags[3].clone(), tags[0].clone()],
    )?;
    let before = file.snapshot()?;
    let output = build(&file, &before)?;
    let origins = [(3, 1), (1, 0), (2, 0), (3, 0)];
    let encode = |rows: &[Row], tags: &[Mark], origins: &[(u64, u32)]| {
        checkpoint::encode_archive(origins, &delta::encode(file.schema(), rows, tags)?)
    };
    assert_eq!((output.rows, output.count), (4, 2));
    assert_eq!(output.payload, encode(&rows, &tags, &origins)?);
    file.state()?.disk.begin_seal()?;
    {
        let prepared = candidate(&file, &output.payload, 4)?;
        let after = prepared.snapshot()?;
        verify(&prepared, &after, 2, output.digest)?;
        compare_tokens(&file, &before, &prepared, &after)?;
    }
    let mut wrong_start = rows.clone();
    wrong_start[3] = row(5, 0, 2);
    let mut wrong_mask = tags.clone();
    wrong_mask[0] = Mark::Put;
    for bad in [
        encode(&wrong_start, &tags, &origins)?,
        encode(&rows, &wrong_mask, &origins)?,
    ] {
        let prepared = candidate(&file, &bad, 4)?;
        let after = prepared.snapshot()?;
        verify(&prepared, &after, 2, output.digest)?;
        corrupt(&compare_tokens(&file, &before, &prepared, &after));
    }
    let mut reversed = origins;
    reversed.swap(2, 3);
    {
        let prepared = candidate(&file, &encode(&rows, &tags, &reversed)?, 4)?;
        corrupt(&verify(&prepared, &prepared.snapshot()?, 2, output.digest));
    }
    {
        let prepared = candidate(&file, &encode(&rows[..3], &tags[..3], &origins[..3])?, 3)?;
        let after = prepared.snapshot()?;
        verify(&prepared, &after, 2, output.digest)?;
        corrupt(&compare_tokens(&file, &before, &prepared, &after));
    }
    let lost = encode(&rows[1..], &tags[1..], &origins[1..])?;
    let prepared = candidate(&file, &lost, 3)?;
    let after = prepared.snapshot()?;
    corrupt(&verify(&prepared, &after, 2, output.digest));
    corrupt(&compare_tokens(&file, &before, &prepared, &after));
    Ok(())
}

#[test]
fn only_tombstones_survive_a_deleted_partition() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("deleted"), &mutable()?)?;
    file.accept(Batch::durable(vec![row(2, 5, 1)]))?;
    mutations(&file, &[row(2, 0, 2)], &[Mark::Delete])?;
    let before = file.snapshot()?;
    let output = build(&file, &before)?;
    assert_eq!((output.count, output.rows), (0, 1));
    assert_eq!(output.digest, digest(file.schema(), &[])?);
    file.state()?.disk.begin_seal()?;
    let prepared = candidate(&file, &output.payload, 1)?;
    let after = prepared.snapshot()?;
    verify(&prepared, &after, 0, output.digest)?;
    compare_tokens(&file, &before, &prepared, &after)
}

#[test]
fn foreign_guards_never_supply_rows_or_tokens_for_a_seal() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let a = Local.create_file(&dir.path().join("a"), &mutable()?)?;
    let b = Local.create_file(&dir.path().join("b"), &mutable()?)?;
    a.accept(Batch::durable(vec![row(2, 3, 4)]))?;
    b.accept(Batch::durable(vec![row(2, 3, 4)]))?;
    let first = a.snapshot()?;
    let second = b.snapshot()?;
    assert!(matches!(build(&a, &second), Err(Error::InvalidSnapshot)));
    assert!(matches!(
        verify(&b, &first, 1, [0; 32]),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(marks(&b, &first), Err(Error::InvalidSnapshot)));
    assert!(matches!(
        compare_tokens(&a, &second, &b, &second),
        Err(Error::InvalidSnapshot)
    ));
    assert!(matches!(
        compare_tokens(&a, &first, &b, &first),
        Err(Error::InvalidSnapshot)
    ));
    Ok(())
}

#[test]
fn token_pass_rejects_lost_pages_even_after_directory_validation() -> Result<()> {
    use std::io::{Read, Seek, SeekFrom, Write};
    let dir = tempfile::tempdir()?;
    for damage_source in [false, true] {
        let left = dir.path().join(format!("left-{damage_source}"));
        let right = dir.path().join(format!("right-{damage_source}"));
        let source = Local.create_file(&left, &mutable()?)?;
        let output = Local.create_file(&right, &mutable()?)?;
        for file in [&source, &output] {
            mutations(file, &[row(1, 0, 2)], &[Mark::Delete])?;
        }
        let first = source.snapshot()?;
        let second = output.snapshot()?;
        let compare = || compare_tokens(&source, &first, &output, &second);
        compare()?;
        let (file, guard, path) = if damage_source {
            (&source, &first, left)
        } else {
            (&output, &second, right)
        };
        let mut writer = std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)?;
        writer.seek(SeekFrom::End(-1))?;
        let mut last = [0];
        writer.read_exact(&mut last)?;
        writer.seek(SeekFrom::End(-1))?;
        writer.write_all(&[last[0] ^ 1])?;
        corrupt(&marks(file, guard));
        corrupt(&compare());
        writer.set_len(0)?;
        corrupt(&marks(file, guard));
        corrupt(&compare());
        corrupt(&verify(file, guard, 0, [0; 32]));
    }
    Ok(())
}

#[test]
fn marker_count_and_payload_must_match_the_pinned_root() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let file = Local.create_file(&dir.path().join("count"), &mutable()?)?;
    let payload = data::encode(file.schema(), &[row(7, 70, 2)])?;
    file.publish(2, payload.len(), || Ok(payload))?;
    corrupt(&marks(&file, &file.snapshot()?));
    let bad = Local.create_file(&dir.path().join("tag"), &mutable()?)?;
    bad.publish(1, 4, || Ok(b"bad!".to_vec()))?;
    corrupt(&marks(&bad, &bad.snapshot()?));
    corrupt(&build(&bad, &bad.snapshot()?));
    Ok(())
}

#[test]
fn unreadable_marker_blocks_abort_archive_and_maintenance_previews() -> Result<()> {
    use crate::maintenance::{Command, CommandControl, Mode};
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("broken");
    let file = Local.create_file(&path, &mutable()?)?;
    file.publish(1, 4, || Ok(b"bad!".to_vec()))?;
    corrupt(&file.execute(Command::Analyze, Mode::ReadOnly, false));
    corrupt(&file.execute(Command::Seal, Mode::Administrative, false));
    drop(file);
    corrupt(&crate::engine::Inspector::open(&path)?.execute(
        Command::Analyze,
        Mode::ReadOnly,
        false,
    ));
    Ok(())
}

#[test]
fn invalid_logical_values_cannot_produce_a_digest() {
    let schema = trades::options().schema;
    assert!(matches!(
        digest(&schema, &[vec![Cell::Null, Cell::I64(5)]]),
        Err(Error::ContractMismatch)
    ));
    assert!(digest(&schema, &[vec![]]).is_err());
}
