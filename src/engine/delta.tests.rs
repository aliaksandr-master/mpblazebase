use super::*;
use crate::engine::{Cell, tests::trades};

fn schema() -> Record {
    let mut schema = trades::options().schema;
    let mut revision = schema.fields[0].clone();
    revision.id = 7;
    revision.name = "revision".into();
    schema.revision_field = Some(7);
    schema.fields.push(revision);
    let mut extra = schema.fields[1].clone();
    extra.name = "size".into();
    extra.id = 0;
    schema.fields.push(extra);
    schema
}

fn row() -> Row {
    vec![Cell::U64(12), Cell::I64(5), Cell::U64(19), Cell::I64(-8)]
}

fn corrupt(schema: &Record, payload: &[u8]) {
    assert!(matches!(decode(schema, payload), Err(Error::Corrupt)));
}

#[test]
fn prefix_is_positional_little_endian_and_borrows_the_original_pages() -> Result<()> {
    let schema = schema();
    let marks = [
        Mark::Put,
        Mark::Patch(vec![2, 0]),
        Mark::Delete,
        Mark::Range(vec![Cell::U64(258)]),
    ];
    let rows = vec![row(); marks.len()];
    let raw = data::encode(&schema, &rows)?;
    let (pages, puts) = decode(&schema, &raw)?;
    assert!(std::ptr::eq(pages, raw.as_slice()));
    assert_eq!(puts.capacity(), 0);

    let payload = encode(&schema, &rows, &marks)?;
    let prefix = [
        b'M', b'P', b'M', b'1', 4, 0, 0, 0, 28, 0, 0, 0, 0, 1, 8, 0, 0, 0, 2, 0, 0, 0, 0, 0, 0, 0,
        2, 3, 8, 0, 0, 0, 2, 1, 0, 0, 0, 0, 0, 0,
    ];
    assert_eq!(&payload[..prefix.len()], prefix);
    let (pages, decoded) = decode(&schema, &payload)?;
    assert_eq!(decoded, marks);
    assert!(std::ptr::eq(pages, &raw const payload[prefix.len()..]));
    assert_eq!(pages, raw);
    assert_eq!(data::decode(&schema, pages)?, rows);
    assert_eq!(patch_indices(&schema, &[2, 0])?, [1, 3]);
    Ok(())
}

#[test]
fn composite_range_reuses_the_identity_codec() -> Result<()> {
    let mut schema = schema();
    schema.fields[3].data_type.name = "utf8".into();
    schema.key_fields = vec![0, 1];
    let mut row = row();
    row[3] = Cell::Utf8("abc".into());
    let rows = [row];
    let marks = [Mark::Range(vec![Cell::Utf8("def".into()), Cell::U64(7)])];
    let mut frame = encode(&schema, &rows, &marks)?;
    assert_eq!(decode(&schema, &frame)?.1, marks);
    frame[21] = 255;
    corrupt(&schema, &frame);
    for end in [
        vec![],
        vec![Cell::Null, Cell::U64(0)],
        vec![Cell::U64(1), Cell::U64(0)],
    ] {
        assert!(matches!(
            encode(&schema, &rows, &[Mark::Range(end)]),
            Err(Error::ContractMismatch)
        ));
    }
    Ok(())
}

#[test]
fn invalid_masks_fail_at_submission_and_on_disk() -> Result<()> {
    let schema = schema();
    let rows = [row()];
    assert!(matches!(
        encode(&schema, &rows, &[]),
        Err(Error::ContractMismatch)
    ));
    for mask in [vec![], vec![1], vec![7], vec![9], vec![0, 0], vec![2; 5]] {
        assert!(matches!(
            patch_indices(&schema, &mask),
            Err(Error::ContractMismatch)
        ));
        assert!(matches!(
            encode(&schema, &rows, &[Mark::Patch(mask.clone())]),
            Err(Error::ContractMismatch)
        ));
        let mut bytes = vec![PATCH];
        bytes.extend_from_slice(count(4 * mask.len())?.as_bytes());
        for id in mask {
            bytes.extend_from_slice(&id.to_le_bytes());
        }
        reject_markers(&schema, &bytes)?;
    }
    Ok(())
}

fn reject_markers(schema: &Record, marks: &[u8]) -> Result<()> {
    let mut frame = b"MPM1\x01\x00\x00\x00".to_vec();
    frame.extend_from_slice(count(marks.len())?.as_bytes());
    frame.extend_from_slice(marks);
    frame.extend_from_slice(&data::encode(schema, &[row()])?);
    corrupt(schema, &frame);
    Ok(())
}

#[test]
fn malformed_extents_and_counts_are_never_trusted() -> Result<()> {
    let mut schema = schema();
    let frame = encode(&schema, &[row()], &[Mark::Patch(vec![2])])?;
    for end in 0..33 {
        corrupt(&schema, &frame[..end]);
    }
    for (offset, value) in [
        (0, 0),
        (4, 0),
        (4, 2),
        (7, 255),
        (8, 0),
        (11, 255),
        (12, 4),
        (13, 3),
        (16, 255),
        (17, 7),
        (21, 0),
        (25, 2),
        (29, 1),
    ] {
        let mut broken = frame.clone();
        broken[offset] = value;
        corrupt(&schema, &broken);
    }
    for marks in [
        &[PUT, DELETE][..],
        &[RANGE],
        &[PATCH, 1, 0, 0, 0, 0],
        &[RANGE, 0, 0, 0, 0],
    ] {
        reject_markers(&schema, marks)?;
    }
    let mut raw = data::encode(&schema, &[row()])?;
    raw[8] = 3;
    corrupt(&schema, &raw);
    schema.fields.clear();
    corrupt(&schema, &frame);
    Ok(())
}

#[test]
fn marker_bytes_share_the_frame_budget_with_pages() -> Result<()> {
    let schema = schema();
    for (mark, bytes) in [
        (Mark::Put, 13),
        (Mark::Patch(vec![2]), 21),
        (Mark::Range(vec![Cell::U64(14)]), 25),
    ] {
        let marks = [mark];
        assert_eq!(prefix(&schema, &marks, bytes)?.len(), bytes);
        assert!(matches!(
            prefix(&schema, &marks, bytes - 1),
            Err(Error::Backpressure)
        ));
    }
    Ok(())
}
