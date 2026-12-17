use super::*;
use crate::engine::data::{encode, tests::schema};

#[test]
fn selected_cells_follow_caller_order_across_bitmap_bytes() -> Result<()> {
    let schema = schema(&[
        "bool", "i8", "i16", "i32", "i64", "i128", "u8", "u16", "u32", "u64", "u128", "f32", "f64",
        "binary", "utf8",
    ]);
    let first = vec![
        Cell::Bool(false),
        Cell::I8(-1),
        Cell::I16(-2),
        Cell::I32(-3),
        Cell::I64(-4),
        Cell::I128(i128::MIN),
        Cell::U8(6),
        Cell::U16(7),
        Cell::U32(8),
        Cell::U64(9),
        Cell::U128(u128::MAX),
        Cell::F32(-1.5),
        Cell::F64(2.5),
        Cell::Binary(vec![0, 255]),
        Cell::Utf8("é".into()),
    ];
    let mut absent = vec![Cell::Null; first.len()];
    absent[0] = Cell::Bool(true);
    let mut rows = vec![absent; 9];
    rows[0] = first.clone();
    rows[7] = first;
    rows[8] = vec![
        Cell::Bool(true),
        Cell::I8(0),
        Cell::I16(i16::MAX),
        Cell::I32(1),
        Cell::I64(2),
        Cell::I128(3),
        Cell::U8(4),
        Cell::U16(5),
        Cell::U32(6),
        Cell::U64(u64::MAX),
        Cell::U128(7),
        Cell::F32(8.5),
        Cell::F64(-9.5),
        Cell::Binary(vec![]),
        Cell::Utf8("last".into()),
    ];
    let payload = encode(&schema, &rows)?;
    let offset = u64::from(u32::MAX) + 1;
    let pages = describe(&schema, &payload, offset, 3, 21)?;
    assert_eq!(pages.len(), schema.fields.len());
    let mut next = offset + (HEADER + ENTRY * pages.len()) as u64;
    for (column, page) in pages.iter().enumerate() {
        let field = &schema.fields[column];
        assert_eq!((page.run, page.first_row, page.rows.get()), (3, 21, 9));
        assert_eq!(page.field, field.id);
        assert_eq!(page.block.offset, next);
        next += page.block.length;
        let bytes = page_bytes(&payload, offset, page)?;
        assert_eq!(bytes.len() as u64, page.block.length);
        let selected = [8, 1, 7, 0, 8];
        assert_eq!(
            gather(field, page, bytes, &selected)?,
            selected.map(|i| rows[i][column].clone())
        );
        assert_eq!(gather(field, page, bytes, &[])?, Vec::new());
        assert!(matches!(
            gather(field, page, bytes, &[9]),
            Err(Error::Corrupt)
        ));
    }
    assert_eq!(next, offset + payload.len() as u64);
    Ok(())
}

#[test]
fn rejects_overflow_and_pages_outside_payload() -> Result<()> {
    let schema = schema(&["u8"]);
    let mut payload = encode(&schema, &[vec![Cell::U8(1)]])?;
    for (offset, run, first) in [(u64::MAX, 1, 0), (1, 0, 0), (1, 1, u64::MAX)] {
        assert!(matches!(
            describe(&schema, &payload, offset, run, first),
            Err(Error::Corrupt)
        ));
    }
    let mut pages = describe(&schema, &payload, 1, 1, 0)?;
    let page = &mut pages[0];
    assert!(matches!(
        page_bytes(&payload, u64::MAX, page),
        Err(Error::Corrupt)
    ));
    assert!(matches!(page_bytes(&payload, 0, page), Err(Error::Corrupt)));
    page.block.length = u64::MAX;
    assert!(matches!(page_bytes(&payload, 1, page), Err(Error::Corrupt)));
    payload[HEADER + ENTRY] ^= 1;
    assert!(matches!(
        describe(&schema, &payload, 1, 1, 0),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn reread_authenticates_the_directory_bitmap_and_unselected_bytes() -> Result<()> {
    let mut schema = schema(&["u8", "utf8"]);
    let payload = encode(
        &schema,
        &[
            vec![Cell::U8(1), Cell::Utf8("first".into())],
            vec![Cell::U8(2), Cell::Null],
        ],
    )?;
    let mut pages = describe(&schema, &payload, 17, 1, 0)?;
    let page = &mut pages[1];
    let bytes = page_bytes(&payload, 17, page)?;
    assert!(matches!(
        gather(&schema.fields[0], page, bytes, &[0]),
        Err(Error::Corrupt)
    ));
    let field = &mut schema.fields[1];
    assert!(matches!(
        gather(field, page, &bytes[1..], &[0]),
        Err(Error::Corrupt)
    ));
    for i in [0, 1, bytes.len() - 1] {
        let mut damaged = bytes.to_vec();
        damaged[i] ^= 1;
        assert!(matches!(
            gather(field, page, &damaged, &[1]),
            Err(Error::Corrupt)
        ));
    }
    field.nullable = false;
    assert!(matches!(
        gather(field, page, bytes, &[1]),
        Err(Error::Corrupt)
    ));
    field.nullable = true;
    page.rows = NonZeroU32::MIN;
    assert!(matches!(
        gather(field, page, bytes, &[0]),
        Err(Error::Corrupt)
    ));
    page.rows = NonZeroU32::new(2).ok_or(Error::Corrupt)?;
    for i in [0, 4] {
        page.block.checksum[i] ^= 1;
        assert!(matches!(
            gather(field, page, bytes, &[0]),
            Err(Error::Corrupt)
        ));
        page.block.checksum[i] ^= 1;
    }
    page.block.checksum.fill(0);
    assert!(matches!(
        gather(field, page, bytes, &[0]),
        Err(Error::Corrupt)
    ));
    page.block.checksum.clear();
    assert!(matches!(
        gather(field, page, bytes, &[0]),
        Err(Error::Corrupt)
    ));
    Ok(())
}

#[test]
fn valid_digest_does_not_make_an_invalid_page_shape_safe() -> Result<()> {
    let schema = schema(&["utf8"]);
    let field = &schema.fields[0];
    let payload = encode(&schema, &[vec![Cell::Utf8("s".into())]])?;
    let mut page = describe(&schema, &payload, 0, 1, 0)?.remove(0);
    let original = page_bytes(&payload, 0, &page)?;
    let mut invalid_text = original.to_vec();
    *invalid_text.last_mut().unwrap() = 255;
    let mut invalid_offset = original.to_vec();
    invalid_offset[9] = 42;
    for bytes in [vec![], vec![1], invalid_offset, invalid_text] {
        let digest = checksum(
            &header(1, 1)?,
            &descriptor(field.id, Kind::Utf8, bytes.len())?,
            &bytes,
        );
        page.block.checksum[4..].copy_from_slice(digest.as_bytes());
        page.block.length = bytes.len() as u64;
        assert!(matches!(
            gather(field, &page, &bytes, &[0]),
            Err(Error::Corrupt)
        ));
    }
    let mut unknown = field.clone();
    unknown.data_type.name = "future".into();
    assert!(matches!(
        gather(&unknown, &page, &[0; 18], &[0]),
        Err(Error::Unsupported)
    ));
    Ok(())
}
