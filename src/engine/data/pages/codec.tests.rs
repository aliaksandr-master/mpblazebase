use super::*;

#[test]
fn dictionary_caps_entries_and_never_expands_a_page() -> Result<()> {
    let names = ["dictionary".into()];
    for (rows, distinct, expected) in [
        (1_usize, 1, 0),
        (6, 5, 0),
        (8, 0, 0),
        (512, 256, 4),
        (512, 257, 0),
    ] {
        let mut plain = vec![if distinct == 0 { 0 } else { 0xff }; rows.div_ceil(8)];
        for i in 0..rows {
            plain.extend_from_slice(&((i as u64) % distinct.max(1)).to_le_bytes());
        }
        let (tag, stored) = encode(Kind::U64, rows, &plain, &names)?;
        assert_eq!(tag, expected);
        assert_eq!(
            decode(Kind::U64, rows, tag, &stored, plain.len(), &names)?.as_ref(),
            plain
        );
        if tag == 4 {
            assert_eq!(&stored[64..66], &[0, 1]);
            assert_eq!(stored.last(), Some(&255));
            for end in 0..stored.len() {
                assert!(matches!(
                    decode(Kind::U64, rows, tag, &stored[..end], plain.len(), &names),
                    Err(Error::Corrupt)
                ));
            }
        }
    }
    let mut equal_size = vec![0x3f, 5, 0];
    for i in 0..5_u64 {
        equal_size.extend_from_slice(&i.to_le_bytes());
    }
    equal_size.extend_from_slice(&[0, 1, 2, 3, 4, 0]);
    assert!(matches!(
        decode(Kind::U64, 6, 4, &equal_size, 49, &names),
        Err(Error::Corrupt)
    ));
    let mut zeros = vec![0; 65];
    zeros[0] = 255;
    assert_eq!(
        encode(
            Kind::U64,
            8,
            &zeros,
            &["sparse".into(), "dictionary".into()]
        )?
        .0,
        3
    );
    Ok(())
}

fn series(rows: usize) -> Vec<u8> {
    let mut plain = vec![0xff; rows.div_ceil(8)];
    for i in 0..rows {
        if i == 7 {
            plain[0] &= !(1 << i);
            plain.extend_from_slice(&0_u64.to_le_bytes());
        } else {
            plain.extend_from_slice(&(i as u64).wrapping_sub(3).to_le_bytes());
        }
    }
    plain
}

#[test]
fn each_subset_selects_the_shortest_complete_allowed_page() -> Result<()> {
    let rows = 256;
    let plain = series(rows);
    for kind in [Kind::I64, Kind::U64] {
        let names = ["lz4", "delta-lz4", "sparse"];
        for bits in 0..8 {
            let mut candidates = Vec::new();
            let mut best = (0, Cow::Borrowed(plain.as_slice()));
            for (i, name) in names.iter().enumerate() {
                if bits & (1 << i) != 0 {
                    candidates.push((*name).to_owned());
                    let single = encode(kind, rows, &plain, &[(*name).to_owned()])?;
                    if single.1.len() < best.1.len() {
                        best = single;
                    }
                }
            }
            let (tag, stored) = encode(kind, rows, &plain, &candidates)?;
            assert_eq!((tag, &stored), (best.0, &best.1));
            assert_eq!(
                decode(kind, rows, tag, &stored, plain.len(), &candidates)?.as_ref(),
                plain
            );
            if bits & 2 != 0 {
                assert_eq!(tag, 2);
            } else if bits & 1 != 0 {
                assert_eq!(tag, 1);
            } else {
                assert_eq!(tag, 0);
            }
        }
    }
    Ok(())
}

#[test]
fn delta_stream_is_little_endian_and_wraps_in_both_directions() -> Result<()> {
    let names = ["delta-lz4".into()];
    let rows = 128;
    let plain = series(rows);
    let (tag, stored) = encode(Kind::I64, rows, &plain, &names)?;
    assert_eq!(tag, 2);
    let raw = lz4_flex::block::decompress(&stored, plain.len()).unwrap();
    assert_eq!(&raw[..16], &plain[..16]);
    let words = raw[16..].as_chunks::<8>().0;
    assert_eq!(words[0], (u64::MAX - 2).to_le_bytes());
    assert_eq!(words[3], 1_u64.to_le_bytes());
    assert_eq!(words[7], (-3_i64).to_le_bytes());
    assert_eq!(words[8], 5_u64.to_le_bytes());
    Ok(())
}

#[test]
fn sparse_preserves_nulls_negative_zero_and_nan_payloads() -> Result<()> {
    let names = ["sparse".into()];
    let mut plain = vec![0b1111_0111, 1];
    let mut expected = plain.clone();
    for i in 0_u32..9 {
        let bits = match i {
            0 => (-0.0_f64).to_bits(),
            8 => 0x7ff8_0123_4567_89ab,
            _ => 0,
        };
        plain.extend_from_slice(&bits.to_le_bytes());
        if bits != 0 {
            expected.extend_from_slice(&i.to_le_bytes());
            expected.extend_from_slice(&bits.to_le_bytes());
        }
    }
    let (tag, stored) = encode(Kind::F64, 9, &plain, &names)?;
    assert_eq!(tag, 3);
    assert_eq!(stored, expected);
    assert_eq!(
        decode(Kind::F64, 9, tag, &stored, plain.len(), &names)?.as_ref(),
        plain
    );
    Ok(())
}

#[test]
fn sparse_rejects_bad_record_shapes_and_positions() {
    let names = ["sparse".into()];
    let bad = |stored: &[u8]| {
        assert!(matches!(
            decode(Kind::U32, 8, 3, stored, 33, &names),
            Err(Error::Corrupt)
        ));
    };
    bad(&[]);
    assert!(matches!(
        decode(Kind::U32, 9, 3, &[0], 38, &names),
        Err(Error::Corrupt)
    ));
    bad(&[0xff, 0]);
    bad(&[0xff, 0, 0, 0, 0, 0, 0, 0, 0]);
    let mut bytes = vec![0xff, 3, 0, 0, 0, 1, 0, 0, 0];
    for position in [2_u32, 3, 8, u32::MAX] {
        bytes.extend_from_slice(&position.to_le_bytes());
        bytes.extend_from_slice(&1_u32.to_le_bytes());
        bad(&bytes);
        bytes.truncate(9);
    }
}

#[test]
fn sparse_handles_empty_all_null_default_and_cell_limit() -> Result<()> {
    let names = ["sparse".into()];
    for rows in [0_usize, 1, 7, 8, 9, MAX_CELLS] {
        for mask in [0, 0xff] {
            let mut plain = vec![0; rows.div_ceil(8) + rows];
            plain[..rows.div_ceil(8)].fill(mask);
            let (tag, stored) = encode(Kind::Bool, rows, &plain, &names)?;
            assert_eq!(tag, if rows == 0 { 0 } else { 3 });
            assert_eq!(stored, &plain[..rows.div_ceil(8)]);
            assert_eq!(
                decode(Kind::Bool, rows, tag, &stored, plain.len(), &names)?.as_ref(),
                plain
            );
        }
    }
    Ok(())
}

#[test]
fn raw_is_borrowed_and_wins_ties() -> Result<()> {
    let all = ["lz4".into(), "delta-lz4".into(), "sparse".into()];
    let (tag, stored) = encode(Kind::I64, 1, &[1; 9], &all)?;
    assert_eq!(tag, 0);
    assert!(matches!(stored, Cow::Borrowed(_)));
    assert_eq!(stored.as_ref(), [1; 9]);
    let names = ["lz4".into(), "sparse".into()];
    for (kind, rows, plain) in [
        (Kind::U8, 5, &[31, 0, 1, 0, 0, 0][..]),
        (Kind::U8, 4, &[15, 1, 2, 3, 4]),
        (Kind::U8, 1, &[1, 42]),
    ] {
        let (tag, stored) = encode(kind, rows, plain, &names)?;
        assert_eq!(tag, 0);
        assert_eq!(stored, plain);
        assert!(matches!(
            decode(kind, rows, tag, &stored, plain.len(), &names)?,
            Cow::Borrowed(_)
        ));
    }
    for allowed in [&[][..], &["raw".into()]] {
        let mut plain = vec![0; 17];
        plain[0] = 1;
        plain[9] = 1;
        plain.push(b'x');
        let (tag, bytes) = encode(Kind::Utf8, 1, &plain, allowed)?;
        assert_eq!(tag, 0);
        assert_eq!(
            decode(Kind::Utf8, 1, tag, &bytes, plain.len(), allowed)?.as_ref(),
            plain
        );
    }
    Ok(())
}

#[test]
fn unavailable_or_unknown_codecs_fail_explicitly() {
    for (kind, name) in [
        (Kind::F64, "delta-lz4"),
        (Kind::Utf8, "lz4"),
        (Kind::I64, "other"),
    ] {
        assert!(matches!(
            encode(kind, 1, &[0; 17], &[name.into()]),
            Err(Error::Unsupported)
        ));
    }
    for tag in [1, 2, 3, 4, 8, 255] {
        assert!(matches!(
            decode(Kind::I64, 1, tag, &[0], 9, &[]),
            Err(Error::Unsupported)
        ));
    }
    assert!(matches!(
        decode(Kind::I64, 1, 2, &[0], 9, &["lz4".into()]),
        Err(Error::Unsupported)
    ));
}

#[test]
fn malformed_lengths_and_truncated_blocks_are_corrupt() {
    let allowed = ["lz4".into()];
    let raw = [0; 65];
    let compressed = lz4_flex::block::compress(&raw);
    for stored in [
        &compressed[..compressed.len() - 1],
        &[],
        &[0],
        &raw,
        &lz4_flex::block::compress(&[0; 66]),
    ] {
        assert!(matches!(
            decode(Kind::I64, 8, 1, stored, raw.len(), &allowed),
            Err(Error::Corrupt)
        ));
    }
    for (rows, length) in [
        (8, 64),
        (8, 66),
        (8, usize::MAX),
        (usize::MAX, 1),
        (MAX_CELLS + 1, 1),
    ] {
        assert!(matches!(
            decode(Kind::I64, rows, 1, &compressed, length, &allowed),
            Err(Error::Corrupt)
        ));
    }
    assert!(matches!(
        encode(Kind::U64, 8, &[0; 64], &allowed),
        Err(Error::Corrupt)
    ));
    assert!(matches!(
        decode(Kind::I64, 8, 0, &raw[..64], 65, &[]),
        Err(Error::Corrupt)
    ));
    assert!(matches!(
        decode(Kind::Binary, 1, 0, &[0; 16], 16, &[]),
        Err(Error::Corrupt)
    ));
}
