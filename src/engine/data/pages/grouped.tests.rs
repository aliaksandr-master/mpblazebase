#[path = "grouped/dictionary.tests.rs"]
mod dictionary_tests;

use super::*;
use crate::{
    accelerators::LayoutHint,
    engine::data::{Cell, encode, tests::schema},
};

fn sample() -> Result<(Record, Vec<u8>)> {
    let mut s = schema(&["u64", "utf8"]);
    s.fields[0].codecs = vec!["lz4".into()];
    let rows = (0..23)
        .map(|id| {
            vec![
                Cell::U64(id),
                if id % 5 == 1 {
                    Cell::Null
                } else {
                    Cell::Utf8(format!("row-{id}"))
                },
            ]
        })
        .collect::<Vec<_>>();
    let raw = encode(&s, &rows)?;
    let blob = pack(
        &s,
        &raw,
        &[LayoutHint::AdaptiveGranularity {
            max_rows: 9.try_into().unwrap(),
            target_bytes: 4096.try_into().unwrap(),
        }],
    )?;
    assert_eq!(flat(&s, &blob)?.as_ref(), raw);
    Ok((s, blob))
}

#[test]
fn rejects_truncations_overflows_and_wrong_directory_shape() -> Result<()> {
    let (s, bytes) = sample()?;
    for end in 0..bytes.len() {
        assert!(flat(&s, &bytes[..end]).is_err());
    }
    let mut trailing = bytes.clone();
    trailing.push(0);
    assert!(flat(&s, &trailing).is_err());
    for (at, value) in [
        (0, 0),
        (4, 0),
        (4, 24),
        (4, 20),
        (8, 1),
        (12, 0),
        (12, u32::MAX),
        (16, 1),
        (20, 0),
        (20, 24),
        (24, 9),
        (30, 1),
        (30, 75),
        (30, u32::MAX),
        (34, u32::MAX),
        (70, 1),
        (74, 8),
    ] {
        let mut bad = bytes.clone();
        bad[at..at + 4].copy_from_slice(&value.to_le_bytes());
        assert!(flat(&s, &bad).is_err(), "offset={at} value={value}");
    }
    for i in [28, 38, bytes.len() - 1] {
        let mut bad = bytes.clone();
        bad[i] ^= 1;
        assert!(matches!(
            Stats::default().check(&s, &bad),
            Err(Error::Corrupt)
        ));
    }
    assert!(describe(&s, &bytes, u64::MAX, 1, 0).is_err());
    assert!(describe(&s, &bytes, 0, 1, u64::MAX).is_err());
    Ok(())
}

#[test]
fn valid_checksum_cannot_hide_unknown_codec_null_key_or_invalid_offset() -> Result<()> {
    let (s, bytes) = sample()?;
    let dir = Directory::read(&s, &bytes)?;
    for (index, tag) in [(0, 255), (0, 0), (1, 0)] {
        let mut bad = bytes.clone();
        let (prefix, body) = bad.split_at_mut(dir.starts[index]);
        let (head, entries) = Head::mut_from_prefix(prefix).unwrap();
        let entry = Entry::mut_from_prefix(&mut entries[index * 54..])
            .unwrap()
            .0;
        entry.codec = tag;
        let stored = &mut body[..entry.stored.get() as usize];
        if tag == 0 {
            if index == 0 {
                stored[0] &= !1;
            } else {
                stored[2] = 1;
            }
        }
        entry.digest = digest(head, entry, stored);
        let err = flat(&s, &bad).unwrap_err();
        if tag == 255 {
            assert!(matches!(err, Error::Unsupported));
        } else {
            assert!(matches!(err, Error::Corrupt));
        }
    }
    Ok(())
}

#[test]
fn cached_descriptor_requires_its_original_page_and_count() -> Result<()> {
    let (s, bytes) = sample()?;
    let mut pages = describe(&s, &bytes, 0, 1, 0)?;
    let field = &s.fields[0];
    let page = &mut pages[0];
    let block = super::super::index::page_bytes(&bytes, 0, page)?;
    selected(field, page, block)?;
    page.rows = 10.try_into().unwrap();
    assert!(selected(field, page, block).is_err());
    page.block.checksum.truncate(20);
    assert!(selected(field, page, block).is_err());
    page.block.checksum.clear();
    assert!(selected(field, page, block).is_err());
    Ok(())
}

#[test]
fn every_consumer_rejects_bad_groups_before_exposing_values() -> Result<()> {
    use crate::engine::data::Fixed;
    let mut s = schema(&["u64"]);
    s.fields[0].codecs = vec!["sparse".into()];
    let rows = vec![vec![Cell::U64(9)]; 19];
    let mut bytes = pack(&s, &encode(&s, &rows)?, &[])?;
    let mut fixed = Fixed::new(&s, 18)?.unwrap();
    assert!(matches!(fixed.append(&s, &bytes, 18), Err(Error::Corrupt)));
    let dir = Directory::read(&s, &bytes)?;
    let at = dir.starts[0];
    assert_eq!(dir.entries[0].codec, 0);
    let (meta, page) = bytes.split_at_mut(at);
    let (head, rest) = Head::mut_from_prefix(meta).unwrap();
    let entry = Entry::mut_from_bytes(rest).unwrap();
    page[0] &= !1;
    entry.digest = digest(head, entry, page);
    for payload in [&bytes[..], &bytes[..at], &bytes[1..]] {
        assert!(matches!(fixed.append(&s, payload, 18), Err(Error::Corrupt)));
        assert!(matches!(
            describe(&s, payload, 0, 1, 0),
            Err(Error::Corrupt)
        ));
        assert!(matches!(
            Stats::default().check(&s, payload),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn page_counters_cannot_wrap() -> Result<()> {
    let (s, bytes) = sample()?;
    for (stored, decoded) in [(0, u32::MAX), (u32::MAX, 0)] {
        let mut stats = Stats {
            stored,
            decoded,
            ..Stats::default()
        };
        assert!(matches!(stats.check(&s, &bytes), Err(Error::Corrupt)));
    }
    Ok(())
}
