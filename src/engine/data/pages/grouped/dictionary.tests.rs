use super::*;
use crate::{
    accelerators::{FileFactory, FileOptions, IndexedReader, LayoutHint},
    concurrency::Snapshots,
    engine::{
        Inspector, Local,
        data::{
            Cell, Row, encode,
            pages::index::{self, page_bytes},
            tests::schema,
        },
    },
    maintenance::{Command, CommandControl, Mode},
    query::{Query, Reader},
    write::{Batch, Writer},
};

fn sample() -> (Record, Vec<Row>) {
    let mut s = schema(&["u64", "u64"]);
    s.fields[1].codecs = vec!["dictionary".into()];
    let rows = [
        Some(0),
        Some(9),
        None,
        Some(9),
        Some(0),
        Some(9),
        Some(0),
        None,
        Some(0),
        Some(9),
        Some(4),
    ]
    .into_iter()
    .enumerate()
    .map(|(i, v)| vec![Cell::U64(i as u64), v.map_or(Cell::Null, Cell::U64)])
    .collect();
    (s, rows)
}

#[test]
fn dictionary_lookup_is_local_and_preserves_nulls_and_duplicate_positions() -> Result<()> {
    let (s, rows) = sample();
    let raw = encode(&s, &rows)?;
    let bytes = pack(
        &s,
        &raw,
        &[LayoutHint::AdaptiveGranularity {
            max_rows: 5.try_into().unwrap(),
            target_bytes: 4096.try_into().unwrap(),
        }],
    )?;
    assert_eq!(flat(&s, &bytes)?.as_ref(), raw);
    let mut stats = Stats::default();
    assert_eq!(stats.check(&s, &bytes)?, 11);
    assert!(
        stats
            .report(&s)
            .contains("raw=4 lz4=0 delta-lz4=0 sparse=0 dictionary=2 ")
    );
    let pages = describe(&s, &bytes, 0, 1, 0)?;
    let field = &s.fields[1];
    for (page, first) in [(&pages[1], 0_u64), (&pages[3], 9)] {
        let body = page_bytes(&bytes, 0, page)?;
        assert_eq!(&body[..3], &[0b0001_1011, 2, 0]);
        assert_eq!(&body[3..11], &first.to_le_bytes());
        assert_eq!(&body[11..19], &(9 - first).to_le_bytes());
        assert_eq!(&body[19..], &[0, 1, 0, 1, 0]);
        let positions = [4, 3, 0, 1, 2, 0];
        let decoded = index::gather(field, page, body, &positions)?;
        for value in [0, 9, u64::MAX] {
            let expected: Vec<_> = decoded.iter().map(|v| *v == Cell::U64(value)).collect();
            assert_eq!(
                dictionary_eq(field, page, body, &positions, value)?,
                Some(expected)
            );
        }
        assert!(matches!(
            dictionary_eq(field, page, body, &[5], 33),
            Err(Error::Corrupt)
        ));
    }
    let tail = &pages[5];
    assert_eq!(
        dictionary_eq(field, tail, page_bytes(&bytes, 0, tail)?, &[0], 4)?,
        None
    );
    let legacy = schema(&["u64", "u64"]);
    let page = &index::describe(&legacy, &raw, 0, 1, 0)?[1];
    assert_eq!(
        dictionary_eq(&legacy.fields[1], page, page_bytes(&raw, 0, page)?, &[0], 0)?,
        None
    );
    Ok(())
}

#[test]
fn dictionary_rejects_bad_codes_even_for_absent_literals_and_unselected_rows() -> Result<()> {
    let (s, rows) = sample();
    let bytes = pack(&s, &encode(&s, &rows[..5])?, &[])?;
    let field = &s.fields[1];
    let page = &describe(&s, &bytes, 0, 1, 0)?[1];
    let block = page_bytes(&bytes, 0, page)?;
    let corrupt = |field: &Field, page: &PageOffset, body: &[u8]| {
        assert!(matches!(
            dictionary_eq(field, page, body, &[0], 77),
            Err(Error::Corrupt)
        ));
    };
    let mut damaged = block.to_vec();
    damaged[3] ^= 1;
    corrupt(field, page, &damaged);
    let mut invalid = page.clone();
    invalid.block.length += 1;
    corrupt(field, &invalid, block);
    invalid = page.clone();
    invalid.field += 1;
    corrupt(field, &invalid, block);
    let mut required = field.clone();
    required.nullable = false;
    corrupt(&required, page, block);
    let mut forbidden = field.clone();
    forbidden.codecs.clear();
    assert!(matches!(
        dictionary_eq(&forbidden, page, block, &[0], 77),
        Err(Error::Unsupported)
    ));
    for (at, replacement) in [
        (0, 0b0011_1011), // padding
        (1, 0),
        (2, 1),
        (1, 1),           // counts
        (11, 0),          // duplicate entry
        (19, 1),          // not first-seen
        (21, 1),          // null with nonzero code
        (23, 2),          // outside dictionary
        (0, 0b0001_0001), // unused second entry (codes cleared below)
    ] {
        let mut bad = block.to_vec();
        bad[at] = replacement;
        if (at, replacement) == (0, 0b0001_0001) {
            bad[19..].fill(0);
        }
        let mut cached = page.clone();
        let (head, entry) = Head::mut_from_prefix(&mut cached.block.checksum).unwrap();
        let entry = Entry::mut_from_bytes(entry).unwrap();
        entry.digest = digest(head, entry, &bad);
        corrupt(field, &cached, &bad);
        assert!(matches!(
            selected(field, &cached, &bad),
            Err(Error::Corrupt)
        ));
    }
    Ok(())
}

#[test]
fn dictionary_file_reopens_checks_and_verifies_on_disk_bytes() -> Result<()> {
    use std::{fs::OpenOptions, os::unix::fs::FileExt};
    let (s, rows) = sample();
    let mut options = FileOptions::append_only([41; 16], 1, s);
    options.enable_page_codecs()?;
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("dictionary");
    let check = || Inspector::open(&path)?.execute(Command::Check, Mode::ReadOnly, false);
    drop(Local.create_file(&path, &options)?);
    assert!(check()?.iter().any(|d| d.message.contains("dictionary=0 ")));
    let file = Local.open_file(&path, &options)?;
    file.accept(Batch::durable(rows.clone()))?;
    drop(file);
    assert!(check()?.iter().any(|d| d.message.contains("dictionary=1 ")));
    let file = Local.open_file(&path, &options)?;
    let snap = file.snapshot()?;
    let mut query = Query::all(file.schema());
    query.index = Some("full".into());
    assert_eq!(file.read(&snap, &query)?.collect::<Result<Vec<_>>>()?, rows);
    let page = file.indexes(&snap)?.pages[1].clone();
    drop(snap);
    drop(file);
    OpenOptions::new()
        .write(true)
        .open(&path)?
        .write_all_at(&[255], page.block.offset + page.block.length - 1)?;
    assert!(matches!(check(), Err(Error::Corrupt)));
    Ok(())
}
