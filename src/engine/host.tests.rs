use super::*;

const ID: u64 = 9_007_199_254_740_993;
const NS: i64 = 1_700_000_000_000_000_001;

fn call(host: &TradeBridge, operation: &str, payload: &[u8]) -> Result<Vec<u8>> {
    host.invoke(Request {
        operation: operation.into(),
        payload: payload.to_vec(),
    })
    .map(|r| r.payload)
}

fn trade(price: Option<i128>, revision: Option<u64>) -> Vec<u8> {
    let mut row = 1u32.to_le_bytes().to_vec();
    row.extend(ID.to_le_bytes());
    row.extend(price.unwrap_or_default().to_le_bytes());
    row.extend(NS.to_le_bytes());
    if let Some(rev) = revision {
        row.extend(rev.to_le_bytes());
    }
    row.push(u8::from(price.is_some()));
    row
}

fn keys(ids: &[u64]) -> Vec<u8> {
    let mut payload = u32::try_from(ids.len()).unwrap().to_le_bytes().to_vec();
    payload.extend(ids.iter().copied().flat_map(u64::to_le_bytes));
    payload
}

#[path = "host/multi_get.tests.rs"]
mod multi_get;

#[path = "host/stream.tests.rs"]
mod stream;

#[test]
fn append_only_reads_keep_exact_values_and_duplicates() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("trades");
    let host = TradeBridge::open(&path, false, true, false)?;
    assert_eq!(call(&host, "scan", &[])?, [0; 5]);
    assert_eq!(call(&host, "total", &[])?, [0; 25]);
    assert_eq!(call(&host, "sync", &[])?, [0; 8]);
    assert_eq!(call(&host, "get", &ID.to_le_bytes())?, [] as [u8; 0]);
    let row = trade(Some(123_400), None);
    assert_eq!(call(&host, "insert", &row)?, 1u64.to_le_bytes());
    assert_eq!(
        call(&host, "barrier", &1u64.to_le_bytes())?,
        1u64.to_le_bytes()
    );
    assert_eq!(call(&host, "get", &ID.to_le_bytes())?, row);
    assert_eq!(call(&host, "above", &123_400i128.to_le_bytes())?, [0; 5]);
    assert_eq!(
        call(&host, "above", &123_399i128.to_le_bytes())?,
        [&[0][..], &row].concat()
    );
    assert_eq!(
        call(&host, "ids_above", &0i128.to_le_bytes())?,
        [&[0][..], &row[..12]].concat()
    );
    assert!(matches!(
        call(&host, "patch", &[0; 52]),
        Err(Error::Unsupported)
    ));
    assert_eq!(
        call(&host, "insert", &trade(None, None))?,
        2u64.to_le_bytes()
    );
    assert!(matches!(
        call(&host, "get", &ID.to_le_bytes()),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        call(&host, "barrier", &3u64.to_le_bytes()),
        Err(Error::Conflict)
    ));
    assert_eq!(call(&host, "sync", &[])?, 2u64.to_le_bytes());
    drop(host);
    let host = TradeBridge::open(&path, false, false, true)?;
    let mut total = 2u64.to_le_bytes().to_vec();
    total.push(1);
    total.extend(123_400i128.to_le_bytes());
    assert_eq!(call(&host, "total", &[])?, total);
    for op in [
        "insert", "barrier", "sync", "patch", "hello", "open", "other",
    ] {
        assert!(matches!(call(&host, op, &[]), Err(Error::Unsupported)));
    }
    Ok(())
}

fn correction(index: u32) -> Vec<u8> {
    let mut op = ID.to_le_bytes().to_vec();
    op.extend(4u64.to_le_bytes());
    op.extend(1u64.to_le_bytes());
    op.extend(index.to_le_bytes());
    op.extend(5u64.to_le_bytes());
    op.extend((-123_500i128).to_le_bytes());
    op
}

#[test]
fn mutable_patch_requires_the_complete_base_across_reopen() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let host = TradeBridge::open(&path, true, true, false)?;
    let row = trade(None, Some(4));
    assert_eq!(call(&host, "insert", &row)?, 1u64.to_le_bytes());
    let mut expected = row.clone();
    expected.extend(1u64.to_le_bytes());
    expected.extend(0u32.to_le_bytes());
    assert_eq!(call(&host, "get", &ID.to_le_bytes())?, expected);
    assert_eq!(call(&host, "scan", &[])?, [&[0][..], &row].concat());
    assert!(matches!(
        call(&host, "above", &i128::MIN.to_le_bytes()),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(call(&host, "above", &0i128.to_le_bytes())?, [0; 5]);
    assert!(matches!(
        call(&host, "patch", &correction(1)),
        Err(Error::Conflict)
    ));
    assert_eq!(call(&host, "patch", &correction(0))?, 2u64.to_le_bytes());
    assert!(matches!(
        call(&host, "patch", &correction(0)),
        Err(Error::Conflict)
    ));
    drop(host);
    let host = TradeBridge::open(&path, true, false, true)?;
    let row = trade(Some(-123_500), Some(5));
    let mut expected = row.clone();
    expected.extend(2u64.to_le_bytes());
    expected.extend(0u32.to_le_bytes());
    assert_eq!(call(&host, "get", &ID.to_le_bytes())?, expected);
    assert_eq!(
        call(&host, "multi_get", &keys(&[0, ID]))?,
        [&[2, 0, 0, 0, 0, 255][..], &expected].concat()
    );
    assert_eq!(
        call(&host, "above", &(-123_501i128).to_le_bytes())?,
        [&[0][..], &row].concat()
    );
    assert_eq!(
        call(&host, "ids_above", &(-123_501i128).to_le_bytes())?,
        [&[0][..], &row[..12]].concat()
    );
    assert!(matches!(
        call(&host, "patch", &correction(0)),
        Err(Error::Unsupported)
    ));
    Ok(())
}

#[test]
fn malformed_messages_do_not_publish() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let host = TradeBridge::open(&path, true, true, false)?;
    let mut padding = trade(Some(5), Some(1));
    *padding.last_mut().unwrap() |= 2;
    let mut dirty_null = trade(Some(5), Some(1));
    *dirty_null.last_mut().unwrap() = 0;
    for data in [
        &[][..],
        &[0; 4],
        &[255; 4],
        &200_001u32.to_le_bytes(),
        &trade(Some(1), None),
        &padding,
        &dirty_null,
    ] {
        assert!(matches!(
            call(&host, "insert", data),
            Err(Error::ContractMismatch)
        ));
    }
    for op in [
        "scan",
        "get",
        "next",
        "finish",
        "sync",
        "total",
        "barrier",
        "above",
        "ids_above",
        "patch",
    ] {
        assert!(
            matches!(call(&host, op, &[42]), Err(Error::ContractMismatch)),
            "{op}"
        );
    }
    for len in (0..52).chain([53]) {
        assert!(matches!(
            call(&host, "patch", &[0; 53][..len]),
            Err(Error::ContractMismatch)
        ));
    }
    assert!(matches!(
        call(&host, "unknown", &[]),
        Err(Error::Unsupported)
    ));
    assert_eq!(call(&host, "sync", &[])?, [0; 8]);
    assert_eq!(call(&host, "scan", &[])?, [0; 5]);
    Ok(())
}

#[test]
fn handshake_and_profile_checks_precede_any_writes() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("trades");
    for mutable in [true, false] {
        let profile = if mutable { "mutable" } else { "append" };
        for read_only in [true, false] {
            let writes = match (read_only, mutable) {
                (true, _) => "",
                (false, true) => ",insert,sync,barrier,patch",
                (false, false) => ",insert,sync,barrier",
            };
            let optional = if mutable { "" } else { ",stream,resume,cancel" };
            assert_eq!(TradeBridge::hello(mutable, read_only),
                format!("{}\n1\n{profile}\nhello,scan,get,total,above,next,finish,ids_above,multi_get{optional}{writes}\ngt,count,sum",
                    env!("CARGO_PKG_VERSION")).as_bytes());
        }
    }
    assert!(matches!(
        TradeBridge::open(&path, true, true, true),
        Err(Error::Unsupported)
    ));
    assert!(TradeBridge::open(&path, true, false, false).is_err());
    assert!(!path.exists());
    drop(TradeBridge::open(&path, true, true, false)?);
    let original = std::fs::read(&path)?;
    assert!(TradeBridge::open(&path, false, true, false).is_err());
    assert!(matches!(
        TradeBridge::open(&path, false, false, false),
        Err(Error::ContractMismatch)
    ));
    assert_eq!(std::fs::read(&path)?, original);
    let old = include_bytes!("../../clients/conformance/raw-v1.golden");
    std::fs::write(&path, old)?;
    for read_only in [false, true] {
        assert!(matches!(
            TradeBridge::open(&path, false, false, read_only),
            Err(Error::Unsupported)
        ));
    }
    assert_eq!(std::fs::read(path)?, old);
    Ok(())
}

#[test]
fn corrupt_last_page_cannot_install_a_partial_cursor() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("trades");
    let host = TradeBridge::open(&path, false, true, false)?;
    call(&host, "insert", &trade(Some(1), None))?;
    call(&host, "insert", &trade(Some(2), None))?;
    drop(host);
    let mut bytes = std::fs::read(&path)?;
    let changed = bytes.len() - 33;
    bytes[changed] ^= 1;
    std::fs::write(&path, bytes)?;
    let host = TradeBridge::open(&path, false, false, true)?;
    for (name, data) in [
        ("scan", &[][..]),
        ("get", &ID.to_le_bytes()),
        ("multi_get", &keys(&[ID])),
        ("total", &[]),
        ("above", &[0; 16]),
    ] {
        assert!(
            matches!(call(&host, name, data), Err(Error::Corrupt)),
            "{name}"
        );
    }
    assert!(matches!(
        call(&host, "next", &[]),
        Err(Error::InvalidSnapshot)
    ));
    Ok(())
}

fn trades(rows: u32) -> Vec<u8> {
    let mut out = rows.to_le_bytes().to_vec();
    out.extend((0..u64::from(rows)).flat_map(u64::to_le_bytes));
    out.extend((0..i128::from(rows)).flat_map(i128::to_le_bytes));
    out.extend((0..i64::from(rows)).flat_map(i64::to_le_bytes));
    out.extend(vec![255; rows.div_ceil(8) as usize]);
    out
}

#[test]
fn scan_across_insert_limit_keeps_the_original_snapshot() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let host = TradeBridge::open(&dir.path().join("day"), false, true, false)?;
    let rows = 200_001_u32;
    let mut oversized = rows.to_le_bytes().to_vec();
    oversized.resize(4 + 32 * rows as usize + rows.div_ceil(8) as usize, 0);
    assert!(matches!(
        call(&host, "insert", &oversized),
        Err(Error::ContractMismatch)
    ));
    call(&host, "insert", &trades(200_000))?;
    call(&host, "insert", &trade(None, None))?;
    let mut page = call(&host, "scan", &[])?;
    assert_eq!(page[0], 1);
    assert!(matches!(call(&host, "scan", &[]), Err(Error::Conflict)));
    assert!(matches!(
        call(&host, "above", &[0; 16]),
        Err(Error::Conflict)
    ));
    assert!(matches!(
        call(&host, "finish", &[0]),
        Err(Error::ContractMismatch)
    ));
    call(&host, "insert", &trade(Some(3), None))?;
    let mut seen = 0;
    loop {
        let count = u32::from_le_bytes(page[1..5].try_into().unwrap());
        assert_eq!(count, (200_001u32 - seen).min(8192));
        let n = count as usize;
        assert_eq!(page.len(), 5 + 32 * n + n.div_ceil(8));
        assert_eq!(&page[5..13], &u64::from(seen).to_le_bytes());
        seen += count;
        if page[0] == 0 {
            assert_eq!(&page[5 + 8 * (n - 1)..5 + 8 * n], &ID.to_le_bytes());
            assert_eq!(page.last(), Some(&0));
            break;
        }
        page = call(&host, "next", &[])?;
    }
    assert_eq!(seen, 200_001);
    assert!(matches!(
        call(&host, "next", &[]),
        Err(Error::InvalidSnapshot)
    ));
    assert_eq!(call(&host, "scan", &[])?[0], 1);
    for _ in 0..2 {
        assert_eq!(call(&host, "finish", &[])?, [] as [u8; 0]);
    }
    assert!(matches!(
        call(&host, "next", &[]),
        Err(Error::InvalidSnapshot)
    ));
    Ok(())
}

#[test]
fn projection_continuation_has_only_ids() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let host = TradeBridge::open(&dir.path().join("day"), false, true, false)?;
    call(&host, "insert", &trades(8200))?;
    let page = call(&host, "ids_above", &6i128.to_le_bytes())?;
    assert_eq!(page[0], 1);
    assert_eq!(page.len(), 5 + 8 * 8192);
    assert_eq!(&page[5..13], &7u64.to_le_bytes());
    assert_eq!(
        call(&host, "next", &[])?,
        [&[0, 1, 0, 0, 0][..], &8199u64.to_le_bytes()].concat()
    );
    Ok(())
}

#[test]
fn raw_coefficients_keep_the_full_width_but_views_check_their_own_bounds() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let host = TradeBridge::open(&dir.path().join("day"), false, true, false)?;
    let row = trade(Some(i128::MAX), None);
    call(&host, "insert", &row)?;
    assert_eq!(call(&host, "get", &ID.to_le_bytes())?, row);
    let bound = 10i128.pow(38);
    for input in [bound, -bound] {
        assert!(matches!(
            call(&host, "ids_above", &input.to_le_bytes()),
            Err(Error::ContractMismatch)
        ));
    }
    assert_eq!(
        call(&host, "above", &(bound - 1).to_le_bytes())?,
        [&[0][..], &row].concat()
    );
    call(&host, "insert", &trade(Some(1), None))?;
    assert!(matches!(call(&host, "total", &[]), Err(Error::OutOfSpace)));
    call(&host, "insert", &trade(Some(i128::MIN), None))?;
    let mut total = 3u64.to_le_bytes().to_vec();
    total.push(1);
    total.extend(0i128.to_le_bytes());
    assert_eq!(call(&host, "total", &[])?, total);
    Ok(())
}

#[test]
fn refuse_a_different_profile_with_the_same_trade_schema() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("day");
    let mut options = TradeBridge::options(false);
    options
        .profile
        .optional
        .push(crate::accelerators::FeatureRequirement { id: 33, version: 5 });
    drop(Local.create_file(&path, &options)?);
    let original = std::fs::read(&path)?;
    for read_only in [true, false] {
        assert!(matches!(
            TradeBridge::open(&path, false, false, read_only),
            Err(Error::Unsupported)
        ));
    }
    assert_eq!(std::fs::read(path)?, original);
    Ok(())
}

#[test]
fn reject_unsupported_batch_shapes_before_returning_pages() {
    use crate::accelerators::{BatchCursor, Column, ColumnarBatch, ReadBatch, Values};
    struct Invalid(u8);
    impl BatchCursor for Invalid {
        fn next_batch(&mut self) -> Result<Option<ReadBatch<'_>>> {
            if self.0 == 0 {
                return Err(Error::Corrupt);
            }
            Ok(Some(ReadBatch {
                data: ColumnarBatch {
                    rows: 1,
                    columns: vec![Column {
                        field: 2,
                        values: Values::U64(&[1]),
                        validity: None,
                    }],
                },
                selection: (self.0 == 1).then_some(&[0]),
            }))
        }
    }
    assert!(matches!(PageCursor::copy(Invalid(0)), Err(Error::Corrupt)));
    assert!(matches!(
        PageCursor::copy(Invalid(1)),
        Err(Error::Unsupported)
    ));
    assert!(matches!(PageCursor::copy(Invalid(2)), Err(Error::Corrupt)));
    assert!(matches!(decimal(&Cell::U64(0)), Err(Error::Corrupt)));
}

#[test]
fn view_results_must_match_the_advertised_wire_schema() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let host = TradeBridge::open(&dir.path().join("day"), false, true, false)?;
    host.views
        .reload("generation=2\n[views.total]\nselect=['trade_id']")?;
    assert!(matches!(host.total(), Err(Error::Corrupt)));
    call(&host, "insert", &trade(Some(1), None))?;
    assert!(matches!(host.total(), Err(Error::Corrupt)));
    host.views
        .reload("generation=3\n[views.total]\nselect=['trade_id','event_time']")?;
    assert!(matches!(host.total(), Err(Error::Corrupt)));
    assert!(matches!(
        host.page("above", &[0; 16]),
        Err(Error::Unsupported)
    ));
    host.views
        .reload("generation=4\n[views.prices]\nselect=['price']")?;
    assert!(matches!(host.total(), Err(Error::Unsupported)));
    assert_eq!(call(&host, "get", &ID.to_le_bytes())?, trade(Some(1), None));
    Ok(())
}
