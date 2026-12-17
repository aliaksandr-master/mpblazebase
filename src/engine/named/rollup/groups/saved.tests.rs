use super::*;
use crate::{
    engine::{
        Cell::{I64, I128, Null, U64},
        named::{binding, parser},
        tests::trades,
    },
    schema::{DataType, Field},
};

fn groups(select: &str) -> Result<Groups> {
    let mut schema = trades::options().schema;
    for (id, name, ty, param, nullable) in [
        (3, "amount", "decimal", "2", true),
        (4, "ts", "timestamp", "ns", false),
    ] {
        schema.fields.push(Field {
            id,
            name: name.into(),
            data_type: DataType {
                name: ty.into(),
                parameters: vec![param.into()],
            },
            nullable,
            ..schema.fields[0].clone()
        });
    }
    let source = format!(
        r#"
        generation = 1
        [views.v]
        parameters = {{ width = "duration_ns" }}
        group_by = ["trade_id", "time_bucket(ts, :width)"]
        select = [{select}]
    "#
    );
    let (_, plans) = parser::parse(&schema, &source)?;
    let plan = &plans["v"];
    binding::validate(&schema, plan)?;
    Groups::new(plan, &[1, 4, 3], &[0, 10])
}

const COUNT: &str = "'count(*)'";
const MEASURES: &str =
    "'count(*)','count(amount)','mean(amount)','low(amount)','high(amount)','sum(amount)'";

fn sample() -> Result<Vec<u8>> {
    let mut original = groups(MEASURES)?;
    assert_eq!(original.track(&[U64(u64::MAX), I64(-1), I128(10)], 0)?, 0);
    assert_eq!(original.track(&[U64(0), I64(1), I128(-2)], 1)?, 1);
    original.flush()?;
    assert_eq!(original.track(&[U64(u64::MAX), I64(-5), Null], 2)?, 0);
    assert_eq!(original.track(&[U64(0), I64(20), Null], 3)?, 2);
    original.export()
}

#[test]
fn disjoint_merge_and_removal_use_first_seen_ids() -> Result<()> {
    let bytes = sample()?;
    assert_eq!(sample()?, bytes);
    let mut current = groups(MEASURES)?;
    assert_eq!(current.restore(&bytes, &BTreeSet::from([1]))?, 2);
    current.push(&[U64(u64::MAX), I64(-2), I128(20)], 4)?;
    current.push(&[U64(1), I64(25), I128(-3)], 5)?;
    let (rows, merges, _) = current.finish()?;
    assert_eq!(merges, 6);
    assert_eq!(
        rows,
        [
            vec![U64(0), I64(20), U64(1), U64(0), Null, Null, Null, Null],
            vec![
                U64(1),
                I64(20),
                U64(1),
                U64(1),
                I128(-3_000_000),
                I128(-3),
                I128(-3),
                I128(-3)
            ],
            vec![
                U64(u64::MAX),
                I64(-10),
                U64(3),
                U64(2),
                I128(15_000_000),
                I128(10),
                I128(20),
                I128(30)
            ],
        ]
    );

    let mut deleted = groups(MEASURES)?;
    assert_eq!(deleted.restore(&bytes, &BTreeSet::from([0, 1, 2]))?, 0);
    assert_eq!(deleted.finish()?, (vec![], 0, 0));
    Ok(())
}

#[test]
fn empty_and_single_group_pin_the_version_one_wire_format() -> Result<()> {
    let mut expected = b"MGR1\0\0\0\0\x02\x01\x01\0\x01\0\0\0\0\0\0\0".to_vec();
    assert_eq!(groups(COUNT)?.export()?, expected);
    let mut single = groups(COUNT)?;
    assert_eq!(single.restore(&expected, &BTreeSet::new())?, 0);
    assert_eq!(single.track(&[U64(9), I64(-1)], 0)?, 0);
    expected[4] = 1;
    expected.extend_from_slice(&0_u32.to_le_bytes());
    expected.extend_from_slice(&9_u64.to_le_bytes());
    expected.extend_from_slice(&(-10_i64).to_le_bytes());
    expected.extend_from_slice(&[1, 0, 1]); // COUNT, scale zero, count one.
    expected.extend_from_slice(&[0; 47]);
    assert_eq!(single.export()?, expected);
    let mut restored = groups(COUNT)?;
    assert_eq!(restored.restore(&expected, &BTreeSet::new())?, 1);
    assert!(matches!(
        restored.restore(&expected, &BTreeSet::new()),
        Err(Error::Conflict)
    ));
    assert_eq!(restored.finish()?.0, [vec![U64(9), I64(-10), U64(1)]]);
    Ok(())
}

#[test]
fn reject_bad_layout_before_installing_even_one_state() -> Result<()> {
    let bytes = sample()?;
    let mut target = groups(MEASURES)?;
    let dirty = BTreeSet::from([0, 1, 2]);
    for len in 0..bytes.len() {
        assert!(target.restore(&bytes[..len], &dirty).is_err());
    }
    let mut extra = bytes.clone();
    extra.push(0);
    assert!(target.restore(&extra, &dirty).is_err());
    assert!(target.restore(&bytes, &BTreeSet::from([3])).is_err());
    for i in 0..size_of::<Header>() {
        let mut bad = bytes.clone();
        bad[i] ^= 0xff;
        assert!(target.restore(&bad, &dirty).is_err());
    }

    let first = size_of::<Header>();
    let width = (bytes.len() - first) / 3;
    let second = first + width;
    for (offset, value) in [
        (second, 1),      // duplicate ID
        (second, 3),      // out-of-range ID
        (second + 12, 0), // duplicate key
        (second + 12, 9), // unaligned bucket
        (second + 20, 2), // wrong metric
        (second + 21, 1), // wrong scale
        (second + 30, 1), // nonzero COUNT coefficient
    ] {
        let mut bad = bytes.clone();
        bad[offset] = value;
        assert!(target.restore(&bad, &dirty).is_err());
        assert!(target.restore(&bad, &BTreeSet::new()).is_err());
    }
    assert_eq!(target.restore(&bytes, &BTreeSet::new())?, 3);
    Ok(())
}

#[test]
fn all_sixteen_key_positions_preserve_signedness() -> Result<()> {
    let mut group = groups(COUNT)?;
    group.dimensions.clear();
    assert!(matches!(group.layout(0), Err(Error::Unsupported)));
    let dimension = |column| super::super::Dimension {
        column,
        interval: None,
        unsigned: column % 2 == 1,
    };
    group.dimensions.extend((0..16).map(dimension));
    let (header, _) = group.layout(0)?;
    assert_eq!(header.unsigned.get(), 0xaaaa);
    group.dimensions.push(dimension(16));
    assert!(matches!(group.layout(0), Err(Error::Unsupported)));
    Ok(())
}

#[test]
fn group_state_and_wire_limits_apply_before_allocation() -> Result<()> {
    let mut narrow = groups(COUNT)?;
    assert!(narrow.layout(65_536).is_ok());
    assert!(matches!(narrow.layout(65_537), Err(Error::Backpressure)));
    narrow.limit = 1;
    assert_eq!(narrow.track(&[U64(1), I64(1)], 0)?, 0);
    assert!(matches!(
        narrow.track(&[U64(2), I64(2)], 1),
        Err(Error::Backpressure)
    ));
    let wide = groups(&[COUNT; 32].join(","))?;
    assert_eq!(wide.limit, (64 * 1024 * 1024) / (32 * 50));
    assert!(matches!(wide.layout(wide.limit), Err(Error::Backpressure)));
    assert!(matches!(
        wide.layout(wide.limit + 1),
        Err(Error::Backpressure)
    ));
    Ok(())
}

#[test]
fn export_requires_typed_tracked_and_finalizable_groups() -> Result<()> {
    let mut mismatched = groups(COUNT)?;
    mismatched.track(&[I64(1), I64(0)], 0)?;
    assert!(matches!(mismatched.export(), Err(Error::ContractMismatch)));
    let mut untracked = groups(COUNT)?;
    untracked.push(&[U64(1), I64(0)], 0)?;
    assert!(matches!(untracked.export(), Err(Error::ContractMismatch)));
    let mut overflow = groups("'sum(amount)'")?;
    overflow.track(&[U64(1), I64(0), I128(i128::MAX)], 0)?;
    overflow.track(&[U64(1), I64(1), I128(1)], 1)?;
    assert!(matches!(overflow.export(), Err(Error::OutOfSpace)));
    Ok(())
}
