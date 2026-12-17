use super::*;
use crate::{
    engine::Cell::{I64, I128, Null, U64},
    schema::DataType,
    views::{Definition, UpdateMode},
};

fn ty(name: &str) -> DataType {
    DataType {
        name: name.into(),
        parameters: match name {
            "decimal" => vec!["2".into()],
            "timestamp" => vec!["ns".into()],
            _ => vec![],
        },
    }
}

fn field(id: u32, kind: &str) -> Expr {
    Expr::Field {
        id,
        data_type: ty(kind),
    }
}

fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Call {
        function: name.into(),
        args,
        data_type: ty(match name {
            "time_bucket" => "timestamp",
            "count" => "u64",
            _ => "i128",
        }),
    }
}

// Groups consumes the input fields of an already bound plan.
fn plan(group_by: Vec<Expr>, expressions: Vec<Expr>) -> Plan {
    Plan {
        definition: Definition {
            name: "test".into(),
            expressions,
            update_mode: UpdateMode::Synchronous,
            aggregate: true,
        },
        group_by,
        filter: None,
        parameters: vec![],
        order: vec![],
        view_hash: vec![],
        functions_hash: vec![],
        contract_hash: vec![],
    }
}

fn bucket() -> Expr {
    call(
        "time_bucket",
        vec![field(3, "timestamp"), Expr::Parameter("interval".into())],
    )
}

#[test]
fn global_empty_null_and_nonempty_states() -> Result<()> {
    let mut expressions = vec![call("count", vec![])];
    expressions.extend(
        ["count", "sum", "min", "max", "mean"].map(|name| call(name, vec![field(1, "i64")])),
    );
    let input = plan(vec![], expressions);
    let new = || Groups::new(&input, &[1], &[]);
    let (rows, merges, peak) = new()?.finish()?;
    assert_eq!(rows, [vec![U64(0), U64(0), Null, Null, Null, Null]]);
    assert_eq!(merges, 0);
    assert!(peak > 0);
    let mut null = new()?;
    null.push(&[Null], 0)?;
    assert_eq!(
        null.finish()?.0,
        [vec![U64(1), U64(0), Null, Null, Null, Null]]
    );

    let mut mixed = new()?;
    mixed.push(&[I64(10)], 0)?;
    mixed.push(&[I64(12)], 1)?;
    mixed.flush()?;
    mixed.push(&[Null], 2)?;
    mixed.push(&[I64(20)], 3)?;
    assert_eq!(
        mixed.finish()?,
        (
            vec![vec![
                U64(4),
                U64(3),
                I128(42),
                I128(10),
                I128(20),
                I128(14_000_000)
            ]],
            6,
            2 * peak
        )
    );
    Ok(())
}

#[test]
fn tied_ticks_in_independent_partials_merge_in_any_order() -> Result<()> {
    const MINUTE: u64 = 60_000_000_000;
    let price = field(4, "decimal");
    let ordered = |name| call(name, vec![price.clone(), field(3, "timestamp")]);
    let input = plan(
        vec![field(1, "u64"), bucket()],
        vec![
            ordered("open"),
            call("high", vec![price.clone()]),
            call("low", vec![price.clone()]),
            ordered("close"),
            call("sum", vec![field(2, "u64")]),
        ],
    );
    let new = || Groups::new(&input, &[3, 4, 2, 1], &[0, MINUTE]);
    assert_eq!(new()?.finish()?, (vec![], 0, 0));
    let ticks = [
        [I64(1), I128(100), U64(2), U64(u64::MAX)],
        [I64(1), I128(103), U64(1), U64(u64::MAX)],
        [I64(1), I128(99), U64(4), U64(u64::MAX)],
        [I64(1), I128(-2), U64(3), U64(1)],
        [I64(60_000_000_000), I128(7), U64(9), U64(u64::MAX)],
    ];
    let mut scalar = new()?;
    for (ordinal, tick) in ticks.iter().enumerate() {
        scalar.push(tick, ordinal as u64)?;
    }
    let rows = scalar.finish()?.0;
    assert_eq!(
        rows,
        [
            vec![
                U64(1),
                I64(0),
                I128(-2),
                I128(-2),
                I128(-2),
                I128(-2),
                I128(3)
            ],
            vec![
                U64(u64::MAX),
                I64(0),
                I128(100),
                I128(103),
                I128(99),
                I128(99),
                I128(7)
            ],
            vec![
                U64(u64::MAX),
                I64(60_000_000_000),
                I128(7),
                I128(7),
                I128(7),
                I128(7),
                I128(9)
            ],
        ]
    );
    for order in [[0, 1, 2], [2, 0, 1], [1, 2, 0], [2, 1, 0]] {
        let mut partials = [new()?, new()?, new()?];
        for (ordinal, tick) in ticks.iter().enumerate() {
            partials[ordinal % 3].push(tick, ordinal as u64)?;
        }
        let mut combined = new()?;
        for index in order {
            combined.pending = std::mem::take(&mut partials[index].pending);
            combined.flush()?;
        }
        let (actual, merges, _) = combined.finish()?;
        assert_eq!(actual, rows);
        assert_eq!(merges, 10);
    }
    Ok(())
}

#[test]
fn negative_buckets_floor_and_check_the_lower_boundary() -> Result<()> {
    let input = plan(vec![bucket()], vec![call("count", vec![])]);
    let new = || Groups::new(&input, &[3], &[10]);
    let mut groups = new()?;
    for (ordinal, time) in [0, -1, -11, -10].into_iter().enumerate() {
        groups.push(&[I64(time)], ordinal as u64)?;
    }
    assert_eq!(
        groups.finish()?.0,
        [
            vec![I64(-20), U64(1)],
            vec![I64(-10), U64(2)],
            vec![I64(0), U64(1)]
        ]
    );
    assert!(new()?.push(&[I64(i64::MIN)], 0).is_err());
    Ok(())
}

#[test]
fn budget_is_independent_of_batch_boundaries() -> Result<()> {
    let input = plan(vec![field(2, "i64")], vec![call("count", vec![])]);
    let one = Measure::new(Metric::Count, 0)?.initial().bytes.len();
    for batch in 1..=6 {
        let mut groups = Groups::new(&input, &[2], &[0])?;
        groups.limit = 2;
        for (ordinal, key) in [2, 2, -1, 2, -1, 2].into_iter().enumerate() {
            groups.push(&[I64(key)], ordinal as u64)?;
            if (ordinal + 1).is_multiple_of(batch) {
                groups.flush()?;
            }
        }
        let (rows, _, peak) = groups.finish()?;
        assert_eq!(rows, [vec![I64(-1), U64(2)], vec![I64(2), U64(4)]]);
        assert_eq!(peak, 2 * one);

        let mut full = Groups::new(&input, &[2], &[0])?;
        full.limit = 2;
        for (ordinal, key) in [2, 2, -1].into_iter().enumerate() {
            full.push(&[I64(key)], ordinal as u64)?;
            if (ordinal + 1).is_multiple_of(batch) {
                full.flush()?;
            }
        }
        assert!(matches!(full.push(&[I64(3)], 3), Err(Error::Backpressure)));
    }
    Ok(())
}

#[test]
fn narrow_and_wide_plans_respect_both_caps() -> Result<()> {
    let count = call("count", vec![]);
    let narrow = plan(vec![field(1, "u64")], vec![count.clone()]);
    assert_eq!(Groups::new(&narrow, &[1], &[0])?.limit, 65_536);
    let wide = plan(vec![field(1, "u64")], vec![count; 32]);
    let groups = Groups::new(&wide, &[1], &[0])?;
    let width = 32 * Measure::new(Metric::Count, 0)?.initial().bytes.len();
    assert_eq!(groups.limit, 64 * 1024 * 1024 / width);
    Ok(())
}

#[test]
fn missing_columns_and_invalid_keys_fail_closed() -> Result<()> {
    let count = call("count", vec![]);
    let input = plan(vec![bucket()], vec![count.clone()]);
    for intervals in [vec![], vec![0], vec![u64::MAX]] {
        assert!(Groups::new(&input, &[3], &intervals).is_err());
    }
    assert!(Groups::new(&input, &[7], &[10]).is_err());
    for bad in [Null, U64(0)] {
        assert!(Groups::new(&input, &[3], &[10])?.push(&[bad], 0).is_err());
    }
    let malformed = plan(vec![call("time_bucket", vec![])], vec![count]);
    assert!(Groups::new(&malformed, &[3], &[10]).is_err());
    for expressions in [
        vec![],
        vec![field(3, "u64")],
        vec![call("unknown", vec![])],
        vec![call("sum", vec![])],
    ] {
        assert!(Groups::new(&plan(vec![], expressions), &[3], &[]).is_err());
    }
    let sum = plan(vec![], vec![call("sum", vec![field(1, "i64")])]);
    assert!(
        Groups::new(&sum, &[1], &[])?
            .push(&[Cell::F64(0.5)], 0)
            .is_err()
    );
    Ok(())
}

#[test]
fn overflow_never_returns_a_partial_result() -> Result<()> {
    let input = plan(vec![], vec![call("sum", vec![field(1, "decimal")])]);
    for split in [true, false] {
        let mut groups = Groups::new(&input, &[1], &[])?;
        groups.push(&[I128(i128::MAX)], 0)?;
        if split {
            groups.flush()?;
        }
        let result = groups.push(&[I128(1)], 1).and_then(|()| groups.finish());
        assert!(result.is_err());
    }
    Ok(())
}
