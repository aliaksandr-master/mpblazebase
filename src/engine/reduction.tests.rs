use super::*;
use Metric::{Close, Count, Max, Mean, Min, Open, Sum};

fn sample(value: i128, ordinal: u64) -> Sample {
    Sample {
        value: Some(value),
        ordinal,
    }
}

fn accumulate(measure: Measure, values: &[i128]) -> Result<State> {
    let mut state = measure.initial();
    for (ordinal, &value) in values.iter().enumerate() {
        measure.accumulate(&mut state, &sample(value, ordinal as u64))?;
    }
    Ok(state)
}

#[test]
fn minute_uses_global_ordinals_even_when_timestamps_tie() -> Result<()> {
    // (timestamp ns, stable key, price, volume), all in minute zero.
    let mut trades = [
        (10, 4, 103, 1),
        (10, 2, 100, 2),
        (59_000_000_000_u64, 5, 99, 4),
    ];
    trades.sort_by_key(|&(timestamp, key, _, _)| (timestamp, key));
    for (metric, expected) in [(Open, 100), (Max, 103), (Min, 99), (Close, 99), (Sum, 7)] {
        let measure = Measure::new(metric, 2)?;
        let mut scalar = measure.initial();
        let mut parts = Vec::new();
        for (ordinal, &(_, _, price, volume)) in trades.iter().enumerate() {
            let input = sample(if metric == Sum { volume } else { price }, ordinal as u64);
            measure.accumulate(&mut scalar, &input)?;
            let mut part = measure.initial();
            measure.accumulate(&mut part, &input)?;
            parts.push(part);
        }
        assert_eq!(measure.finalize(&scalar)?, Cell::I128(expected));
        for order in [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ] {
            let mut target = measure.initial();
            for index in order {
                measure.merge(&mut target, &parts[index])?;
            }
            assert_eq!(target.bytes, scalar.bytes);
        }
    }
    Ok(())
}

const NULL: Sample = Sample {
    value: None,
    ordinal: 17,
};

#[test]
fn empty_null_mixed_and_retractions() -> Result<()> {
    for (metric, expected) in [
        (Count, Cell::U64(3)),
        (Sum, Cell::I128(-2)),
        (Mean, Cell::I128(-666_667)),
        (Min, Cell::I128(-5)),
        (Max, Cell::I128(3)),
        (Open, Cell::I128(-5)),
        (Close, Cell::I128(0)),
    ] {
        let measure = Measure::new(metric, 0)?;
        let mut state = measure.initial();
        let buffer = state.bytes.as_ptr();
        let empty = if metric == Count {
            Cell::U64(0)
        } else {
            Cell::Null
        };
        assert_eq!(measure.finalize(&state)?, empty);
        measure.accumulate(&mut state, &NULL)?;
        assert_eq!(measure.finalize(&state)?, empty);
        let contributions = [sample(-5, 0), NULL, sample(3, 5), sample(0, u64::MAX)];
        for input in contributions {
            measure.accumulate(&mut state, &input)?;
        }
        measure.merge(&mut state, &measure.initial())?;
        assert_eq!(measure.finalize(&state)?, expected);
        if matches!(metric, Count | Sum | Mean) {
            assert!(measure.supports_retraction());
            for input in contributions {
                measure.retract(&mut state, &input)?;
            }
            assert_eq!(state.bytes, measure.initial().bytes);
            assert!(matches!(
                measure.retract(&mut state, &sample(0, 0)),
                Err(Error::Conflict)
            ));
        } else {
            assert!(!measure.supports_retraction());
            assert!(matches!(
                measure.retract(&mut state, &contributions[0]),
                Err(Error::Unsupported)
            ));
            assert_eq!(measure.finalize(&state)?, expected);
        }
        assert_eq!(state.bytes.as_ptr(), buffer);
    }
    Ok(())
}

#[test]
fn weighted_mean_retraction_and_half_even() -> Result<()> {
    let mean = Measure::new(Mean, 32)?;
    let mut partial = accumulate(mean, &[8, 12])?;
    mean.merge(&mut partial, &accumulate(mean, &[9])?)?;
    assert_eq!(mean.finalize(&partial)?, Cell::I128(9_666_667));
    mean.retract(&mut partial, &sample(9, 2))?;
    assert_eq!(mean.finalize(&partial)?, Cell::I128(10_000_000));
    for sign in [-1, 1] {
        for (total, expected) in [(1, 7812), (3, 23438), (129, 1_007_812), (131, 1_023_438)] {
            let mut state = accumulate(mean, &[0; 127])?;
            mean.accumulate(&mut state, &sample(sign * total, 127))?;
            assert_eq!(mean.finalize(&state)?, Cell::I128(sign * expected));
        }
    }
    Ok(())
}

#[test]
fn mean_scales_without_intermediate_overflow() -> Result<()> {
    let mean = Measure::new(Mean, 0)?;
    for extreme in [i128::MAX, i128::MIN] {
        let mut state = accumulate(mean, &[extreme])?;
        assert!(matches!(mean.finalize(&state), Err(Error::OutOfSpace)));
        // A million samples: one extreme and 999,999 zeros.
        state.bytes[2..10].copy_from_slice(&1_000_000_u64.to_le_bytes());
        assert_eq!(mean.finalize(&state)?, Cell::I128(extreme));
        mean.accumulate(&mut state, &sample(extreme.signum(), 0))?;
        mean.retract(&mut state, &sample(0, 1))?;
        assert!(matches!(mean.finalize(&state), Err(Error::OutOfSpace)));
    }
    let mut state = accumulate(mean, &[i128::MAX, i128::MAX])?;
    state.bytes[2..10].copy_from_slice(&2_000_000_u64.to_le_bytes());
    assert_eq!(mean.finalize(&state)?, Cell::I128(i128::MAX));
    Ok(())
}

#[test]
fn merge_checks_each_sign_before_cancellation() -> Result<()> {
    let sum = Measure::new(Sum, 38)?;
    for extreme in [i128::MAX, i128::MIN] {
        let mut state = accumulate(sum, &[extreme])?;
        assert_eq!(sum.finalize(&state)?, Cell::I128(extreme));
        let unit = extreme.signum();
        sum.accumulate(&mut state, &sample(unit, 1))?;
        assert!(matches!(sum.finalize(&state), Err(Error::OutOfSpace)));
        sum.accumulate(&mut state, &sample(-unit, 2))?;
        assert_eq!(sum.finalize(&state)?, Cell::I128(extreme));
        let overflow = accumulate(sum, &[extreme, unit, -unit])?;
        let previous = state.bytes.clone();
        assert!(matches!(
            sum.merge(&mut state, &overflow),
            Err(Error::OutOfSpace)
        ));
        assert_eq!(state.bytes, previous);
    }
    let mut left = accumulate(sum, &[i128::MAX, i128::MAX, 1])?;
    let mut right = accumulate(sum, &[i128::MIN, -i128::MAX])?;
    let negative = accumulate(sum, &[i128::MIN, -i128::MAX])?;
    sum.merge(&mut right, &left)?;
    sum.merge(&mut left, &negative)?;
    assert_eq!(left.bytes, right.bytes);
    assert_eq!(sum.finalize(&left)?, Cell::I128(0));
    Ok(())
}

#[test]
fn impossible_retractions_leave_bytes_unchanged() -> Result<()> {
    for metric in [Sum, Mean] {
        let measure = Measure::new(metric, 0)?;
        for (inputs, invalid) in [
            (&[10, -5][..], 9),
            (&[10, -5], -4),
            (&[10], 11),
            (&[-10], -11),
            (&[0], -1),
            (&[i128::MAX, 1], 0),
            (&[i128::MIN, -1], 0),
        ] {
            let mut state = accumulate(measure, inputs)?;
            let old = state.bytes.clone();
            assert!(matches!(
                measure.retract(&mut state, &sample(invalid, 0)),
                Err(Error::Conflict)
            ));
            assert_eq!(state.bytes, old);
        }
    }
    Ok(())
}

#[test]
fn ordered_conflict_checks_compared_candidates() -> Result<()> {
    for metric in [Open, Close] {
        let measure = Measure::new(metric, 3)?;
        let mut state = accumulate(measure, &[-1])?;
        measure.accumulate(&mut state, &sample(-1, 0))?;
        let old = state.bytes.clone();
        assert!(matches!(
            measure.merge(&mut state, &accumulate(measure, &[1])?),
            Err(Error::Conflict)
        ));
        assert_eq!(state.bytes, old);
        assert_eq!(measure.finalize(&state)?, Cell::I128(-1));
    }
    Ok(())
}

#[test]
fn version_one_layout_and_compatibility() -> Result<()> {
    assert!(Measure::new(Mean, 33).is_err());
    assert!(Measure::new(Min, 39).is_err());
    let measure = Measure::new(Open, 12)?;
    let mut state = measure.initial();
    measure.accumulate(&mut state, &sample(-513, 258))?;
    assert_eq!(state.version, 1);
    let mut expected = vec![0; 50];
    expected[..3].copy_from_slice(&[6, 12, 1]);
    expected[26..28].copy_from_slice(&[1, 2]);
    expected[42..44].copy_from_slice(&[2, 1]);
    assert_eq!(state.bytes, expected);
    let mut other_version = measure.initial();
    other_version.version = 2;
    for bad in [
        other_version,
        Measure::new(Close, 12)?.initial(),
        Measure::new(Open, 11)?.initial(),
    ] {
        assert!(matches!(
            measure.merge(&mut state, &bad),
            Err(Error::ContractMismatch)
        ));
        assert_eq!(state.bytes, expected);
    }
    Ok(())
}

#[test]
fn rejects_malformed_states_and_count_overflow() -> Result<()> {
    for (metric, offset) in [
        (Count, 10),
        (Count, 26),
        (Sum, 10),
        (Sum, 42),
        (Open, 42),
        (Close, 26),
    ] {
        let measure = Measure::new(metric, 0)?;
        let mut state = measure.initial();
        state.bytes[offset] = 1;
        assert!(matches!(measure.finalize(&state), Err(Error::Corrupt)));
    }
    let measure = Measure::new(Max, 1)?;
    let mut state = accumulate(measure, &[1, 2])?;
    state.bytes[26] = 1;
    assert!(matches!(measure.finalize(&state), Err(Error::Corrupt)));
    state.bytes.truncate(49);
    assert!(matches!(
        measure.accumulate(&mut state, &NULL),
        Err(Error::Corrupt)
    ));
    let count = Measure::new(Count, 0)?;
    let mut full = count.initial();
    full.bytes[2..10].copy_from_slice(&u64::MAX.to_le_bytes());
    assert!(matches!(
        count.accumulate(&mut full, &sample(0, 1)),
        Err(Error::OutOfSpace)
    ));
    assert_eq!(count.finalize(&full)?, Cell::U64(u64::MAX));
    Ok(())
}
