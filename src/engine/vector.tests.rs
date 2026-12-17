use super::*;

#[test]
fn dispatch_checks_the_target_and_os() {
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    assert_eq!(available(), std::arch::is_aarch64_feature_detected!("neon"));
    #[cfg(not(all(target_arch = "aarch64", target_endian = "little")))]
    assert!(!available());
}

#[test]
fn byte_kernel_appends_on_unaligned_slices_and_scalar_tails() -> Result<()> {
    let prices = [i64::MIN, 101, 100, -1, 0, i64::MAX, 99].repeat(3);
    for threshold in [i64::MIN, -1, 0, 100, i64::MAX] {
        let kernel = PriceFilter::new(threshold);
        for n in 0..=prices.len() {
            let mut input = vec![0];
            input.extend(prices[..n].iter().flat_map(|x| x.to_le_bytes()));
            let mut expected = vec![42];
            expected.extend(prices[..n].iter().map(|&x| u8::from(x > threshold)));
            let mut scalar = vec![42];
            kernel.execute(Mode::Scalar, &input[1..], &mut scalar)?;
            assert_eq!(scalar, expected);
            let mut vector = vec![42];
            let result = kernel.execute(Mode::Simd, &input[1..], &mut vector);
            if available() {
                result?;
                assert_eq!(vector, expected);
            } else {
                assert!(matches!(result, Err(Error::Unsupported)));
                assert_eq!(vector, [42]);
                // Exercise the same safe array loop even on scalar CI hosts.
                kernel.apply(&Mode::Simd, &input[1..], &mut vector, true)?;
                assert_eq!(vector, expected);
            }
        }
    }
    Ok(())
}

#[test]
fn invalid_input_and_missing_isa_leave_output_untouched() {
    let kernel = PriceFilter::new(0);
    let mut output = vec![77];
    for n in 1..8 {
        for mode in [Mode::Simd, Mode::Scalar] {
            assert!(matches!(
                kernel.apply(&mode, &[1; 16][..8 + n], &mut output, true),
                Err(Error::ContractMismatch)
            ));
        }
    }
    for bytes in [&[0; 8][..], &[0; 7][..]] {
        assert!(matches!(
            kernel.apply(&Mode::Simd, bytes, &mut output, false),
            Err(Error::Unsupported)
        ));
    }
    assert_eq!(output, [77]);
}

#[test]
fn nullable_filter_matches_reference_across_splits_and_disabled_isa() -> Result<()> {
    let values = [
        Cell::Null,
        Cell::I64(100),
        Cell::I64(101),
        Cell::I64(99),
        Cell::I64(120),
    ];
    for enabled in [false, true] {
        assert_eq!(greater(&[], 100, enabled)?, [] as [bool; 0]);
        let mut mask = greater(&values[..3], 100, enabled)?;
        mask.extend(greater(&values[3..], 100, enabled)?);
        assert_eq!(mask, [false, false, true, false, true]);
        assert_eq!(mask, greater(&values, 100, enabled)?);
        assert!(matches!(
            greater(&[Cell::U64(0)], 100, enabled),
            Err(Error::ContractMismatch)
        ));
    }
    let mut input = vec![Cell::Null; 1025];
    for (i, cell) in input.iter_mut().enumerate() {
        if i % 3 != 1 {
            *cell = Cell::I64(if i % 2 == 0 { i64::MAX } else { i64::MIN });
        }
    }
    for threshold in [i64::MIN, -1, 0, i64::MAX] {
        let expected = input
            .iter()
            .map(|x| matches!(x, Cell::I64(v) if *v > threshold))
            .collect::<Vec<_>>();
        assert_eq!(greater(&input, threshold, false)?, expected);
        assert_eq!(greater(&input, threshold, true)?, expected);
    }
    Ok(())
}
