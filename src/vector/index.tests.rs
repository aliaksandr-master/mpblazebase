use super::{cosine, distance, dot};

#[test]
fn all_tails_and_multiple_blocks() {
    for size in 1_u16..=24 {
        let a = vec![2.0; usize::from(size)];
        let b = vec![-1.0; usize::from(size)];
        let n = f64::from(size);
        assert_eq!(dot(&a, &b).to_bits(), (-2.0 * n).to_bits());
        assert_eq!(distance(&a, &b).to_bits(), (9.0 * n).sqrt().to_bits());
    }
}

#[test]
fn extreme_values_and_exact_self_similarity() {
    for value in [f32::from_bits(1), 1.0, f32::MAX] {
        let vector = [value; 11];
        let square = dot(&vector, &vector);
        assert!(square > 0.0 && square.is_finite());
        assert_eq!(
            cosine(&vector, &vector, square, square).to_bits(),
            1.0_f64.to_bits()
        );
        assert!(distance(&vector, &[-value; 11]).is_finite());
    }
}

#[test]
fn a_moved_row_remains_addressable_and_replaces_the_worst() -> super::super::Result<()> {
    use super::{Candidate, Index, Key, Metric, Search, Top};
    let mut index = Index::default();
    let a = Key::new(b"a")?;
    let b = Key::new(b"b")?;
    let c = Key::new(b"c")?;
    assert!(Candidate { loss: 0., key: a } == Candidate { loss: 0., key: a });
    assert!(!index.remove(c));
    index.put(a, &[0.], String::new());
    index.put(b, &[1.], String::new());
    index.put(c, &[3.], String::new());
    let mut top = Top::new(&[1.], Search::new(Metric::Dot, 1));
    top.scan(&index, &|_| true);
    assert_eq!(top.finish()[0].key, c);
    index.remove(a);
    assert_eq!(index.get(c), Some((&[3.][..], "")));
    index.remove(c);
    index.remove(b);
    assert_eq!(index.count(1), 0);
    Ok(())
}
