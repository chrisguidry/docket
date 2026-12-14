use bytes::Bytes;

#[test]
fn open_lower_bound_keeps_the_immediate_successor() {
    use std::ops::Bound::{Excluded, Included};

    use crate::memory::engine::store::SortedSet;

    let mut set = SortedSet::new();
    let scores = [
        f64::NEG_INFINITY,
        f64::MIN,
        -f64::from_bits(1),
        -0.0,
        0.0,
        f64::from_bits(1),
        1.0,
        1.0_f64.next_up(),
        f64::MAX,
        f64::INFINITY,
    ];
    for (i, score) in scores.into_iter().enumerate() {
        set.insert(Bytes::from(vec![i as u8]), score);
    }
    for lo in scores {
        let actual: Vec<_> = set
            .range(Excluded(lo), Included(f64::INFINITY))
            .map(|(_, member)| member[0])
            .collect();
        let expected: Vec<_> = scores
            .iter()
            .enumerate()
            .filter(|(_, score)| **score > lo)
            .map(|(i, _)| i as u8)
            .collect();
        assert_eq!(actual, expected, "lower bound {lo:?}");
    }
}
