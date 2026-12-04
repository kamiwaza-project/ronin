//! Injected randomness (SCH-007).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use rsmad_scheduler::random::{Random, below, shuffle};
use rsmad_scheduler::testing::Seeded;

/// Always the same value.
struct Fixed(u64);

impl Random for Fixed {
    fn next_u64(&self) -> u64 {
        self.0
    }
}

// req: SCH-007 (seeded randomness)
#[test]
fn below_stays_in_range_and_refuses_zero() {
    let rng = Seeded::new(7);
    assert_eq!(below(&rng, 0), None);
    for bound in [1, 2, 3, 10, 1000] {
        for _ in 0..100 {
            assert!(below(&rng, bound).unwrap() < bound);
        }
    }
    assert_eq!(below(&Fixed(17), 5), Some(2));
}

// req: SCH-007 (seeded randomness)
#[test]
fn shuffle_permutes_and_repeats_with_the_seed() {
    let mut a: Vec<u32> = (0..50).collect();
    let mut b = a.clone();
    shuffle(&Seeded::new(1), &mut a);
    shuffle(&Seeded::new(1), &mut b);
    assert_eq!(a, b);
    assert_ne!(a, (0..50).collect::<Vec<_>>());
    let mut sorted = a.clone();
    sorted.sort_unstable();
    assert_eq!(sorted, (0..50).collect::<Vec<_>>());
    let mut c: Vec<u32> = (0..50).collect();
    shuffle(&Seeded::new(2), &mut c);
    assert_ne!(a, c);
}

/// Yields the given values in turn.
struct Sequence(std::cell::Cell<usize>, Vec<u64>);

impl Random for Sequence {
    fn next_u64(&self) -> u64 {
        let i = self.0.get();
        self.0.set(i + 1);
        self.1[i]
    }
}

// req: SCH-007 (seeded randomness)
#[test]
fn values_in_the_biased_tail_are_drawn_again() {
    // u64::MAX % 10 = 5: values from u64::MAX - 5 on are rejected.
    let rng = Sequence(std::cell::Cell::new(0), vec![u64::MAX, u64::MAX - 1, 13]);
    assert_eq!(below(&rng, 10), Some(3));
}

// req: SCH-007 (seeded randomness)
#[test]
fn two_items_are_sometimes_swapped_and_sometimes_not() {
    let outcomes: std::collections::BTreeSet<Vec<u8>> = (0..32)
        .map(|seed| {
            let mut v = vec![0, 1];
            shuffle(&Seeded::new(seed), &mut v);
            v
        })
        .collect();
    assert_eq!(outcomes.len(), 2);
}
