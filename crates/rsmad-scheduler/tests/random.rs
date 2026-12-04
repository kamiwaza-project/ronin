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
