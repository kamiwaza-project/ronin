//! Randomness injected by the caller (SCH-007).
//!
//! The scheduler may not depend on `kiyome-core`, which pulls in tokio
//! (spec 03 §2), so it has its own trait; the server adapts its injected
//! generator to it.

/// A source of random numbers.
pub trait Random {
    /// The next random value.
    fn next_u64(&self) -> u64;
}

/// A uniform value in `0..bound`, or `None` when `bound` is 0 (rejection
/// sampling, no modulo bias).
pub fn below(rng: &dyn Random, bound: u64) -> Option<u64> {
    if bound == 0 {
        return None;
    }
    let zone = u64::MAX - (u64::MAX % bound);
    loop {
        let value = rng.next_u64();
        if value < zone {
            return Some(value % bound);
        }
    }
}

/// Shuffles `items` in place (Fisher–Yates).
pub fn shuffle<T>(rng: &dyn Random, items: &mut [T]) {
    for i in (1..items.len()).rev() {
        let bound = u64::try_from(i + 1).unwrap_or(u64::MAX);
        // `bound` is at least 2, so `below` always has a value.
        let j = below(rng, bound)
            .and_then(|j| usize::try_from(j).ok())
            .unwrap_or(i);
        items.swap(i, j);
    }
}
