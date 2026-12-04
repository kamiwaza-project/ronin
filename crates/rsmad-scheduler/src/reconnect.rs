//! Which allocation of a reconnect pair stays.
//!
//! When a disconnected client comes back, its allocation (the original) and
//! the one placed for it (the replacement) both exist; the group's
//! `disconnect.reconcile` picks one: `keep_original`, `keep_replacement`,
//! `longest_running`, or `best_score` (the default).

use rsmad_structs::Allocation;
use rsmad_structs::go::is_go_zero;

/// The allocation that stays.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Keep {
    /// The allocation that was disconnected.
    Original,
    /// The allocation placed for it.
    Replacement,
}

/// Which of `original` and `replacement` stays under `strategy`. Ties and
/// missing data keep the original.
#[must_use]
pub fn keep(original: &Allocation, replacement: &Allocation, strategy: &str) -> Keep {
    let replacement_wins = match strategy {
        "keep_original" => false,
        "keep_replacement" => true,
        "longest_running" => match (running_since(original), running_since(replacement)) {
            (Some(o), Some(r)) => r < o,
            (None, Some(_)) => true,
            _ => false,
        },
        _ => match (score(original), score(replacement)) {
            (Some(o), Some(r)) => r > o,
            _ => false,
        },
    };
    if replacement_wins {
        Keep::Replacement
    } else {
        Keep::Original
    }
}

/// The earliest start of the allocation's running tasks, as Go seconds and
/// nanoseconds.
fn running_since(alloc: &Allocation) -> Option<(i64, u32)> {
    alloc
        .task_states
        .iter()
        .flat_map(|m| m.values())
        .flatten()
        .filter(|s| s.state == "running" && !is_go_zero(&s.started_at))
        .map(|s| (s.started_at.sec, s.started_at.nsec))
        .min()
}

/// The normalized score the allocation got on its own node.
fn score(alloc: &Allocation) -> Option<f64> {
    alloc
        .metrics
        .as_deref()?
        .score_meta_data
        .as_ref()?
        .iter()
        .find(|m| m.node_id == alloc.node_id)
        .map(|m| m.norm_score)
}
