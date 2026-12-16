//! The server gauges `/v1/metrics` reports (API-009; names from the public
//! telemetry reference <https://developer.hashicorp.com/nomad/docs/reference/metrics>;
//! recorded scenario `metrics.toml`; jobs HTTP API plan H17, Q107).
//!
//! [`leader_gauges`] reads the leader's queues and is cheap enough for its
//! lock (counts only, no allocation per evaluation); [`job_status_gauges`] walks the jobs once and takes no lock.

use ronin_state::State;

use crate::Leader;

/// The broker, blocked evaluation and plan queue gauges of `leader`.
/// `broker.total_cancelable` is the duplicates the blocked tracker holds to
/// cancel; `blocked_evals.total_quota_limit` is 0 (quotas are Enterprise).
#[must_use]
pub fn leader_gauges(leader: &Leader) -> Vec<(&'static str, f64)> {
    let broker = leader.broker().totals();
    let blocked = leader.blocked().stats();
    let count = |n: usize| f64::from(u32::try_from(n).unwrap_or(u32::MAX));
    vec![
        ("nomad.nomad.broker.total_ready", count(broker.total_ready)),
        (
            "nomad.nomad.broker.total_unacked",
            count(broker.total_unacked),
        ),
        (
            "nomad.nomad.broker.total_pending",
            count(broker.total_pending),
        ),
        (
            "nomad.nomad.broker.total_waiting",
            count(broker.total_waiting),
        ),
        (
            "nomad.nomad.broker.total_cancelable",
            count(blocked.total_duplicates),
        ),
        (
            "nomad.nomad.blocked_evals.total_blocked",
            count(blocked.total_blocked),
        ),
        (
            "nomad.nomad.blocked_evals.total_escaped",
            count(blocked.total_escaped),
        ),
        ("nomad.nomad.blocked_evals.total_quota_limit", 0.0),
        ("nomad.nomad.plan.queue_depth", count(leader.plans_queued())),
    ]
}

/// The job status gauges: the jobs of every namespace by their stored
/// status (`pending`, `running`, `dead`), which every commit keeps current.
#[must_use]
pub fn job_status_gauges(state: &State) -> Vec<(&'static str, f64)> {
    let (mut pending, mut running, mut dead) = (0_u32, 0_u32, 0_u32);
    for job in state.jobs() {
        match job.status.as_str() {
            "pending" => pending += 1,
            "running" => running += 1,
            "dead" => dead += 1,
            _ => {}
        }
    }
    vec![
        ("nomad.nomad.job_status.dead", f64::from(dead)),
        ("nomad.nomad.job_status.pending", f64::from(pending)),
        ("nomad.nomad.job_status.running", f64::from(running)),
    ]
}
