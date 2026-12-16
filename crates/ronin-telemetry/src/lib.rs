//! Metrics, logging and tracing (`docs/spec/10-security-ops.md` §2).
//!
//! [`metrics`] holds the readings `/v1/metrics` reports (jobs HTTP API plan
//! H17). Sinks (statsd), the `telemetry {}` agent block and tracing follow
//! once their protocol documents exist (`docs/spec/02-clean-room.md`).

pub mod metrics;
