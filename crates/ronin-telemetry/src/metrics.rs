//! The agent's metrics as `/v1/metrics` reports them (API-009; recorded
//! scenario `metrics.toml`; jobs HTTP API plan H17, Q107–Q109).
//!
//! A [`Summary`] is one reading: the gauges and the interval it falls in.
//! [`Summary::to_json`] writes go-metrics' display form;
//! [`Summary::to_prometheus`] writes the Prometheus text exposition format
//! (<https://prometheus.io/docs/instrumenting/exposition_formats/>).
//! Counters and samples are not measured yet: their lists are empty.

use std::collections::BTreeMap;
use std::fmt::Write as _;

use serde_json::{Value, json};

/// The content type of the Prometheus form (recorded `prometheus`).
pub const PROMETHEUS_CONTENT_TYPE: &str =
    "text/plain; version=0.0.4; charset=utf-8; escaping=underscores";

/// The length of a go-metrics interval in seconds (recorded: `Rate` is
/// `Sum` over 10 seconds, and `Timestamp` falls on a multiple of 10).
const INTERVAL_SECONDS: i64 = 10;

/// One gauge reading.
#[derive(Debug, Clone, PartialEq)]
pub struct Gauge {
    /// The dotted name (`nomad.raft.peers`).
    pub name: String,
    /// Its labels (`host`).
    pub labels: BTreeMap<String, String>,
    /// Its value.
    pub value: f64,
}

/// One reading of the agent's metrics.
#[derive(Debug, Clone, PartialEq)]
pub struct Summary {
    /// When it was taken.
    pub timestamp: jiff::Timestamp,
    /// The gauges, in any order.
    pub gauges: Vec<Gauge>,
}

impl Summary {
    /// The gauges sorted by name, then labels.
    fn sorted(&self) -> Vec<&Gauge> {
        let mut gauges: Vec<&Gauge> = self.gauges.iter().collect();
        gauges.sort_by(|a, b| a.name.cmp(&b.name).then_with(|| a.labels.cmp(&b.labels)));
        gauges
    }

    /// go-metrics' display form (Q108): `Counters`, `Gauges`, `Points`,
    /// `PrecisionGauges`, `Samples` and `Timestamp`, the interval start in
    /// Go's `time.String` form.
    #[must_use]
    pub fn to_json(&self) -> Value {
        let gauges: Vec<Value> = self
            .sorted()
            .into_iter()
            .map(|g| json!({ "Labels": g.labels, "Name": g.name, "Value": g.value }))
            .collect();
        json!({
            "Counters": [],
            "Gauges": gauges,
            "Points": [],
            "PrecisionGauges": [],
            "Samples": [],
            "Timestamp": go_time_string(interval_start(self.timestamp)),
        })
    }

    /// The Prometheus text form (Q109): one family per gauge, `.` as `_`,
    /// sorted by name, as `# HELP n n`, `# TYPE n gauge`, `n{labels} v`.
    #[must_use]
    pub fn to_prometheus(&self) -> String {
        let mut out = String::new();
        let mut last = None;
        for g in self.sorted() {
            let name = g.name.replace('.', "_");
            if last.as_deref() != Some(name.as_str()) {
                let _ = writeln!(out, "# HELP {name} {name}");
                let _ = writeln!(out, "# TYPE {name} gauge");
            }
            let labels: Vec<String> = g
                .labels
                .iter()
                .map(|(k, v)| format!("{k}=\"{}\"", escape(v)))
                .collect();
            if labels.is_empty() {
                let _ = writeln!(out, "{name} {}", go_float(g.value));
            } else {
                let _ = writeln!(out, "{name}{{{}}} {}", labels.join(","), go_float(g.value));
            }
            last = Some(name);
        }
        out
    }
}

/// A label value escaped as the exposition format says: `\`, `"` and a
/// line feed.
fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}

/// `v` as Go's `strconv.FormatFloat(v, 'g', -1, 64)` writes it, which the
/// Go Prometheus client uses: the shortest digits that read back, with an
/// exponent (`e+06`, `e-05`) when it is below -4 or at least 6 (public Go
/// docs, <https://pkg.go.dev/strconv#FormatFloat>); `NaN`, `+Inf`, `-Inf`.
fn go_float(v: f64) -> String {
    if v.is_nan() {
        return "NaN".into();
    }
    if v.is_infinite() {
        return if v > 0.0 { "+Inf" } else { "-Inf" }.into();
    }
    if v == 0.0 {
        return "0".into();
    }
    let scientific = format!("{v:e}");
    let (mantissa, exponent) = scientific.split_once('e').unwrap_or((&scientific, "0"));
    let exponent: i32 = exponent.parse().unwrap_or(0);
    if (-4..6).contains(&exponent) {
        return format!("{v}");
    }
    let sign = if exponent < 0 { '-' } else { '+' };
    format!("{mantissa}e{sign}{:02}", exponent.unsigned_abs())
}

/// The start of the 10-second interval `t` falls in.
#[must_use]
pub fn interval_start(t: jiff::Timestamp) -> jiff::Timestamp {
    let seconds = t.as_second();
    let start = seconds - seconds.rem_euclid(INTERVAL_SECONDS);
    jiff::Timestamp::from_second(start).unwrap_or(t)
}

/// `t` as Go's `time.Time.String` writes a UTC time with whole seconds:
/// `2026-12-16 09:36:30 +0000 UTC`.
#[must_use]
pub fn go_time_string(t: jiff::Timestamp) -> String {
    t.strftime("%Y-%m-%d %H:%M:%S +0000 UTC").to_string()
}
