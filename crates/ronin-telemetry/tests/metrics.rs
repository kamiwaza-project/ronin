//! The metrics model and its JSON and Prometheus forms (API-009; recorded
//! scenario `metrics.toml`; jobs HTTP API plan H17, Q108, Q109).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::collections::BTreeMap;

use ronin_telemetry::metrics::{
    Gauge, PROMETHEUS_CONTENT_TYPE, Summary, go_time_string, interval_start,
};

fn gauge(name: &str, value: f64) -> Gauge {
    Gauge {
        name: name.into(),
        labels: BTreeMap::from([("host".to_owned(), "nomad-reference".to_owned())]),
        value,
    }
}

fn summary(gauges: Vec<Gauge>) -> Summary {
    Summary {
        timestamp: "2026-12-16T09:36:37.5Z".parse().unwrap(),
        gauges,
    }
}

// req: API-009 (the JSON form as recorded: the keys in order, gauges
// sorted by name with float values, the empty lists, the interval start in
// Go's time.String form; plan Q108)
#[test]
fn json_as_recorded() {
    let s = summary(vec![
        gauge("nomad.raft.peers", 1.0),
        gauge("nomad.nomad.broker.total_ready", 0.0),
    ]);
    assert_eq!(
        serde_json::to_string(&s.to_json()).unwrap(),
        concat!(
            r#"{"Counters":[],"Gauges":["#,
            r#"{"Labels":{"host":"nomad-reference"},"Name":"nomad.nomad.broker.total_ready","Value":0.0},"#,
            r#"{"Labels":{"host":"nomad-reference"},"Name":"nomad.raft.peers","Value":1.0}],"#,
            r#""Points":[],"PrecisionGauges":[],"Samples":[],"Timestamp":"2026-12-16 09:36:30 +0000 UTC"}"#
        )
    );
}

// req: API-009 (go-metrics reports the 10-second interval a reading falls
// in, in Go's time.String form, in UTC; plan Q108)
#[test]
fn go_time_string_and_interval() {
    let t: jiff::Timestamp = "2026-12-16T09:36:37Z".parse().unwrap();
    assert_eq!(
        go_time_string(interval_start(t)),
        "2026-12-16 09:36:30 +0000 UTC"
    );
    let edge: jiff::Timestamp = "2026-12-16T09:36:59.999999999Z".parse().unwrap();
    assert_eq!(
        go_time_string(interval_start(edge)),
        "2026-12-16 09:36:50 +0000 UTC"
    );
    let exact: jiff::Timestamp = "2026-12-16T09:37:00Z".parse().unwrap();
    assert_eq!(interval_start(exact), exact);
    let before_epoch: jiff::Timestamp = "1969-12-31T23:59:55Z".parse().unwrap();
    assert_eq!(
        go_time_string(interval_start(before_epoch)),
        "1969-12-31 23:59:50 +0000 UTC"
    );
}

// req: API-009 (the Prometheus form as recorded: content type, HELP and
// TYPE lines, families sorted by name, Go's shortest %g values, escaped
// label values; plan Q109)
#[test]
fn prometheus_as_recorded() {
    assert_eq!(
        PROMETHEUS_CONTENT_TYPE,
        "text/plain; version=0.0.4; charset=utf-8; escaping=underscores"
    );
    let s = summary(vec![
        gauge("nomad.raft.peers", 1.0),
        gauge("nomad.nomad.broker.total_ready", 0.0),
    ]);
    assert_eq!(
        s.to_prometheus(),
        "# HELP nomad_nomad_broker_total_ready nomad_nomad_broker_total_ready\n\
         # TYPE nomad_nomad_broker_total_ready gauge\n\
         nomad_nomad_broker_total_ready{host=\"nomad-reference\"} 0\n\
         # HELP nomad_raft_peers nomad_raft_peers\n\
         # TYPE nomad_raft_peers gauge\n\
         nomad_raft_peers{host=\"nomad-reference\"} 1\n"
    );
    let value = |v: f64| {
        let text = summary(vec![gauge("g", v)]).to_prometheus();
        text.lines()
            .last()
            .unwrap()
            .rsplit_once(' ')
            .unwrap()
            .1
            .to_owned()
    };
    assert_eq!(value(250.0), "250");
    assert_eq!(value(0.5), "0.5");
    assert_eq!(value(-1.0), "-1");
    assert_eq!(value(123_456.0), "123456");
    assert_eq!(value(1_234_567.0), "1.234567e+06");
    assert_eq!(value(1e21), "1e+21");
    assert_eq!(value(0.000_01), "1e-05");
    assert_eq!(value(0.000_123), "0.000123");
    assert_eq!(value(f64::NAN), "NaN");
    assert_eq!(value(f64::INFINITY), "+Inf");
    assert_eq!(value(f64::NEG_INFINITY), "-Inf");
    let odd = Summary {
        gauges: vec![Gauge {
            name: "g".into(),
            labels: BTreeMap::from([("host".to_owned(), "a\"b\\c\nd".to_owned())]),
            value: 0.0,
        }],
        ..summary(Vec::new())
    };
    assert!(
        odd.to_prometheus()
            .contains("g{host=\"a\\\"b\\\\c\\nd\"} 0\n"),
        "{}",
        odd.to_prometheus()
    );
    assert_eq!(summary(Vec::new()).to_prometheus(), "");
}

// req: API-009 (one family per name whatever its label sets; a gauge
// without labels has none; plan Q109)
#[test]
fn families_group_their_label_sets() {
    let mut a = gauge("nomad.x", 1.0);
    a.labels.insert("zone".into(), "b".into());
    let b = gauge("nomad.x", 2.0);
    let bare = Gauge {
        name: "nomad.y".into(),
        labels: BTreeMap::new(),
        value: 3.0,
    };
    let text = summary(vec![a, b, bare]).to_prometheus();
    assert_eq!(text.matches("# TYPE nomad_x gauge").count(), 1, "{text}");
    assert!(
        text.contains("nomad_x{host=\"nomad-reference\"} 2\n"),
        "{text}"
    );
    assert!(
        text.contains("nomad_x{host=\"nomad-reference\",zone=\"b\"} 1\n"),
        "{text}"
    );
    assert!(text.ends_with("nomad_y 3\n"), "{text}");
}
