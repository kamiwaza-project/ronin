//! The autopilot configuration's JSON and Go's signed durations (jobs HTTP
//! API plan H16, Q104; recorded scenario `raft.toml`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_structs::autopilot::AutopilotConfig;
use ronin_structs::duration::{format_go_signed, parse_go_signed};
use serde_json::json;

const SECOND: i64 = 1_000_000_000;

// req: API-002 (the fresh configuration serializes as recorded: Go
// duration strings, the observed field order; plan Q104)
#[test]
fn autopilot_json_as_recorded() {
    let fresh = AutopilotConfig {
        create_index: 4,
        modify_index: 4,
        ..AutopilotConfig::default()
    };
    // The body the 2.0.7 dev agent answers, byte for byte (observed with
    // `curl`, key order included).
    assert_eq!(
        serde_json::to_string(&fresh).unwrap(),
        r#"{"LastContactThreshold":"200ms","ServerStabilizationTime":"10s","CleanupDeadServers":true,"MaxTrailingLogs":250,"MinQuorum":0,"EnableRedundancyZones":false,"DisableUpgradeMigration":false,"EnableCustomUpgrades":false,"CreateIndex":4,"ModifyIndex":4}"#
    );
    let longer = AutopilotConfig {
        last_contact_threshold: -5 * SECOND,
        server_stabilization_time: 90 * 60 * SECOND,
        ..AutopilotConfig::default()
    };
    let v = serde_json::to_value(longer).unwrap();
    assert_eq!(v["LastContactThreshold"], json!("-5s"));
    assert_eq!(v["ServerStabilizationTime"], json!("1h30m0s"));
}

// req: API-003 (Go's signed durations and the recorded error texts:
// `time: invalid duration "x"`, `time: missing unit in duration "300"`;
// plan Q104)
#[test]
fn go_durations_signed() {
    assert_eq!(parse_go_signed("-5s"), Ok(-5 * SECOND));
    assert_eq!(parse_go_signed("1.5h"), Ok(5400 * SECOND));
    assert_eq!(parse_go_signed("+10s"), Ok(10 * SECOND));
    assert_eq!(parse_go_signed("0"), Ok(0));
    assert_eq!(parse_go_signed("-0"), Ok(0));
    assert_eq!(
        parse_go_signed("x").unwrap_err(),
        r#"time: invalid duration "x""#
    );
    assert_eq!(
        parse_go_signed("300").unwrap_err(),
        r#"time: missing unit in duration "300""#
    );
    assert_eq!(
        parse_go_signed("").unwrap_err(),
        r#"time: invalid duration """#
    );
    assert_eq!(
        parse_go_signed("-").unwrap_err(),
        r#"time: invalid duration "-""#
    );
    // Observed against 2.0.7 with `curl` on 2026-12-16.
    assert_eq!(
        parse_go_signed("9999999999h").unwrap_err(),
        r#"time: invalid duration "9999999999h""#
    );
    assert_eq!(
        parse_go_signed("5x").unwrap_err(),
        r#"time: unknown unit "x" in duration "5x""#
    );
    assert_eq!(
        parse_go_signed(".s").unwrap_err(),
        r#"time: invalid duration ".s""#
    );
    assert_eq!(
        parse_go_signed("1.2.3s").unwrap_err(),
        r#"time: missing unit in duration "1.2.3s""#
    );
    assert_eq!(parse_go_signed("1h30m.5s"), Ok(5400 * SECOND + SECOND / 2));
    // Every unit; fractions finer than a nanosecond are cut.
    assert_eq!(parse_go_signed("1ns1us1\u{b5}s1\u{3bc}s1ms"), Ok(1_003_001));
    assert_eq!(parse_go_signed("1.0000000009s"), Ok(SECOND));
    // Below zero the range is one larger.
    assert_eq!(parse_go_signed("-2562047h47m16.854775808s"), Ok(i64::MIN));
    assert_eq!(
        parse_go_signed("-2562047h47m16.854775809s").unwrap_err(),
        r#"time: invalid duration "-2562047h47m16.854775809s""#
    );
    assert_eq!(
        parse_go_signed("2562047h47m16.854775808s").unwrap_err(),
        r#"time: invalid duration "2562047h47m16.854775808s""#
    );
    assert_eq!(format_go_signed(-5 * SECOND), "-5s");
    assert_eq!(format_go_signed(0), "0s");
    assert_eq!(format_go_signed(200_000_000), "200ms");
    assert_eq!(format_go_signed(i64::MIN), "-2562047h47m16.854775808s");
}
