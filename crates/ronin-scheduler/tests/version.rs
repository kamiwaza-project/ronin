//! `version` and `semver` constraints (public `constraint` block docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use std::cmp::Ordering;

use proptest::prelude::*;
use ronin_scheduler::version::VersionReq;

fn version(req: &str, v: &str) -> bool {
    VersionReq::parse_version(req).unwrap().matches(v)
}

fn semver(req: &str, v: &str) -> bool {
    VersionReq::parse_semver(req).unwrap().matches(v)
}

// req: SCH-002 (constraint operators: version)
#[test]
fn version_accepts_documented_examples() {
    assert!(version(">= 0.1.0, < 0.2", "0.1.5"));
    assert!(!version(">= 0.1.0, < 0.2", "0.2.0"));
    assert!(!version(">= 0.1.0, < 0.2", "0.0.9"));
    assert!(version("> 5.15", "5.15.1"));
    assert!(!version("> 5.15", "5.15.0"));
    assert!(version("5.15", "5.15.0"));
    assert!(version("!= 1.0", "1.1"));
    assert!(version(">=1.2", "v1.10"));
}

// req: SCH-002 (constraint operators: version)
#[test]
fn pessimistic_operator_bounds() {
    assert!(version("~> 1.2", "1.9"));
    assert!(version("~> 1.2", "1.2"));
    assert!(!version("~> 1.2", "2.0"));
    assert!(!version("~> 1.2", "1.1"));
    assert!(version("~> 1.2.3", "1.2.9"));
    assert!(!version("~> 1.2.3", "1.3.0"));
    assert!(version("~> 1", "1.9"));
    assert!(!version("~> 1", "2.0"));
}

// req: SCH-002 (constraint operators: version and semver)
#[test]
fn version_rejects_prereleases_semver_accepts_them() {
    assert!(!version(">= 1.0", "1.6.0-beta"));
    assert!(version(">= 1.6.0-alpha", "1.6.0-beta"));
    assert!(semver(">= 1.0.0", "1.6.0-beta"));
    assert!(!semver(">= 1.6.0", "1.6.0-beta"));
}

// req: SCH-002 (constraint operators: semver)
#[test]
fn semver_rejects_pessimistic_and_non_semver() {
    assert!(VersionReq::parse_semver("~> 1.0.0").is_none());
    assert!(VersionReq::parse_semver(">= 1.0").is_none());
    assert!(!semver(">= 1.0.0", "5.15"));
    assert!(semver("< 2.0.0, != 1.5.0", "1.4.9"));
}

// req: SCH-002 (constraint operators: version and semver)
#[test]
fn garbage_parses_to_none_and_never_matches() {
    for req in ["", ">=", "> a.b", "1.2,", ">> 1", "~>", "1..2"] {
        assert!(VersionReq::parse_version(req).is_none(), "{req:?}");
    }
    assert!(!version(">= 1.0", "not-a-version"));
    assert!(!version(">= 1.0", ""));
}

fn cmp(a: [u64; 3], b: [u64; 3]) -> Ordering {
    a.cmp(&b)
}

proptest! {
    // req: SCH-002 (constraint operators: version and semver)
    #[test]
    fn clauses_agree_with_component_comparison(
        a in proptest::array::uniform3(0u64..4),
        b in proptest::array::uniform3(0u64..4),
    ) {
        let (va, vb) = (format!("{}.{}.{}", a[0], a[1], a[2]), format!("{}.{}.{}", b[0], b[1], b[2]));
        let o = cmp(a, b);
        for (op, want) in [
            ("=", o.is_eq()), ("!=", o.is_ne()), (">", o.is_gt()),
            (">=", o.is_ge()), ("<", o.is_lt()), ("<=", o.is_le()),
        ] {
            let req = format!("{op} {vb}");
            prop_assert_eq!(version(&req, &va), want, "version {} {}", va, req);
            prop_assert_eq!(semver(&req, &va), want, "semver {} {}", va, req);
        }
    }
}

// req: SCH-002 (constraint operators: version)
#[test]
fn a_release_is_above_its_prereleases() {
    assert!(version(">= 1.0.0-beta", "1.0.0"));
    assert!(!version("< 1.0.0-beta", "1.0.0"));
}
