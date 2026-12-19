//! Boolean query parameters (API-003; jobs HTTP API plan Q131; recorded
//! `backlog` `diffs-*` and `meta-*`; Go's `strconv.ParseBool`,
//! <https://pkg.go.dev/strconv#ParseBool>).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_http::query::go_bool;
use ronin_http::response::ApiError;

// req: API-003 (ParseBool's spellings; an empty value is false)
#[test]
fn go_bool_takes_parse_bools_spellings() {
    for value in ["1", "t", "T", "TRUE", "true", "True"] {
        assert!(go_bool("diffs", value).unwrap(), "{value}");
    }
    for value in ["0", "f", "F", "FALSE", "false", "False", ""] {
        assert!(!go_bool("diffs", value).unwrap(), "{value}");
    }
}

// req: API-003 (anything else is a 500 naming the parameter and the
// value, recorded `diffs-yes`, `meta-yes`)
#[test]
fn go_bool_refuses_other_values() {
    let refused = |name: &str, value: &str| match go_bool(name, value) {
        Err(ApiError::Refused(text)) => text,
        other => panic!("{name}={value}: {other:?}"),
    };
    assert_eq!(
        refused("diffs", "yes"),
        "Failed to parse value of \"diffs\" (yes) as a bool: strconv.ParseBool: parsing \"yes\": invalid syntax"
    );
    assert_eq!(
        refused("meta", "tRuE"),
        "Failed to parse value of \"meta\" (tRuE) as a bool: strconv.ParseBool: parsing \"tRuE\": invalid syntax"
    );
    // ParseBool quotes the value as Go's %q does.
    assert_eq!(
        refused("os", "a\"b"),
        "Failed to parse value of \"os\" (a\"b) as a bool: strconv.ParseBool: parsing \"a\\\"b\": invalid syntax"
    );
    for value in ["yes", "no", "on", "2", " true", "true ", "tr"] {
        refused("diffs", value);
    }
}
