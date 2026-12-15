//! Bodies read as Go's `json.Decoder` reads them (jobs HTTP API plan Q88;
//! the texts observed against the 2.0.7 reference).

#![allow(clippy::unwrap_used)] // test-only

use ronin_http::gojson::{Node, decode};

fn s(text: &str) -> Node {
    Node::String(text.to_owned())
}

// req: VAR-001 (values, escapes and the first value only)
#[test]
fn bodies_decode_as_go_reads_them() {
    assert_eq!(decode(b" null x").unwrap(), Node::Null);
    assert_eq!(decode(b"[]").unwrap(), Node::Array(vec![]));
    assert_eq!(
        decode(br#"[{}, {"a": {}}, [], 1]"#).unwrap(),
        Node::Array(vec![
            Node::Object(vec![]),
            Node::Object(vec![("a".into(), Node::Object(vec![]))]),
            Node::Array(vec![]),
            Node::Number("1".into()),
        ])
    );
    assert_eq!(
        decode(br#"[true, false, -0.5e+2, 1E-3, {"a": [1]}]"#).unwrap(),
        Node::Array(vec![
            Node::Bool(true),
            Node::Bool(false),
            Node::Number("-0.5e+2".into()),
            Node::Number("1E-3".into()),
            Node::Object(vec![(
                "a".into(),
                Node::Array(vec![Node::Number("1".into())])
            )]),
        ])
    );
    assert_eq!(
        decode(r#""\" \\ \/ \b \f \n \r \t A 😀 \ud800 ä""#.as_bytes()).unwrap(),
        s("\" \\ / \u{8} \u{c} \n \r \t A 😀 \u{fffd} ä")
    );
    assert_eq!(decode(b"\"a\xffb\"").unwrap(), s("a\u{fffd}b"));
    assert_eq!(
        decode(br#"{"a": 1, "a": 2}"#).unwrap(),
        Node::Object(vec![
            ("a".into(), Node::Number("1".into())),
            ("a".into(), Node::Number("2".into())),
        ])
    );
}

// req: VAR-001 (each JSON kind as Go names it in a type error)
#[test]
fn kinds_as_go_names_them() {
    for (body, kind) in [
        ("null", "null"),
        ("true", "bool"),
        ("1", "number"),
        ("\"x\"", "string"),
        ("[]", "array"),
        ("{}", "object"),
    ] {
        assert_eq!(decode(body.as_bytes()).unwrap().kind(), kind, "{body}");
    }
}

// req: VAR-001 (characters quoted as Go's scanner quotes them)
#[test]
fn characters_are_quoted_as_go_quotes_them() {
    for (body, want) in [
        (
            "'",
            r"invalid character '\'' looking for beginning of value",
        ),
        ("\"", "unexpected EOF"),
        (
            "\\",
            r"invalid character '\\' looking for beginning of value",
        ),
        (
            "\u{7}",
            r"invalid character '\a' looking for beginning of value",
        ),
        (
            "\u{8}",
            r"invalid character '\b' looking for beginning of value",
        ),
        (
            "\u{c}",
            r"invalid character '\f' looking for beginning of value",
        ),
        (
            "\u{b}",
            r"invalid character '\v' looking for beginning of value",
        ),
        (
            "\u{7f}",
            r"invalid character '\x7f' looking for beginning of value",
        ),
        ("[1\n2]", "invalid character '2' after array element"),
        (
            "nul l",
            "invalid character ' ' in literal null (expecting 'l')",
        ),
        ("\"\n\"", r"invalid character '\n' in string literal"),
        ("\"\r\"", r"invalid character '\r' in string literal"),
        ("\"\t\"", r"invalid character '\t' in string literal"),
        (
            "{\"a\":1,}",
            "invalid character '}' looking for beginning of object key string",
        ),
        ("{\"a\"\"", "invalid character '\"' after object key"),
        ("-", "unexpected EOF"),
        ("1.", "unexpected EOF"),
        ("1e", "unexpected EOF"),
        ("1e+", "unexpected EOF"),
        ("\"\\u12", "unexpected EOF"),
        ("\"\\", "unexpected EOF"),
    ] {
        assert_eq!(decode(body.as_bytes()).unwrap_err(), want, "{body:?}");
    }
}

// req: VAR-001 (a body nested deeper than the limit is refused, not a
// crash of the agent; final review of H14)
#[test]
fn deep_nesting_is_refused() {
    use ronin_http::gojson::{ERR_DEPTH, MAX_DEPTH};
    let at_limit = format!("{}{}", "[".repeat(MAX_DEPTH), "]".repeat(MAX_DEPTH));
    assert!(decode(at_limit.as_bytes()).is_ok());
    let over = "[".repeat(MAX_DEPTH + 1);
    assert_eq!(decode(over.as_bytes()).unwrap_err(), ERR_DEPTH);
    let objects = r#"{"a":"#.repeat(100_000);
    assert_eq!(decode(objects.as_bytes()).unwrap_err(), ERR_DEPTH);
}

// req: SEC-004 (a decoded body never prints its strings through `Debug`;
// H14 minor)
#[test]
fn a_node_debug_hides_strings() {
    let printed = format!("{:?}", decode(br#"{"pass": "hunter2", "n": [1]}"#).unwrap());
    assert!(!printed.contains("hunter2"), "{printed}");
    assert!(printed.contains("pass"), "{printed}");
}

// req: VAR-001, API-009 (field names fold as Go's decoder folds them:
// ASCII case, the long s and the Kelvin sign; H15 minor)
#[test]
fn field_names_fold_as_go_folds_them() {
    use ronin_http::gojson::fold_eq;
    assert!(fold_eq("schedulerALGORITHM", "SchedulerAlgorithm"));
    let long_s = format!("{}{}", '\u{17f}', &"SchedulerAlgorithm"[1..]);
    assert!(fold_eq(&long_s, "SchedulerAlgorithm"));
    assert!(fold_eq("\u{212a}ey", "Key"));
    assert!(!fold_eq("Items2", "Items"));
    assert!(!fold_eq("ítems", "Items"));
}
