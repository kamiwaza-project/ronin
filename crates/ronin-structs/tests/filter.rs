//! Filter expressions (API-005; go-bexpr README and the Nomad "Filtering"
//! docs; jobs HTTP API plan Q32, Q33).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)] // test-only

use ronin_structs::filter::{Expr, FilterError, Op, parse};

fn m(selector: &[&str], op: Op, value: Option<&str>) -> Expr {
    Expr::Match {
        selector: selector.iter().map(|s| (*s).to_owned()).collect(),
        op,
        value: value.map(str::to_owned),
    }
}

fn expr(src: &str) -> Expr {
    parse(src)
        .unwrap_or_else(|e| panic!("{src}: {e}"))
        .expr()
        .clone()
}

// req: API-005 (the ten match forms)
#[test]
fn every_match_form_parses() {
    for (src, want) in [
        ("Name == \"web\"", m(&["Name"], Op::Equal, Some("web"))),
        ("Name != \"web\"", m(&["Name"], Op::NotEqual, Some("web"))),
        ("Meta is empty", m(&["Meta"], Op::IsEmpty, None)),
        ("Meta is not empty", m(&["Meta"], Op::IsNotEmpty, None)),
        ("\"a\" in Tags", m(&["Tags"], Op::In, Some("a"))),
        ("\"a\" not in Tags", m(&["Tags"], Op::NotIn, Some("a"))),
        ("Tags contains \"a\"", m(&["Tags"], Op::Contains, Some("a"))),
        (
            "Tags not contains \"a\"",
            m(&["Tags"], Op::NotContains, Some("a")),
        ),
        ("Name matches \"^w\"", m(&["Name"], Op::Matches, Some("^w"))),
        (
            "Name not matches \"^w\"",
            m(&["Name"], Op::NotMatches, Some("^w")),
        ),
    ] {
        assert_eq!(expr(src), want, "{src}");
    }
}

// req: API-005 (selectors and the three kinds of value)
#[test]
fn selectors_and_values() {
    let team = m(&["Meta", "team"], Op::Equal, Some("x"));
    assert_eq!(expr("Meta[\"team\"] == x"), team);
    assert_eq!(expr("Meta.team == x"), team);
    assert_eq!(
        expr("Meta[\"a b\"].c == x"),
        m(&["Meta", "a b", "c"], Op::Equal, Some("x"))
    );
    assert_eq!(
        expr("x == Meta[\"k\"]"),
        m(&["x"], Op::Equal, Some("Meta[\"k\"]")),
        "a bracketed word as a value keeps its text"
    );
    assert_eq!(
        expr("Name == `raw \"q\"`"),
        m(&["Name"], Op::Equal, Some("raw \"q\""))
    );
    assert_eq!(
        expr(r#"Name == "a\"b\\c""#),
        m(&["Name"], Op::Equal, Some("a\"b\\c"))
    );
    assert_eq!(
        expr("Name == `a\\b`"),
        m(&["Name"], Op::Equal, Some("a\\b")),
        "no escapes in a raw string"
    );
    assert_eq!(
        expr("Priority == 50"),
        m(&["Priority"], Op::Equal, Some("50"))
    );
    assert_eq!(
        expr("  Job_ID2 == true  "),
        m(&["Job_ID2"], Op::Equal, Some("true"))
    );
}

// req: API-005 (not binds tighter than and, and tighter than or)
#[test]
fn precedence_and_grouping() {
    let a = || m(&["a"], Op::Equal, Some("1"));
    let b = || m(&["b"], Op::Equal, Some("2"));
    let c = || m(&["c"], Op::Equal, Some("3"));
    assert_eq!(
        expr("a == 1 or b == 2 and not c == 3"),
        Expr::Or(
            Box::new(a()),
            Box::new(Expr::And(Box::new(b()), Box::new(Expr::Not(Box::new(c())))))
        )
    );
    assert_eq!(
        expr("(a == 1 or b == 2) and c == 3"),
        Expr::And(
            Box::new(Expr::Or(Box::new(a()), Box::new(b()))),
            Box::new(c())
        )
    );
    assert_eq!(
        expr("a == 1 and b == 2 and c == 3"),
        Expr::And(
            Box::new(Expr::And(Box::new(a()), Box::new(b()))),
            Box::new(c())
        )
    );
    assert_eq!(
        expr("not not a == 1"),
        Expr::Not(Box::new(Expr::Not(Box::new(a()))))
    );
}

// req: API-005 (what does not parse)
#[test]
fn malformed_filters_are_parse_errors() {
    for src in [
        "",
        "   ",
        "Name ==",
        "== \"x\"",
        "(Name == \"a\"",
        "Name == \"a\")",
        "Name === \"a\"",
        "Name == \"a\" and",
        "Name matches \"(\"",
        "Name is full",
        "Name is not",
        "\"unterminated",
        "Name == `open",
        "Meta[\"team\" == x",
        "Meta[team] == x",
        "Meta[\"a\"]x == 1",
        "Meta.2x == 1",
        "Name",
        "not",
        "(",
        "== in Tags",
        "Meta[\"open == x",
        "2x.a == 1",
        "Name \"x\"",
        "Name (",
        "Meta[\"a\"",
        "Meta. == x",
        "Name not equals x",
        "x in",
        "Name == \"bad \\q escape\"",
    ] {
        assert!(
            matches!(parse(src), Err(FilterError::Parse { .. })),
            "{src:?} parsed"
        );
    }
    let Err(FilterError::Parse { at, .. }) = parse("Name == \"a\" or") else {
        panic!("parsed");
    };
    assert_eq!(at, 14, "the error points at the end");
    assert!(parse("Name ==").unwrap_err().to_string().contains("at 7"));
}

// req: API-005 (a regular expression used twice is compiled once; errors
// say what and where)
#[test]
fn reused_regexes_and_error_texts() {
    assert!(parse("Name matches \"a\" or Name not matches \"a\"").is_ok());
    let eval = FilterError::Eval {
        selector: "Meta.team".into(),
        message: "not a string".into(),
    };
    assert_eq!(eval.to_string(), "Meta.team: not a string");
}
