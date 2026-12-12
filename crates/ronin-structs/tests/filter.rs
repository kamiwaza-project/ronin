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

mod evaluation {
    use super::*;
    use proptest::prelude::*;
    use serde_json::{Value, json};

    fn item() -> Value {
        json!({
            "Name": "web",
            "Priority": 50,
            "Stop": false,
            "Meta": {"team": "a"},
            "Tags": ["x", "y"],
            "Gone": null,
            "EmptyS": "",
            "EmptyL": [],
            "EmptyM": {},
            "Ratio": 0.5
        })
    }

    fn eval(src: &str) -> Result<bool, FilterError> {
        parse(src)
            .unwrap_or_else(|e| panic!("{src}: {e}"))
            .matches(&item())
    }

    fn check(holds: &[&str], fails: &[&str], errors: &[&str]) {
        for src in holds {
            assert_eq!(eval(src), Ok(true), "{src}");
        }
        for src in fails {
            assert_eq!(eval(src), Ok(false), "{src}");
        }
        for src in errors {
            assert!(
                matches!(eval(src), Err(FilterError::Eval { .. })),
                "{src}: {:?}",
                eval(src)
            );
        }
    }

    // req: API-005 (== and != by the field's type; no value is not equal)
    #[test]
    fn equality_by_type() {
        check(
            &[
                "Name == \"web\"",
                "Name == web",
                "Priority == 50",
                "Ratio == 0.5",
                "Stop == false",
                "Meta.team == a",
                "Meta[\"team\"] == \"a\"",
                "Gone != x",
                "Missing != x",
                "Meta.other != x",
                "Name != api",
                "Priority != 51",
            ],
            &[
                "Missing == x",
                "Name == api",
                "Priority == 51",
                "Stop == true",
                "Name.x == y",
            ],
            &[
                "Priority == fifty",
                "Stop == maybe",
                "Tags == x",
                "Meta == a",
                "Tags != x",
            ],
        );
    }

    // req: API-005 (emptiness)
    #[test]
    fn emptiness() {
        check(
            &[
                "Gone is empty",
                "Missing is empty",
                "EmptyS is empty",
                "EmptyL is empty",
                "EmptyM is empty",
                "Name is not empty",
                "Priority is not empty",
                "Stop is not empty",
            ],
            &[
                "Name is empty",
                "Priority is empty",
                "Tags is empty",
                "Meta is empty",
                "Gone is not empty",
            ],
            &[],
        );
    }

    // req: API-005 (in and contains on lists, maps and strings)
    #[test]
    fn membership() {
        check(
            &[
                "x in Tags",
                "\"y\" in Tags",
                "Tags contains y",
                "team in Meta",
                "Meta contains team",
                "Name contains we",
                "we in Name",
                "z not in Tags",
                "Tags not contains z",
                "x not in Missing",
            ],
            &[
                "z in Tags",
                "x in Missing",
                "other in Meta",
                "Name contains api",
                "x not in Tags",
            ],
            &["x in Priority", "Stop contains x", "5 not in Priority"],
        );
    }

    // req: API-005 (regular expressions search strings)
    #[test]
    fn regex_search() {
        check(
            &[
                "Name matches \"^w\"",
                "Name matches e",
                "Name not matches \"^a\"",
                "Missing not matches \".\"",
            ],
            &[
                "Missing matches \".\"",
                "Name matches \"^e\"",
                "Name not matches \"b$\"",
            ],
            &["Priority matches \"5\"", "Tags not matches x"],
        );
    }

    // req: API-005 (negations invert; an error stays an error; and/or
    // combine)
    #[test]
    fn negations_and_combinations() {
        check(
            &[
                "not Name == api",
                "Name == web and Priority == 50",
                "Name == api or Priority == 50",
                "not (Name == api or Stop == true)",
            ],
            &[
                "not Name == web",
                "Name == web and Priority == 51",
                "Name == api or Priority == 51",
            ],
            &[
                "not Priority == fifty",
                "Name == web and Priority == fifty",
                "Name == api or Tags == x",
            ],
        );
    }

    // req: API-005 (the recorded filter keeps the recorded items)
    #[test]
    fn the_recorded_filter() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../fixtures/api/recorded/evaluations.json"
        );
        let recorded: Value =
            serde_json::from_str(&std::fs::read_to_string(path).unwrap()).unwrap();
        let step = |name: &str| {
            recorded["steps"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["name"] == name)
                .unwrap()["response"]["body"]
                .clone()
        };
        let filter = parse("TriggeredBy == \"job-register\"").unwrap();
        let kept: Vec<Value> = step("list")
            .as_array()
            .unwrap()
            .iter()
            .filter(|e| filter.matches(e).unwrap())
            .cloned()
            .collect();
        assert_eq!(Value::Array(kept), step("list-filtered"));
        let none = parse("TriggeredBy == \"node-update\"").unwrap();
        assert!(
            step("list")
                .as_array()
                .unwrap()
                .iter()
                .all(|e| !none.matches(e).unwrap())
        );
    }

    const ATOMS: [&str; 6] = [
        "Name == web",
        "Name == api",
        "x in Tags",
        "Missing is empty",
        "Priority == fifty",
        "Meta.team != a",
    ];

    fn tree() -> impl Strategy<Value = String> {
        let leaf = (0..ATOMS.len()).prop_map(|i| ATOMS[i].to_owned());
        leaf.prop_recursive(4, 24, 2, |inner| {
            prop_oneof![
                inner.clone().prop_map(|e| format!("not ({e})")),
                (inner.clone(), inner.clone()).prop_map(|(a, b)| format!("({a}) and ({b})")),
                (inner.clone(), inner).prop_map(|(a, b)| format!("({a}) or ({b})")),
            ]
        })
    }

    proptest! {
        // req: API-005 (not, and, or follow boolean algebra whenever their
        // sides evaluate)
        #[test]
        fn boolean_algebra(a in tree(), b in tree()) {
            let v = |src: &str| parse(src).unwrap().matches(&item());
            if let Ok(x) = v(&a) {
                prop_assert_eq!(v(&format!("not ({a})")), Ok(!x));
                if let Ok(y) = v(&b) {
                    prop_assert_eq!(v(&format!("({a}) and ({b})")), Ok(x && y));
                    prop_assert_eq!(v(&format!("({a}) or ({b})")), Ok(x || y));
                }
            }
        }
    }
}
