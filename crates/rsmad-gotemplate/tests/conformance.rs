//! Differential conformance against Go's `text/template` (spec 06 §7).
//!
//! Every case in `fixtures/gotemplate/cases` is rendered here and compared
//! with the output and error text Go produced (`fixtures/gotemplate/golden.json`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)] // test-only crate

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use rsmad_gotemplate::{MissingKey, Template, TemplateError, Value, to_value};
use serde::{Deserialize, Serialize};

fn fixtures() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../../fixtures/gotemplate")
}

#[derive(Deserialize)]
struct CaseFile {
    case: Vec<Case>,
}

#[derive(Deserialize)]
struct Case {
    name: String,
    template: String,
    data: Option<String>,
    fixture: Option<String>,
    missingkey: Option<String>,
    delims: Option<Vec<String>>,
    #[serde(default)]
    funcs: bool,
}

#[derive(Deserialize)]
struct Golden {
    output: String,
    error: Option<String>,
}

#[derive(Deserialize)]
struct Deviations {
    #[serde(default)]
    deviation: Vec<Deviation>,
}

#[derive(Deserialize)]
struct Deviation {
    case: String,
    reason: String,
}

// Struct fixtures, mirroring the Go harness (devenv/gotemplate-harness/main.go).
#[derive(Serialize)]
#[serde(rename = "main.Task")]
struct Task {
    #[serde(rename = "Name")]
    name: String,
    #[serde(rename = "Driver")]
    driver: String,
    #[serde(rename = "CPU")]
    cpu: i64,
    #[serde(rename = "Memory")]
    memory: u64,
    // A nil Go map prints and measures like an empty one.
    #[serde(rename = "Env")]
    env: BTreeMap<String, String>,
}

#[derive(Serialize)]
#[serde(rename = "main.Job")]
struct Job {
    #[serde(rename = "ID")]
    id: String,
    #[serde(rename = "Priority")]
    priority: i64,
    #[serde(rename = "Weight")]
    weight: f64,
    #[serde(rename = "Stop")]
    stop: bool,
    #[serde(rename = "Tasks")]
    tasks: Vec<Task>,
    #[serde(rename = "Meta")]
    meta: BTreeMap<String, String>,
    #[serde(rename = "Parent")]
    parent: Option<Box<Job>>,
    #[serde(rename = "Tags")]
    tags: Vec<String>,
}

fn task(name: &str, driver: &str, cpu: i64, memory: u64, env: Option<&[(&str, &str)]>) -> Task {
    Task {
        name: name.into(),
        driver: driver.into(),
        cpu,
        memory,
        env: env
            .unwrap_or_default()
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect(),
    }
}

fn fixture(name: &str) -> Value {
    match name {
        "job" => to_value(&Job {
            id: "web".into(),
            priority: 50,
            weight: 1.5,
            stop: false,
            tasks: vec![
                task(
                    "server",
                    "docker",
                    500,
                    256,
                    Some(&[("PORT", "8080"), ("MODE", "prod")]),
                ),
                task("sidecar", "exec", 100, 64, None),
            ],
            meta: [("team", "core"), ("env", "prod")]
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
            parent: None,
            tags: vec!["a".into(), "b".into()],
        })
        .unwrap(),
        "task" => to_value(&task("server", "docker", 500, 256, None)).unwrap(),
        "ints" => {
            let mut m = BTreeMap::new();
            m.insert("I8".into(), Value::Int(-8));
            m.insert("U8".into(), Value::Uint(8));
            m.insert("I64".into(), Value::Int(-64));
            m.insert("U64".into(), Value::Uint(1 << 63));
            m.insert("F32".into(), Value::Float(1.25));
            Value::Map(Arc::new(m))
        }
        other => panic!("unknown fixture {other}"),
    }
}

fn template(case: &Case, name: &str) -> Template {
    let mut t = Template::new(name);
    if let Some([l, r]) = case.delims.as_deref() {
        t = t.delims(l, r);
    }
    t = match case.missingkey.as_deref() {
        Some("zero") => t.missing_key(MissingKey::ZeroValue),
        Some("error") => t.missing_key(MissingKey::Error),
        _ => t,
    };
    if case.funcs {
        t = t
            .func("upper", |a: &[Value]| {
                Ok(Value::String(
                    a.first()
                        .map(ToString::to_string)
                        .unwrap_or_default()
                        .to_uppercase()
                        .into(),
                ))
            })
            .func("join", |a: &[Value]| {
                let sep = a.get(1).map(ToString::to_string).unwrap_or_default();
                let items: Vec<String> = match a.first() {
                    Some(Value::List(l)) => l.iter().map(ToString::to_string).collect(),
                    _ => vec![],
                };
                Ok(Value::String(items.join(&sep).into()))
            })
            .func("add", |a: &[Value]| match (a.first(), a.get(1)) {
                (Some(Value::Int(x)), Some(Value::Int(y))) => Ok(Value::Int(x + y)),
                _ => Err(TemplateError::Exec("add: want two ints".into())),
            })
            .func("fail", |_: &[Value]| {
                Err(TemplateError::Exec("custom failure".into()))
            });
    }
    t
}

/// Renders a case; returns (output, error text).
fn render(case: &Case, name: &str) -> (String, Option<String>) {
    let data = match (&case.fixture, &case.data) {
        (Some(f), _) => fixture(f),
        (None, Some(json)) => {
            to_value(&serde_json::from_str::<serde_json::Value>(json).unwrap()).unwrap()
        }
        (None, None) => Value::Nil,
    };
    let parsed = match template(case, name).parse(&case.template) {
        Ok(t) => t,
        Err(e) => return (String::new(), Some(e.to_string())),
    };
    let mut out = String::new();
    match parsed.execute_fmt(&mut out, &data) {
        Ok(()) => (out, None),
        Err(e) => (out, Some(e.to_string())),
    }
}

// req: TPL-001, CLI-003
#[test]
fn matches_go_text_template() {
    let golden: BTreeMap<String, Golden> =
        serde_json::from_str(&std::fs::read_to_string(fixtures().join("golden.json")).unwrap())
            .unwrap();
    let deviations: Deviations =
        toml::from_str(&std::fs::read_to_string(fixtures().join("deviations.toml")).unwrap())
            .unwrap();
    let mut known: BTreeMap<String, String> = deviations
        .deviation
        .into_iter()
        .map(|d| (d.case, d.reason))
        .collect();
    assert!(
        known.values().all(|r| !r.trim().is_empty()),
        "every deviation needs a reason"
    );

    let mut files: Vec<PathBuf> = std::fs::read_dir(fixtures().join("cases"))
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    files.sort();
    let (mut total, mut failures) = (0, Vec::new());
    for file in files {
        let stem = file.file_stem().unwrap().to_string_lossy().into_owned();
        let cases: CaseFile = toml::from_str(&std::fs::read_to_string(&file).unwrap()).unwrap();
        for case in cases.case {
            total += 1;
            let name = format!("{stem}/{}", case.name);
            let want = golden.get(&name).unwrap_or_else(|| {
                panic!("no golden for {name}; run cargo xtask gotemplate-golden")
            });
            let (output, error) = render(&case, &name);
            let matches = output == want.output && error == want.error;
            match (matches, known.remove(&name)) {
                (true, None) | (false, Some(_)) => {}
                (true, Some(_)) => failures.push(format!(
                    "{name}: listed in deviations.toml but now matches Go; remove it"
                )),
                (false, None) => failures.push(format!(
                    "{name}\n    go:    {:?} {:?}\n    rsmad: {:?} {:?}",
                    want.output, want.error, output, error
                )),
            }
        }
    }
    failures.extend(
        known
            .keys()
            .map(|k| format!("{k}: listed in deviations.toml but no such case")),
    );
    assert!(
        failures.is_empty(),
        "{} of {total} cases differ from Go:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
