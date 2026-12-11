//! The `job plan` diff (SCH-006; scheduler plan Q55–Q60).
//!
//! Two jobs are compared in their wire form (`serde_json`), so field names
//! are wire keys. The docs show the shape only by samples (the recorded
//! `plan-scale-up` fixture, the job API and `job plan` CLI docs); the
//! general rules below are **provisional** until a protocol doc pins them:
//!
//! - a scalar renders as text (strings as is, numbers in decimal, bools as
//!   `true`/`false`); a missing key, `null`, `""`, `[]` and `{}` are
//!   absent and render `""`. A field is `Added`, `Deleted` or `Edited`;
//!   unchanged fields are left out (Q55);
//! - a JSON object is an object named by its key, except `Meta` and `Env`,
//!   whose entries are fields `Meta[k]`; at the level of a job, group or
//!   task a list of scalars is an object with one field per element of the
//!   key's name, compared as sets; inside a nested object it flattens into
//!   fields `key[i]`; a list of objects gives one object per element,
//!   named in the singular, matched by equality (Q56);
//! - fields are sorted by name; objects by name, type, then JSON text;
//!   empty lists are `null` (Q57).

use std::cmp::Ordering;

use rsmad_structs::{DiffType, FieldDiff, ObjectDiff};
use serde_json::{Map, Value};

/// Diff type: only the new side has it.
pub const DIFF_ADDED: &str = "Added";
/// Diff type: only the old side has it.
pub const DIFF_DELETED: &str = "Deleted";
/// Diff type: both sides have it, and it differs.
pub const DIFF_EDITED: &str = "Edited";
/// Diff type: unchanged.
pub const DIFF_NONE: &str = "None";

/// String maps whose entries are fields of their parent (Q56).
const FLAT_MAPS: &[&str] = &["Meta", "Env"];

/// The singular names of lists of objects whose plural is not `…s`.
const SINGULAR: &[(&str, &str)] = &[
    ("Affinities", "Affinity"),
    ("ScalingPolicies", "ScalingPolicy"),
];

/// The fields and objects in which `old` and `new` (JSON objects of a job,
/// group or task; `None` for an absent side) differ, leaving out `skip`.
#[must_use]
pub fn diff_fields(
    old: Option<&Value>,
    new: Option<&Value>,
    skip: &[&str],
) -> (Vec<FieldDiff>, Vec<ObjectDiff>) {
    walk(old, new, skip, true)
}

/// `Edited` when anything differs, otherwise `None`.
#[must_use]
pub fn diff_type(fields: &[FieldDiff], objects: &[ObjectDiff]) -> DiffType {
    if fields.is_empty() && objects.is_empty() {
        DIFF_NONE
    } else {
        DIFF_EDITED
    }
    .to_owned()
}

/// `Added`, `Deleted` or the type of the contents.
fn side_type(old: bool, new: bool, fields: &[FieldDiff], objects: &[ObjectDiff]) -> DiffType {
    match (old, new) {
        (false, true) => DIFF_ADDED.to_owned(),
        (true, false) => DIFF_DELETED.to_owned(),
        _ => diff_type(fields, objects),
    }
}

/// What a value is, for the rules above.
enum Kind<'a> {
    Absent,
    Scalar(String),
    Object(&'a Map<String, Value>),
    Scalars(Vec<String>),
    Objects(&'a [Value]),
}

fn kind(v: Option<&Value>) -> Kind<'_> {
    match v {
        None | Some(Value::Null) => Kind::Absent,
        Some(Value::String(s)) if s.is_empty() => Kind::Absent,
        Some(Value::Object(m)) if m.is_empty() => Kind::Absent,
        Some(Value::Array(a)) if a.is_empty() => Kind::Absent,
        Some(Value::Object(m)) => Kind::Object(m),
        Some(Value::Array(a)) if a.iter().any(Value::is_object) => Kind::Objects(a),
        Some(Value::Array(a)) => Kind::Scalars(a.iter().map(render).collect()),
        Some(v) => Kind::Scalar(render(v)),
    }
}

/// A scalar as text; anything else as compact JSON.
fn render(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn walk(
    old: Option<&Value>,
    new: Option<&Value>,
    skip: &[&str],
    top: bool,
) -> (Vec<FieldDiff>, Vec<ObjectDiff>) {
    let empty = Map::new();
    let (old, new) = (as_map(old, &empty), as_map(new, &empty));
    let mut keys: Vec<&String> = old.keys().chain(new.keys()).collect();
    keys.sort();
    keys.dedup();
    let mut fields = Vec::new();
    let mut objects = Vec::new();
    for key in keys.into_iter().filter(|k| !skip.contains(&k.as_str())) {
        entry(
            key,
            old.get(key),
            new.get(key),
            top,
            &mut fields,
            &mut objects,
        );
    }
    fields.sort_by(|a, b| a.name.cmp(&b.name));
    objects.sort_by(object_order);
    (fields, objects)
}

/// Adds what `key` contributes on both sides.
fn entry(
    key: &str,
    old: Option<&Value>,
    new: Option<&Value>,
    top: bool,
    fields: &mut Vec<FieldDiff>,
    objects: &mut Vec<ObjectDiff>,
) {
    match (kind(old), kind(new)) {
        (Kind::Absent, Kind::Absent) => {}
        (Kind::Scalar(o), Kind::Scalar(n)) => fields.extend(field(key, &o, &n)),
        (Kind::Absent, Kind::Scalar(n)) => fields.extend(field(key, "", &n)),
        (Kind::Scalar(o), Kind::Absent) => fields.extend(field(key, &o, "")),
        (o @ (Kind::Absent | Kind::Object(_)), n @ (Kind::Absent | Kind::Object(_)))
            if FLAT_MAPS.contains(&key) =>
        {
            let empty = Map::new();
            let map = |k: &Kind<'_>| match k {
                Kind::Object(m) => (*m).clone(),
                _ => empty.clone(),
            };
            let (o, n) = (map(&o), map(&n));
            let mut names: Vec<&String> = o.keys().chain(n.keys()).collect();
            names.sort();
            names.dedup();
            for k in names {
                let text = |m: &Map<String, Value>| m.get(k).map(render).unwrap_or_default();
                fields.extend(field(&format!("{key}[{k}]"), &text(&o), &text(&n)));
            }
        }
        (o @ (Kind::Absent | Kind::Object(_)), n @ (Kind::Absent | Kind::Object(_))) => {
            let present = |k: &Kind<'_>, v| matches!(k, Kind::Object(_)).then_some(v).flatten();
            objects.extend(object(key, present(&o, old), present(&n, new)));
        }
        (o @ (Kind::Absent | Kind::Scalars(_)), n @ (Kind::Absent | Kind::Scalars(_))) => {
            let (o, n) = (scalars_of(o), scalars_of(n));
            if top {
                objects.extend(scalar_set(key, &o, &n));
            } else {
                for i in 0..o.len().max(n.len()) {
                    let at = |l: &[String]| l.get(i).cloned().unwrap_or_default();
                    fields.extend(field(&format!("{key}[{i}]"), &at(&o), &at(&n)));
                }
            }
        }
        (o @ (Kind::Absent | Kind::Objects(_)), n @ (Kind::Absent | Kind::Objects(_))) => {
            objects.extend(object_list(&singular(key), objects_of(&o), objects_of(&n)));
        }
        // The kinds differ: the old one goes, the new one comes.
        (_, _) => {
            entry(key, old, None, top, fields, objects);
            entry(key, None, new, top, fields, objects);
        }
    }
}

fn field(name: &str, old: &str, new: &str) -> Option<FieldDiff> {
    let kind = match (old.is_empty(), new.is_empty()) {
        _ if old == new => return None,
        (true, _) => DIFF_ADDED,
        (_, true) => DIFF_DELETED,
        _ => DIFF_EDITED,
    };
    Some(FieldDiff {
        r#type: kind.to_owned(),
        name: name.to_owned(),
        old: old.to_owned(),
        new: new.to_owned(),
        annotations: None,
    })
}

/// The object `name` of `old` and `new`; `None` when unchanged.
fn object(name: &str, old: Option<&Value>, new: Option<&Value>) -> Option<ObjectDiff> {
    let (fields, objects) = walk(old, new, &[], false);
    let r#type = side_type(old.is_some(), new.is_some(), &fields, &objects);
    (r#type != DIFF_NONE).then(|| ObjectDiff {
        r#type,
        name: name.to_owned(),
        fields: non_empty(fields),
        objects: non_empty(objects),
    })
}

fn scalar_set(name: &str, old: &[String], new: &[String]) -> Option<ObjectDiff> {
    let mut fields: Vec<FieldDiff> = new
        .iter()
        .filter(|v| !old.contains(v))
        .filter_map(|v| field(name, "", v))
        .chain(
            old.iter()
                .filter(|v| !new.contains(v))
                .filter_map(|v| field(name, v, "")),
        )
        .collect();
    fields.sort_by(|a, b| (&a.r#type, &a.old, &a.new).cmp(&(&b.r#type, &b.old, &b.new)));
    fields.dedup();
    let r#type = side_type(!old.is_empty(), !new.is_empty(), &fields, &[]);
    (r#type != DIFF_NONE).then(|| ObjectDiff {
        r#type,
        name: name.to_owned(),
        fields: non_empty(fields),
        objects: None,
    })
}

/// One object per element only one side has.
fn object_list(name: &str, old: &[Value], new: &[Value]) -> Vec<ObjectDiff> {
    let mut unmatched: Vec<&Value> = new.iter().collect();
    let mut out = Vec::new();
    for o in old {
        if let Some(i) = unmatched.iter().position(|n| *n == o) {
            unmatched.remove(i);
        } else {
            out.extend(object(name, Some(o), None));
        }
    }
    out.extend(
        unmatched
            .into_iter()
            .filter_map(|n| object(name, None, Some(n))),
    );
    out
}

fn singular(key: &str) -> String {
    SINGULAR
        .iter()
        .find(|(plural, _)| *plural == key)
        .map_or_else(
            || key.strip_suffix('s').unwrap_or(key).to_owned(),
            |(_, one)| (*one).to_owned(),
        )
}

fn object_order(a: &ObjectDiff, b: &ObjectDiff) -> Ordering {
    a.name
        .cmp(&b.name)
        .then(a.r#type.cmp(&b.r#type))
        .then_with(|| {
            let text = |o: &ObjectDiff| serde_json::to_string(o).unwrap_or_default();
            text(a).cmp(&text(b))
        })
}

fn scalars_of(k: Kind<'_>) -> Vec<String> {
    match k {
        Kind::Scalars(l) => l,
        _ => Vec::new(),
    }
}

fn objects_of<'a>(k: &Kind<'a>) -> &'a [Value] {
    match k {
        Kind::Objects(l) => l,
        _ => &[],
    }
}

fn as_map<'a>(v: Option<&'a Value>, empty: &'a Map<String, Value>) -> &'a Map<String, Value> {
    match v {
        Some(Value::Object(m)) => m,
        _ => empty,
    }
}

fn non_empty<T>(v: Vec<T>) -> Option<Vec<T>> {
    (!v.is_empty()).then_some(v)
}
