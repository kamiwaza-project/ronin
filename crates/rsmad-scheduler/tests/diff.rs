//! The `job plan` diff (SCH-006; scheduler plan Q55–Q60; recorded fixture
//! `plan-scale-up` in `fixtures/api/recorded/jobs.json`).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::assert_is_empty
)] // test-only

use rsmad_scheduler::diff::{
    DIFF_ADDED, DIFF_DELETED, DIFF_EDITED, DIFF_NONE, diff_fields, diff_type,
};
use rsmad_structs::{FieldDiff, ObjectDiff};
use serde_json::{Value, json};

fn field(kind: &str, name: &str, old: &str, new: &str) -> FieldDiff {
    FieldDiff {
        r#type: kind.into(),
        name: name.into(),
        old: old.into(),
        new: new.into(),
        annotations: None,
    }
}

fn fields_of(old: &Value, new: &Value) -> Vec<FieldDiff> {
    let (fields, objects) = diff_fields(Some(old), Some(new), &[]);
    assert!(objects.is_empty(), "{objects:?}");
    fields
}

// req: SCH-006 (diff values render as text)
#[test]
fn scalars_render_as_text() {
    assert_eq!(
        fields_of(&json!({"Count": 1}), &json!({"Count": 2})),
        [field(DIFF_EDITED, "Count", "1", "2")]
    );
    assert_eq!(
        fields_of(
            &json!({"AllAtOnce": false, "Driver": "docker", "KillTimeout": 1}),
            &json!({"AllAtOnce": true, "Driver": "exec", "KillTimeout": 5_000_000_000_i64})
        ),
        [
            field(DIFF_EDITED, "AllAtOnce", "false", "true"),
            field(DIFF_EDITED, "Driver", "docker", "exec"),
            field(DIFF_EDITED, "KillTimeout", "1", "5000000000"),
        ]
    );
}

// req: SCH-006 (absent, null and empty values are the same)
#[test]
fn absent_and_empty_are_the_same() {
    assert!(fields_of(&json!({"User": ""}), &json!({"User": null})).is_empty());
    assert!(fields_of(&json!({}), &json!({"User": "", "Meta": {}, "Tags": []})).is_empty());
    assert_eq!(
        fields_of(&json!({"Driver": ""}), &json!({"Driver": "docker"})),
        [field(DIFF_ADDED, "Driver", "", "docker")]
    );
    assert_eq!(
        fields_of(&json!({"Driver": "docker"}), &json!({})),
        [field(DIFF_DELETED, "Driver", "docker", "")]
    );
    assert_eq!(
        fields_of(&json!({"Count": 0}), &json!({"Count": 1})),
        [field(DIFF_EDITED, "Count", "0", "1")]
    );
    assert_eq!(
        fields_of(&json!({}), &json!({"Count": 0})),
        [field(DIFF_ADDED, "Count", "", "0")]
    );
}

// req: SCH-006 (unchanged fields are not listed)
#[test]
fn unchanged_fields_are_left_out() {
    let v = json!({"Count": 1, "Name": "g", "Update": {"MaxParallel": 1}, "Datacenters": ["a"]});
    assert_eq!(diff_fields(Some(&v), Some(&v), &[]), (vec![], vec![]));
}

// req: SCH-006 (nested blocks are objects)
#[test]
fn nested_objects_are_objects() {
    let (fields, objects) = diff_fields(
        Some(&json!({"Update": {"MaxParallel": 1, "Stagger": 5}})),
        Some(&json!({"Update": {"MaxParallel": 2, "Stagger": 5}})),
        &[],
    );
    assert!(fields.is_empty());
    assert_eq!(
        objects,
        [ObjectDiff {
            r#type: DIFF_EDITED.into(),
            name: "Update".into(),
            fields: Some(vec![field(DIFF_EDITED, "MaxParallel", "1", "2")]),
            objects: None,
        }]
    );
    let (_, objects) = diff_fields(
        Some(&json!({})),
        Some(&json!({"Resources": {"CPU": 50, "Cores": 0, "NUMA": null, "Inner": {"A": "b"}}})),
        &[],
    );
    assert_eq!(
        objects,
        [ObjectDiff {
            r#type: DIFF_ADDED.into(),
            name: "Resources".into(),
            fields: Some(vec![
                field(DIFF_ADDED, "CPU", "", "50"),
                field(DIFF_ADDED, "Cores", "", "0"),
            ]),
            objects: Some(vec![ObjectDiff {
                r#type: DIFF_ADDED.into(),
                name: "Inner".into(),
                fields: Some(vec![field(DIFF_ADDED, "A", "", "b")]),
                objects: None,
            }]),
        }]
    );
    let (_, objects) = diff_fields(Some(&json!({"Update": {"MaxParallel": 1}})), None, &[]);
    assert_eq!(objects[0].r#type, DIFF_DELETED);
    assert_eq!(
        objects[0].fields,
        Some(vec![field(DIFF_DELETED, "MaxParallel", "1", "")])
    );
}

// req: SCH-006 (string maps flatten into fields)
#[test]
fn string_maps_flatten() {
    assert_eq!(
        fields_of(
            &json!({"Env": null, "Meta": {"a": "1", "b": "2"}}),
            &json!({"Env": {"foo": "bar"}, "Meta": {"a": "1", "b": "3"}})
        ),
        [
            field(DIFF_ADDED, "Env[foo]", "", "bar"),
            field(DIFF_EDITED, "Meta[b]", "2", "3"),
        ]
    );
}

// req: SCH-006 (lists inside a block flatten by index)
#[test]
fn config_arrays_flatten_by_index() {
    let (fields, objects) = diff_fields(
        Some(&json!({"Config": {"command": "/bin/sh", "args": ["-c", "sleep 1"]}})),
        Some(&json!({"Config": {"command": "/bin/sh", "args": ["-c", "sleep 2", "x"]}})),
        &[],
    );
    assert!(fields.is_empty());
    assert_eq!(
        objects,
        [ObjectDiff {
            r#type: DIFF_EDITED.into(),
            name: "Config".into(),
            fields: Some(vec![
                field(DIFF_EDITED, "args[1]", "sleep 1", "sleep 2"),
                field(DIFF_ADDED, "args[2]", "", "x"),
            ]),
            objects: None,
        }]
    );
}

// req: SCH-006 (top-level lists of values compare as sets)
#[test]
fn scalar_lists_are_sets() {
    let (fields, objects) = diff_fields(
        Some(&json!({"Datacenters": ["a", "c"]})),
        Some(&json!({"Datacenters": ["b", "a"]})),
        &[],
    );
    assert!(fields.is_empty());
    assert_eq!(
        objects,
        [ObjectDiff {
            r#type: DIFF_EDITED.into(),
            name: "Datacenters".into(),
            fields: Some(vec![
                field(DIFF_ADDED, "Datacenters", "", "b"),
                field(DIFF_DELETED, "Datacenters", "c", ""),
            ]),
            objects: None,
        }]
    );
    let (_, objects) = diff_fields(Some(&json!({})), Some(&json!({"Datacenters": ["*"]})), &[]);
    assert_eq!(objects[0].r#type, DIFF_ADDED);
    let (_, objects) = diff_fields(Some(&json!({"Datacenters": ["*"]})), Some(&json!({})), &[]);
    assert_eq!(objects[0].r#type, DIFF_DELETED);
}

// req: SCH-006 (lists of blocks match by equality, named in the singular)
#[test]
fn object_lists_match_by_equality() {
    let c = |r: &str| json!({"LTarget": "${attr.kernel.name}", "Operand": "=", "RTarget": r});
    let (fields, objects) = diff_fields(
        Some(&json!({"Constraints": [c("linux"), c("same")], "Affinities": [c("x")]})),
        Some(&json!({"Constraints": [c("same"), c("darwin")], "Affinities": null})),
        &[],
    );
    assert!(fields.is_empty());
    let summary: Vec<(&str, &str, String)> = objects
        .iter()
        .map(|o| {
            let rt = o
                .fields
                .as_ref()
                .unwrap()
                .iter()
                .find(|f| f.name == "RTarget")
                .unwrap();
            (
                o.name.as_str(),
                o.r#type.as_str(),
                format!("{}>{}", rt.old, rt.new),
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            ("Affinity", DIFF_DELETED, "x>".to_string()),
            ("Constraint", DIFF_ADDED, ">darwin".to_string()),
            ("Constraint", DIFF_DELETED, "linux>".to_string()),
        ]
    );
    for name in [
        ("Services", "Service"),
        ("Spreads", "Spread"),
        ("ScalingPolicies", "ScalingPolicy"),
        ("Volumes", "Volume"),
    ] {
        let (_, objects) = diff_fields(Some(&json!({})), Some(&json!({name.0: [{"A": "b"}]})), &[]);
        assert_eq!(objects[0].name, name.1);
    }
}

// req: SCH-006 (keys the caller excludes are not compared)
#[test]
fn skipped_keys_are_ignored() {
    let (fields, objects) = diff_fields(
        Some(&json!({"Version": 1, "Tasks": [{"A": "b"}], "Count": 1})),
        Some(&json!({"Version": 2, "Tasks": null, "Count": 1})),
        &["Version", "Tasks"],
    );
    assert!(fields.is_empty() && objects.is_empty());
}

// req: SCH-006 (a block is edited when anything in it changed)
#[test]
fn diff_type_follows_the_contents() {
    assert_eq!(diff_type(&[], &[]), DIFF_NONE);
    assert_eq!(
        diff_type(&[field(DIFF_ADDED, "A", "", "b")], &[]),
        DIFF_EDITED
    );
    let o = ObjectDiff {
        r#type: DIFF_ADDED.into(),
        name: "A".into(),
        fields: None,
        objects: None,
    };
    assert_eq!(diff_type(&[], &[o]), DIFF_EDITED);
}
