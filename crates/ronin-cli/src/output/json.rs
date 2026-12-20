//! `-json` output as the reference prints it (`docs/protocol/cli.md`,
//! "`-json`").

use std::fmt::Write as _;
use std::sync::LazyLock;

use serde_json::Value;

/// The `[types]` of `docs/protocol/cli-json.toml`: per Go type, the keys the
/// CLI fills in (`fill`, zero values as JSON text) and leaves out (`drop`).
static TYPES: LazyLock<toml::Table> = LazyLock::new(|| {
    include_str!("../../../../docs/protocol/cli-json.toml")
        .parse::<toml::Table>()
        .ok()
        .and_then(|mut t| t.remove("types"))
        .and_then(|t| t.try_into().ok())
        .unwrap_or_default()
});

/// `value` (an object or an array of them) as the reference's Go type `ty`
/// holds it: the type's `drop` keys removed, its missing `fill` keys added,
/// its `fields` (one struct) and its `nested` lists and maps filled as their
/// own type. A type `cli-json.toml` does not list keeps the value as it is.
/// `-t` renders this value too (cli.md, "`-t`": the same data as `-json`).
#[must_use]
pub fn fill(value: &Value, ty: Option<&str>) -> Value {
    let Some(spec) = ty.and_then(|t| TYPES.get(t)) else {
        return value.clone();
    };
    let keys = |name| spec.get(name).and_then(toml::Value::as_table);
    let drop = spec.get("drop").and_then(toml::Value::as_array);
    let one = |v: &Value| {
        let Value::Object(obj) = v else {
            return v.clone();
        };
        let mut obj = obj.clone();
        for key in drop.into_iter().flatten().filter_map(toml::Value::as_str) {
            obj.remove(key);
        }
        for (key, zero) in keys("fill").into_iter().flatten() {
            // fill_values_are_json checks every zero value parses.
            let zero = zero.as_str().and_then(|z| serde_json::from_str(z).ok());
            obj.entry(key).or_insert(zero.unwrap_or(Value::Null));
        }
        for (key, child) in keys("fields").into_iter().flatten() {
            if let Some(field) = obj.get_mut(key) {
                *field = fill(field, child.as_str());
            }
        }
        for (key, child) in keys("nested").into_iter().flatten() {
            let child = child.as_str();
            match obj.get_mut(key) {
                Some(Value::Object(items)) => {
                    for item in items.values_mut() {
                        *item = fill(item, child);
                    }
                }
                Some(items @ Value::Array(_)) => *items = fill(items, child),
                _ => {}
            }
        }
        Value::Object(obj)
    };
    match value {
        Value::Array(items) => Value::Array(items.iter().map(one).collect()),
        v => one(v),
    }
}

/// `value` as `-json` prints it: [`fill`]ed for `ty`, keys sorted at every
/// depth, indented by four spaces, no HTML escaping, one newline at the end.
#[must_use]
pub fn go_json(value: &Value, ty: Option<&str>) -> String {
    // serde_json's map is a BTreeMap (no `preserve_order` feature), so keys
    // come out sorted; it does no HTML escaping, like the recording (Q5).
    // shortcut: Go's \u2028/\u2029 and \u0008/\u000c escapes are not copied; once a recording has them.
    let pretty = serde_json::to_string_pretty(&fill(value, ty)).unwrap_or_default();
    // Strings hold no raw newline, so each line's leading spaces are its
    // indent: serde_json's two per level become four.
    let mut out = String::new();
    for line in pretty.lines() {
        let text = line.trim_start_matches(' ');
        let indent = 2 * (line.len() - text.len());
        let _ = writeln!(out, "{:indent$}{text}", "");
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::recorded;
    use serde_json::json;

    // req: CLI-003 (-json: zero-filled keys, sorted keys, 4-space indent,
    // cli-lists/eval-list-json)
    #[test]
    fn json_sorts_fills_and_indents() {
        let step = recorded::step("cli-lists", "eval-list-json");
        let body: Value =
            serde_json::from_str(step["exchanges"][0]["body"].as_str().unwrap()).unwrap();
        // eval list prints the newest evaluation first.
        let newest_first: Vec<Value> = body.as_array().unwrap().iter().rev().cloned().collect();
        assert_eq!(
            go_json(&Value::Array(newest_first), Some("Evaluation")),
            step["stdout"].as_str().unwrap()
        );

        // Keys sort at every depth, whatever order they came in.
        assert_eq!(
            go_json(
                &json!({"b": {"z": 1, "a": [{"y": 2, "x": 3}]}, "a": []}),
                None
            ),
            "{\n    \"a\": [],\n    \"b\": {\n        \"a\": [\n            {\n                \"x\": 3,\n                \"y\": 2\n            }\n        ],\n        \"z\": 1\n    }\n}\n"
        );
        assert_eq!(go_json(&json!([]), Some("Evaluation")), "[]\n");
    }

    // req: CLI-003 (-json drops what the CLI's type lacks,
    // cli-lists/node-status-json)
    #[test]
    fn json_drops_and_keeps() {
        let node = json!({"HostVolumes": {}, "ID": "x"});
        assert_eq!(fill(&node, Some("NodeListStub")), json!({"ID": "x"}));
        assert_eq!(fill(&json!([node]), None), json!([node]));
        // A present key is not overwritten by its zero value.
        assert_eq!(
            fill(&json!({"NodeID": "n"}), Some("Evaluation"))["NodeID"],
            "n"
        );
        assert_eq!(fill(&json!(7), Some("Evaluation")), json!(7));
    }

    // req: CLI-003 (-json applies a nested type's rules inside lists and
    // maps of it and to one struct of it, cli-job-reads/job-allocs-json,
    // job-deployments-json, job-inspect)
    #[test]
    fn nested_types_fill_and_drop() {
        let stub = json!({
            "DesiredTransition": {},
            "TaskStates": {"t": {"Paused": false, "Events": [{"Type": "Started"}]}}
        });
        assert_eq!(
            fill(&json!([stub]), Some("AllocListStub")),
            json!([{"TaskStates": {"t": {"Events": [{"DiskSize": 0, "Type": "Started"}]}}}])
        );
        let dep = json!({"EvalPriority": 50, "TaskGroups": {"g": {"AutoPromote": false}}});
        assert_eq!(
            fill(&dep, Some("Deployment")),
            json!({"TaskGroups": {"g": {}}})
        );
        // One struct of a listed type (`fields`), cli-job-reads/job-inspect.
        assert_eq!(
            fill(
                &json!({"LogConfig": {"MaxFiles": 1}, "CSIPluginConfig": null}),
                Some("Task")
            ),
            json!({"LogConfig": {"Enabled": null, "MaxFiles": 1}})
        );
        assert_eq!(
            fill(&json!({"LogConfig": null}), Some("Task")),
            json!({"LogConfig": null})
        );
        // A nested key that is null or no collection stays as it is.
        assert_eq!(
            fill(&json!({"TaskStates": null}), Some("AllocListStub")),
            json!({"TaskStates": null})
        );
    }

    // req: CLI-003 (every zero value in cli-json.toml is JSON text)
    #[test]
    fn fill_values_are_json() {
        assert!(TYPES.contains_key("Evaluation"), "{:?}", *TYPES);
        for (ty, spec) in TYPES.iter() {
            for (key, text) in spec
                .get("fill")
                .and_then(|f| f.as_table())
                .into_iter()
                .flatten()
            {
                let text = text.as_str().unwrap();
                assert!(
                    serde_json::from_str::<Value>(text).is_ok(),
                    "{ty}.{key}: {text}"
                );
            }
        }
    }

    // req: CLI-003 (no HTML escaping in -json, Q5: the a&b<c job ID of
    // cli-lists/eval-list-json)
    #[test]
    fn json_escapes_like_the_recording() {
        let stdout = recorded::step("cli-lists", "eval-list-json")["stdout"]
            .as_str()
            .unwrap()
            .to_owned();
        assert!(stdout.contains("\"JobID\": \"a&b<c\""), "{stdout}");
        assert_eq!(
            go_json(&json!({"JobID": "a&b<c>", "Q": "\"\\\n"}), None),
            "{\n    \"JobID\": \"a&b<c>\",\n    \"Q\": \"\\\"\\\\\\n\"\n}\n"
        );
    }
}
