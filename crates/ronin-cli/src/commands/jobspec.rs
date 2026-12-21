//! The JSON job file of `job validate`, `job plan` and `job run`
//! (`docs/protocol/cli.md`, "Job writes"; JSON jobspecs only, JS-003).

use std::fmt::Write as _;

use serde_json::{Map, Value};

use super::ERR_ONE_ARG;
use crate::ERR_HCL;

/// Prefix of a job file that cannot be read or parsed, followed by the
/// cause (`cli-job-writes/run-invalid-json`). A file that cannot be read
/// gets the operating system's text after it, provisional (CLI core plan
/// Q17, "Job files").
pub const ERR_JOB_STRUCT: &str = "Error getting job struct:";

/// After [`ERR_JOB_STRUCT`] for a file that is no valid JSON, followed by
/// the parser's text (`cli-job-writes/run-invalid-json`).
pub const ERR_PARSE_JSON: &str = "Failed to parse JSON job:";

/// The parser's text for a file cut off (`cli-job-writes/run-invalid-json`).
/// Other syntax errors print `serde_json`'s text, provisional (Q17).
pub const UNEXPECTED_EOF: &str = "unexpected EOF";

/// The fields of the reference CLI's job types in Go's order, from the
/// recorded request bodies (`cli-job-writes/validate-invalid`,
/// `run-failing`) and `job run -output` (`cli-phase1-flags/run-output`):
/// each field sends `null` when the file leaves it out, or the JSON value
/// after its `=`.
///
/// Provisional (Q17, "Job files"): a field the recordings only show set
/// sends `null` when left out; the types not listed here (and those not
/// named in [`NESTED`]) go out as the file has them, and so do keys outside
/// a listed type's fields.
const GO_TYPES: &[(&str, &str)] = &[
    (
        "Job",
        "Region Namespace ID Name Type Priority AllAtOnce Datacenters NodePool \
         Constraints Affinities TaskGroups Update Multiregion Spreads Periodic \
         ParameterizedJob Reschedule Migrate Meta UI Stop ParentID \
         Dispatched=false DispatchIdempotencyToken Payload ConsulNamespace \
         VaultNamespace NomadTokenID Status StatusDescription Stable Version \
         SubmitTime CreateIndex ModifyIndex JobModifyIndex VersionTag",
    ),
    (
        "TaskGroup",
        "Name Count Constraints Affinities Tasks Spreads Volumes RestartPolicy \
         Disconnect ReschedulePolicy EphemeralDisk Update Migrate Networks Meta \
         Services ShutdownDelay MaxRunDuration StopAfterClientDisconnect \
         MaxClientDisconnect Scaling Consul PreventRescheduleOnLost",
    ),
    (
        "Task",
        "Name Driver=\"\" User=\"\" Lifecycle Config Constraints Affinities Env \
         Services Resources RestartPolicy Meta KillTimeout LogConfig Artifacts \
         Vault Consul Templates DispatchPayload VolumeMounts Leader=false \
         ShutdownDelay=0 KillSignal=\"\" Kind=\"\" ScalingPolicies Secrets \
         Identity Identities Actions Schedule",
    ),
    (
        "Resources",
        "CPU Cores MemoryMB MemoryMaxMB DiskMB Networks Devices NUMA SecretsMB \
         IOPS",
    ),
    (
        "UpdateStrategy",
        "Stagger MaxParallel HealthCheck MinHealthyTime HealthyDeadline \
         ProgressDeadline Canary AutoRevert AutoPromote",
    ),
    (
        "RestartPolicy",
        "Interval Attempts Delay Mode RenderTemplates",
    ),
    (
        "ReschedulePolicy",
        "Attempts Interval Delay DelayFunction MaxDelay Unlimited",
    ),
];

/// Which field of a type holds which type (a list holds it per item).
const NESTED: &[(&str, &str, &str)] = &[
    ("Job", "TaskGroups", "TaskGroup"),
    ("Job", "Update", "UpdateStrategy"),
    ("TaskGroup", "Tasks", "Task"),
    ("TaskGroup", "Update", "UpdateStrategy"),
    ("TaskGroup", "RestartPolicy", "RestartPolicy"),
    ("TaskGroup", "ReschedulePolicy", "ReschedulePolicy"),
    ("Task", "Resources", "Resources"),
];

/// The job file of a command: its path, its text and the job as the
/// reference CLI sends it (unwrapped from `{"Job": …}`, every field of its
/// type present). The error is the line to print.
///
/// Without `-json` the file is refused ([`ERR_HCL`], Q9); with another
/// number of arguments than one, `This command takes one argument: <path>`
/// (provisional, after `ERR_ONE_ARG`). Nothing is sent either way.
pub(super) fn read(json: Option<bool>, args: &[String]) -> Result<(String, String, Value), String> {
    let [path] = args else {
        return Err(format!("{ERR_ONE_ARG} <path>"));
    };
    if json != Some(true) {
        return Err(ERR_HCL.to_owned());
    }
    let text = std::fs::read_to_string(path).map_err(|e| format!("{ERR_JOB_STRUCT} {e}"))?;
    let file: Value = serde_json::from_str(&text).map_err(|e| {
        let cause = if e.is_eof() {
            UNEXPECTED_EOF.to_owned()
        } else {
            e.to_string()
        };
        format!("{ERR_JOB_STRUCT} {ERR_PARSE_JSON} {cause}")
    })?;
    let job = file.get("Job").filter(|j| j.is_object()).unwrap_or(&file);
    Ok((path.clone(), text, shape(job, "Job")))
}

/// `value` as the Go type `ty`: its listed fields in full, nested types
/// too. A key folds onto the listed field it names whatever its case, as Go
/// decodes it, and an exact key wins over a folded one; a key outside the
/// listed fields is sent as written.
// shortcut: ASCII case folding only, and values keep their JSON type (Go
// folds Unicode and refuses wrong types); upgrade once a recording shows either.
fn shape(value: &Value, ty: &str) -> Value {
    match (value, fields(ty)) {
        (Value::Array(items), _) => items.iter().map(|i| shape(i, ty)).collect(),
        (Value::Object(given), Some(fields)) => {
            let fields: Map<String, Value> =
                fields.map(|(name, zero)| (name.to_owned(), zero)).collect();
            let mut out = fields.clone();
            for (k, v) in given {
                match fields.keys().find(|f| f.eq_ignore_ascii_case(k)) {
                    Some(f) if f != k && given.contains_key(f) => {}
                    Some(f) => {
                        let v = match nested(ty, f) {
                            Some(n) => shape(v, n),
                            None => v.clone(),
                        };
                        out.insert(f.clone(), v);
                    }
                    None => {
                        out.insert(k.clone(), v.clone());
                    }
                }
            }
            Value::Object(out)
        }
        _ => value.clone(),
    }
}

/// The fields of the Go type `ty` in Go's order, each with the value it
/// sends when left out; `None` for a type [`GO_TYPES`] does not list.
fn fields(ty: &str) -> Option<impl Iterator<Item = (&'static str, Value)>> {
    let (_, list) = GO_TYPES.iter().find(|(t, _)| *t == ty)?;
    Some(list.split_whitespace().map(|f| match f.split_once('=') {
        Some((name, zero)) => (name, serde_json::from_str(zero).unwrap_or(Value::Null)),
        None => (f, Value::Null),
    }))
}

/// The type the field `field` of the type `ty` holds ([`NESTED`]).
fn nested(ty: &str, field: &str) -> Option<&'static str> {
    NESTED
        .iter()
        .find(|n| n.0 == ty && n.1 == field)
        .map(|n| n.2)
}

/// `{"Job": <job>}` as `job run -output` prints it: indented by four
/// spaces, the fields of the [`GO_TYPES`] in Go's order, other keys (Go
/// maps) sorted (`cli-phase1-flags/run-output`).
// shortcut: keys of unlisted struct types print sorted too; Go would keep their field order, check once recorded.
pub(super) fn output(job: &Value) -> String {
    let mut out = String::from("{\n    \"Job\": ");
    go_ordered(&mut out, job, "Job", 1);
    out.push_str("\n}\n");
    out
}

/// Writes `v`, of the Go type `ty`, at `depth` levels of indent.
fn go_ordered(out: &mut String, v: &Value, ty: &str, depth: usize) {
    let (inner, outer) = ("    ".repeat(depth + 1), "    ".repeat(depth));
    match v {
        Value::Array(items) if !items.is_empty() => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                out.push_str(if i == 0 { "\n" } else { ",\n" });
                out.push_str(&inner);
                go_ordered(out, item, ty, depth + 1);
            }
            let _ = write!(out, "\n{outer}]");
        }
        Value::Object(map) if !map.is_empty() => {
            let order: Vec<&str> = fields(ty)
                .map(|f| f.map(|(name, _)| name).collect())
                .unwrap_or_default();
            let mut entries: Vec<(&String, &Value)> = map.iter().collect();
            // A stable sort: keys outside the type's fields stay sorted, last.
            entries.sort_by_key(|(k, _)| order.iter().position(|o| o == k).unwrap_or(usize::MAX));
            out.push('{');
            for (i, (k, child)) in entries.into_iter().enumerate() {
                out.push_str(if i == 0 { "\n" } else { ",\n" });
                let _ = write!(out, "{inner}{}: ", Value::from(k.as_str()));
                go_ordered(out, child, nested(ty, k).unwrap_or(""), depth + 1);
            }
            let _ = write!(out, "\n{outer}}}");
        }
        _ => out.push_str(&v.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::recorded;
    use serde_json::json;

    // req: JS-003 (the job goes out with every field of the reference's
    // types, unwrapped from {"Job": …}, as recorded)
    #[test]
    fn job_files_become_the_recorded_job() {
        let jobs = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/jobs");
        for (step, file) in [
            ("validate", "web.json"),
            ("validate-invalid", "invalid.json"),
            ("run-monitor", "web-meta.json"),
            ("run-failing", "fail.json"),
        ] {
            let path = format!("{jobs}/{file}");
            let (given, text, job) = read(Some(true), std::slice::from_ref(&path)).unwrap();
            assert_eq!(given, path);
            assert_eq!(text, std::fs::read_to_string(&path).unwrap());
            let sent = &recorded::step("cli-job-writes", step)["exchanges"][0]["request_body"];
            let sent: Value = serde_json::from_str(sent.as_str().unwrap()).unwrap();
            assert_eq!(job, sent["Job"], "{step}");
        }
    }

    // req: JS-003 (job run -output prints {"Job": …} with the listed
    // types' fields in Go's order and other keys sorted after them;
    // cli-phase1-flags/run-output)
    #[test]
    fn output_keeps_go_field_order() {
        let jobs = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/jobs");
        let (_, _, job) = read(Some(true), &[format!("{jobs}/run.json")]).unwrap();
        let step = recorded::step("cli-phase1-flags", "run-output");
        assert_eq!(output(&job), step["stdout"].as_str().unwrap());
        let odd = json!({"Zed": [], "Meta": {}, "Alpha": [{"b": 1, "a": {}}, 2], "ID": "x"});
        assert_eq!(
            output(&odd),
            "{\n    \"Job\": {\n        \"ID\": \"x\",\n        \"Meta\": {},\n        \"Alpha\": [\n            {\n                \"a\": {},\n                \"b\": 1\n            },\n            2\n        ],\n        \"Zed\": []\n    }\n}\n"
        );
    }

    // req: JS-003 (types outside the recorded ones pass as given)
    #[test]
    fn other_values_pass_as_given() {
        assert_eq!(shape(&json!([1, "x"]), "Job"), json!([1, "x"]));
        assert_eq!(shape(&json!({"a": 1}), "Nope"), json!({"a": 1}));
        let job = shape(&json!({"Constraints": [{"LTarget": "x"}]}), "Job");
        assert_eq!(job["Constraints"], json!([{"LTarget": "x"}]));
        assert_eq!(job["Dispatched"], json!(false));
    }

    // req: JS-003 (keys fold onto the listed fields whatever their case, as
    // Go decodes them; an exact key wins over a folded one)
    #[test]
    fn lower_case_keys_fold() {
        let g = shape(
            &json!({"count": 3, "name": "g", "tasks": [{"driver": "x", "resources": {"memorymb": 256}}],
                    "services": [{"name": "s"}]}),
            "TaskGroup",
        );
        assert_eq!((&g["Count"], &g["Name"]), (&json!(3), &json!("g")));
        assert_eq!(g["Tasks"][0]["Driver"], json!("x"));
        assert_eq!(g["Tasks"][0]["Resources"]["MemoryMB"], json!(256));
        assert_eq!(g["Services"], json!([{"name": "s"}]));
        for k in ["count", "name", "tasks", "services"] {
            assert_eq!(g.get(k), None, "{k}");
        }
        let g = shape(&json!({"Count": 1, "count": 3}), "TaskGroup");
        assert_eq!((&g["Count"], g.get("count")), (&json!(1), None));
    }

    // req: JS-003 (a key outside the listed fields is sent as written, never
    // dropped)
    #[test]
    fn unknown_keys_pass_through() {
        let job = shape(
            &json!({"ConsulToken": "t", "Nope": 1, "TaskGroups": [{"Tasks": [{"CSIPluginConfig": {"ID": "p"}}]}]}),
            "Job",
        );
        assert_eq!(
            (&job["ConsulToken"], &job["Nope"]),
            (&json!("t"), &json!(1))
        );
        assert_eq!(
            job["TaskGroups"][0]["Tasks"][0]["CSIPluginConfig"],
            json!({"ID": "p"})
        );
    }

    // req: JS-003 (`job inspect` output read back as a job file keeps every
    // key, and an unlisted field (a CSI plugin's config) with its value,
    // cli-job-reads/job-inspect)
    #[test]
    fn inspected_job_round_trips() {
        let inspected = recorded::step("cli-job-reads", "job-inspect");
        let mut given: Value = serde_json::from_str(inspected["stdout"].as_str().unwrap()).unwrap();
        let csi = json!({"ID": "p", "Type": "node", "MountDir": "/csi"});
        given["Job"]["TaskGroups"][0]["Tasks"][0]["CSIPluginConfig"] = csi.clone();
        let dir = std::env::temp_dir().join(format!("ronin-cli-inspect-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let file = dir.join("job.json");
        std::fs::write(&file, given.to_string()).unwrap();
        let (_, _, job) = read(Some(true), &[file.to_str().unwrap().to_owned()]).unwrap();
        let task = |j: &Value| j["TaskGroups"][0]["Tasks"][0].clone();
        for (given, sent) in [
            (given["Job"].clone(), job.clone()),
            (task(&given["Job"]), task(&job)),
        ] {
            for (k, v) in given.as_object().unwrap() {
                assert!(sent.get(k).is_some(), "{k} dropped");
                if !v.is_object() && !v.is_array() {
                    assert_eq!(&sent[k], v, "{k}");
                }
            }
        }
        assert_eq!(task(&job)["CSIPluginConfig"], csi);
    }

    // req: JS-003 (no -json, a cut-off file and a syntax error, before any
    // request; the full commands are in compat_cli.rs)
    #[test]
    fn refused_files() {
        let jobs = concat!(env!("CARGO_MANIFEST_DIR"), "/../../fixtures/cli/jobs");
        let web = format!("{jobs}/web.json");
        assert_eq!(read(None, std::slice::from_ref(&web)).unwrap_err(), ERR_HCL);
        assert_eq!(read(Some(false), &[web]).unwrap_err(), ERR_HCL);
        let broken = read(Some(true), &[format!("{jobs}/broken.json")]).unwrap_err();
        assert_eq!(
            broken,
            format!("{ERR_JOB_STRUCT} {ERR_PARSE_JSON} {UNEXPECTED_EOF}")
        );
        let not_json = read(Some(true), &[format!("{jobs}/../pending.toml")]).unwrap_err();
        assert!(
            not_json.starts_with(&format!("{ERR_JOB_STRUCT} {ERR_PARSE_JSON} expected")),
            "{not_json}"
        );
    }

    // req: JS-003 (one path argument)
    #[test]
    fn one_path_argument() {
        for args in [&[][..], &["a".to_owned(), "b".to_owned()]] {
            assert_eq!(
                read(Some(true), args).unwrap_err(),
                "This command takes one argument: <path>"
            );
        }
    }
}
