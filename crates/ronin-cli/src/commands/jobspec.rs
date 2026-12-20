//! The JSON job file of `job validate`, `job plan` and `job run`
//! (`docs/protocol/cli.md`, "Job writes"; JSON jobspecs only, JS-003).

use std::sync::LazyLock;

use serde_json::{Map, Value, json};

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

/// The fields of the reference CLI's job types, each with the value it
/// sends when the file leaves the field out, from the recorded request
/// bodies (`cli-job-writes/validate-invalid`, `run-failing`).
///
/// Provisional (Q17, "Job files"): a field the recordings only show set
/// sends `null` when left out; the types not listed here (and those not
/// named in [`NESTED`]) go out as the file has them.
static GO_TYPES: LazyLock<Value> = LazyLock::new(|| {
    json!({
        "Job": {
            "Region": null, "Namespace": null, "ID": null, "Name": null, "Type": null,
            "Priority": null, "AllAtOnce": null, "Datacenters": null, "NodePool": null,
            "Constraints": null, "Affinities": null, "TaskGroups": null, "Update": null,
            "Multiregion": null, "Spreads": null, "Periodic": null,
            "ParameterizedJob": null, "Reschedule": null, "Migrate": null, "Meta": null,
            "UI": null, "Stop": null, "ParentID": null, "Dispatched": false,
            "DispatchIdempotencyToken": null, "Payload": null, "ConsulNamespace": null,
            "VaultNamespace": null, "NomadTokenID": null, "Status": null,
            "StatusDescription": null, "Stable": null, "Version": null, "SubmitTime": null,
            "CreateIndex": null, "ModifyIndex": null, "JobModifyIndex": null,
            "VersionTag": null
        },
        "TaskGroup": {
            "Name": null, "Count": null, "Constraints": null, "Affinities": null,
            "Tasks": null, "Spreads": null, "Volumes": null, "RestartPolicy": null,
            "Disconnect": null, "ReschedulePolicy": null, "EphemeralDisk": null,
            "Update": null, "Migrate": null, "Networks": null, "Meta": null,
            "Services": null, "ShutdownDelay": null, "MaxRunDuration": null,
            "StopAfterClientDisconnect": null, "MaxClientDisconnect": null,
            "Scaling": null, "Consul": null, "PreventRescheduleOnLost": null
        },
        "Task": {
            "Name": null, "Driver": "", "User": "", "Lifecycle": null, "Config": null,
            "Constraints": null, "Affinities": null, "Env": null, "Services": null,
            "Resources": null, "RestartPolicy": null, "Meta": null, "KillTimeout": null,
            "LogConfig": null, "Artifacts": null, "Vault": null, "Consul": null,
            "Templates": null, "DispatchPayload": null, "VolumeMounts": null,
            "Leader": false, "ShutdownDelay": 0, "KillSignal": "", "Kind": "",
            "ScalingPolicies": null, "Secrets": null, "Identity": null, "Identities": null,
            "Actions": null, "Schedule": null
        },
        "Resources": {
            "CPU": null, "Cores": null, "MemoryMB": null, "MemoryMaxMB": null,
            "DiskMB": null, "Networks": null, "Devices": null, "NUMA": null,
            "SecretsMB": null, "IOPS": null
        },
        "UpdateStrategy": {
            "Stagger": null, "MaxParallel": null, "HealthCheck": null,
            "MinHealthyTime": null, "HealthyDeadline": null, "ProgressDeadline": null,
            "Canary": null, "AutoRevert": null, "AutoPromote": null
        },
        "RestartPolicy": {
            "Interval": null, "Attempts": null, "Delay": null, "Mode": null,
            "RenderTemplates": null
        },
        "ReschedulePolicy": {
            "Attempts": null, "Interval": null, "Delay": null, "DelayFunction": null,
            "MaxDelay": null, "Unlimited": null
        }
    })
});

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

/// `value` as the Go type `ty`: its fields in full, nested types too.
// shortcut: keys match exactly and values keep their JSON type; Go's
// decoder matches keys case-insensitively and refuses wrong types. Upgrade
// once a recording shows either.
fn shape(value: &Value, ty: &str) -> Value {
    match (value, GO_TYPES.get(ty)) {
        (Value::Array(items), _) => items.iter().map(|i| shape(i, ty)).collect(),
        (Value::Object(given), Some(Value::Object(fields))) => {
            let fields: Map<String, Value> = fields
                .iter()
                .map(|(k, zero)| {
                    let v = match (given.get(k), NESTED.iter().find(|n| n.0 == ty && n.1 == k)) {
                        (None, _) => zero.clone(),
                        (Some(v), None) => v.clone(),
                        (Some(v), Some(n)) => shape(v, n.2),
                    };
                    (k.clone(), v)
                })
                .collect();
            Value::Object(fields)
        }
        _ => value.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::output::recorded;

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

    // req: JS-003 (types outside the recorded ones pass as given)
    #[test]
    fn other_values_pass_as_given() {
        assert_eq!(shape(&json!([1, "x"]), "Job"), json!([1, "x"]));
        assert_eq!(shape(&json!({"a": 1}), "Nope"), json!({"a": 1}));
        let job = shape(
            &json!({"Constraints": [{"LTarget": "x"}], "Nope": 1}),
            "Job",
        );
        assert_eq!(job["Constraints"], json!([{"LTarget": "x"}]));
        assert_eq!(job.get("Nope"), None);
        assert_eq!(job["Dispatched"], json!(false));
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
