//! Scheduler recordings of the reference binary (`fixtures sched-record`;
//! spec 08 §5 `compat-sched`, SCH-004; the recording request
//! `docs/superpowers/specs/2026-12-09-compat-sched-recording.md`).
//!
//! [`record`] runs a scenario's capture sequence over the agent's HTTP API
//! and returns the raw capture; [`assemble`] turns it into the schema of
//! `fixtures/sched/README.md`. `fixtures/sched/record.sh` starts a fresh
//! `reference-sched` cluster for each scenario.
//!
//! ```toml
//! name = "binpack"
//! deterministic = true
//! runs = 5                # one step only when > 1
//! source = "https://developer.hashicorp.com/nomad/docs/concepts/scheduling/how-scheduling-works"
//! [scheduler_configuration] # optional: merged key by key into the cluster's, PUT before setup
//! SchedulerAlgorithm = "binpack"
//! PreemptionConfig = { ServiceSchedulerEnabled = true } # the other preemption keys stay
//! [[setup]]               # registered, then waited on until its allocations run
//! job = "filler.json"     # `{"Job": {...}}`, in `jobs/` beside the scenario's directory
//! [[step]]
//! name = "register"
//! job = "web.json"
//! ```

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use serde::Deserialize;
use serde_json::{Map, Value, json};

use kiyome_xtask::fixtures::{self, Transport, UUID};

use crate::cli_fixtures::{IdMap, STEP_NAME};

/// The client configuration of the `reference-sched` profile, for the
/// provenance.
const CLIENTS: [&str; 4] = [
    "devenv/reference/sched-client.hcl",
    "devenv/reference/sched-client1.hcl",
    "devenv/reference/sched-client2.hcl",
    "devenv/reference/sched-client3.hcl",
];
/// How often a wait asks, and the pause between: two minutes in all.
const TRIES: usize = 240;
const PAUSE: Duration = Duration::from_millis(500);
/// Deployment statuses that no longer change (`cancelled`: recorded when a
/// job is stopped).
const TERMINAL: [&str; 3] = ["successful", "failed", "cancelled"];

/// A scheduler scenario (`fixtures/sched/scenarios/*.toml`).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    /// Name; also the output file name.
    pub name: String,
    /// Whether only one node choice is possible.
    pub deterministic: bool,
    /// Runs per step.
    pub runs: usize,
    /// The public doc page the expected behaviour comes from.
    pub source: String,
    /// Scheduler configuration keys to set before the setup.
    pub scheduler_configuration: Option<Map<String, Value>>,
    /// Jobs registered before the first step.
    #[serde(default)]
    pub setup: Vec<JobRef>,
    /// The recorded registrations, in order.
    #[serde(default, rename = "step")]
    pub steps: Vec<SchedStep>,
    /// The job files, by name.
    #[serde(skip)]
    jobs: BTreeMap<String, Value>,
}

/// A job registered before the steps.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct JobRef {
    /// The job file.
    pub job: String,
}

/// One recorded registration.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SchedStep {
    /// A label for reports and `deviations.toml`.
    pub name: String,
    /// The job file.
    pub job: String,
}

impl Scenario {
    /// Loads a scenario and its job files.
    ///
    /// # Errors
    /// Fails on an unreadable or unknown key, a bad name, no step, `runs`
    /// 0, a random scenario with more than one step, a multi-step scenario
    /// with more than one run, or a job file that cannot be read or has no
    /// `Job.ID`.
    pub fn load(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let mut scenario: Self =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        if !STEP_NAME.is_match(&scenario.name) || matches!(scenario.name.as_str(), "." | "..") {
            bail!("scenario name {:?} is not [A-Za-z0-9_.-]+", scenario.name);
        }
        if scenario.steps.is_empty() {
            bail!("{}: no step", path.display());
        }
        if scenario.runs == 0 {
            bail!("{}: runs must be at least 1", path.display());
        }
        if scenario.steps.len() > 1 {
            if !scenario.deterministic {
                bail!("{}: a random scenario has one step", path.display());
            }
            if scenario.runs > 1 {
                bail!("{}: a multi-step scenario has one run", path.display());
            }
        }
        let dir = path.parent().unwrap_or(path).join("../jobs");
        for file in scenario.job_files() {
            let job_path = dir.join(&file);
            let job = fixtures::read(&job_path)?;
            if !job.pointer("/Job/ID").is_some_and(Value::is_string) {
                bail!("{}: no Job.ID", job_path.display());
            }
            scenario.jobs.insert(file, job);
        }
        Ok(scenario)
    }

    /// The job files, setup first, in order.
    fn job_files(&self) -> Vec<String> {
        let setup = self.setup.iter().map(|s| &s.job);
        let mut files: Vec<String> = setup
            .chain(self.steps.iter().map(|s| &s.job))
            .cloned()
            .collect();
        let mut seen = BTreeSet::new();
        files.retain(|f| seen.insert(f.clone()));
        files
    }

    /// A job file's `{"Job": ...}` body, its ID and its namespace.
    fn job(&self, file: &str) -> (&Value, String, String) {
        // Every job file was read by `load`.
        let body = self.jobs.get(file).unwrap_or(&Value::Null);
        let id = text(body, "/Job/ID", "").to_owned();
        (body, id, text(body, "/Job/Namespace", "default").to_owned())
    }
}

/// The agent's HTTP API.
pub struct Client<'a> {
    base: String,
    transport: &'a dyn Transport,
}

impl<'a> Client<'a> {
    /// A client of the agent at `base` (`http://host:port`).
    #[must_use]
    pub fn new(base: &str, transport: &'a dyn Transport) -> Self {
        Self {
            base: base.trim_end_matches('/').to_owned(),
            transport,
        }
    }

    /// One call; its JSON answer (`null` for an empty body).
    fn call(&self, method: &str, path: &str, body: Option<&Value>) -> Result<Value> {
        let bytes = body.map(|b| b.to_string().into_bytes());
        let url = format!("{}{path}", self.base);
        let answer = self
            .transport
            .send(method, &url, &BTreeMap::new(), bytes.as_deref())
            .with_context(|| format!("{method} {path}"))?;
        let text = String::from_utf8_lossy(&answer.body);
        if !(200..300).contains(&answer.status) {
            bail!("{method} {path}: {} {text}", answer.status);
        }
        if text.trim().is_empty() {
            return Ok(Value::Null);
        }
        serde_json::from_str(&text).with_context(|| format!("{method} {path}"))
    }

    fn get(&self, path: &str) -> Result<Value> {
        self.call("GET", path, None)
    }

    /// Asks `check` until it answers `Some`, [`TRIES`] times at most.
    fn wait<T>(
        &self,
        what: &str,
        mut check: impl FnMut() -> Result<(Option<T>, String)>,
    ) -> Result<T> {
        let mut last = String::new();
        for _ in 0..TRIES {
            let (done, state) = check()?;
            if let Some(done) = done {
                return Ok(done);
            }
            last = state;
            self.transport.pause(PAUSE);
        }
        bail!("{what}: gave up waiting; last seen: {last}")
    }

    /// Every element of the list at `path`, read in full from `item`
    /// (with the element's ID and namespace filled in).
    fn full(&self, path: &str, item: impl Fn(&str, &str) -> String) -> Result<Vec<Value>> {
        let list = self.get(path)?;
        list.as_array()
            .into_iter()
            .flatten()
            .map(|stub| {
                self.get(&item(
                    text(stub, "/ID", ""),
                    text(stub, "/Namespace", "default"),
                ))
            })
            .collect()
    }

    /// Every allocation ID in the cluster.
    fn alloc_ids(&self) -> Result<BTreeSet<String>> {
        Ok(ids(&self.get("/v1/allocations?namespace=*")?))
    }

    /// Registers a job and waits for its evaluation to finish.
    fn register(&self, job: &Value) -> Result<Value> {
        let answer = self.call("PUT", "/v1/jobs", Some(job))?;
        let eval = text(&answer, "/EvalID", "");
        let path = format!("/v1/evaluation/{eval}");
        self.wait(&format!("evaluation {eval}"), || {
            let eval = self.get(&path)?;
            let status = text(&eval, "/Status", "").to_owned();
            let done = matches!(status.as_str(), "complete" | "failed").then_some(eval);
            Ok((done, status))
        })
    }

    /// Waits until no evaluation and no allocation is pending and every
    /// deployment of the job `id` in `ns` is terminal, so that none flips
    /// between the pre-state and the registration.
    fn settle(&self, id: &str, ns: &str) -> Result<()> {
        self.wait("settling", || {
            let evals = self.get("/v1/evaluations?namespace=*")?;
            let allocs = self.get("/v1/allocations?namespace=*")?;
            let deployments = self.get(&format!("/v1/job/{id}/deployments?namespace={ns}"))?;
            let pending =
                count(&evals, "/Status", "pending") + count(&allocs, "/ClientStatus", "pending");
            let live = deployments.as_array().into_iter().flatten();
            let live = live
                .filter(|d| !TERMINAL.contains(&text(d, "/Status", "")))
                .count();
            Ok((
                (pending + live == 0).then_some(()),
                format!("{pending} pending, {live} deployments not terminal"),
            ))
        })
    }

    /// The job's allocations, in full.
    fn allocations(&self, id: &str, ns: &str) -> Result<Vec<Value>> {
        self.full(
            &format!("/v1/job/{id}/allocations?namespace={ns}"),
            |a, ns| format!("/v1/allocation/{a}?namespace={ns}"),
        )
    }

    /// The pre-state of a step whose job is `id` in `ns`.
    fn before(&self, id: &str, ns: &str) -> Result<Value> {
        let mut config = self.get("/v1/operator/scheduler/configuration")?;
        Ok(json!({
            "nodes": self.full("/v1/nodes", |n, _| format!("/v1/node/{n}"))?,
            "allocations": self.full("/v1/allocations?namespace=*", |a, ns| {
                format!("/v1/allocation/{a}?namespace={ns}")
            })?,
            "jobs": self.full("/v1/jobs?namespace=*", |j, ns| format!("/v1/job/{j}?namespace={ns}"))?,
            "deployments": self.get(&format!("/v1/job/{id}/deployments?namespace={ns}"))?,
            "scheduler_configuration": config.get_mut("SchedulerConfig").map(Value::take),
            "node_pools": self.get("/v1/node/pools")?,
        }))
    }

    /// Purges the job, then collects garbage until the cluster's
    /// allocations are `base` again.
    fn restore(&self, id: &str, ns: &str, base: &BTreeSet<String>) -> Result<()> {
        self.call(
            "DELETE",
            &format!("/v1/job/{id}?purge=true&namespace={ns}"),
            None,
        )?;
        self.wait("restoring the pre-state's allocations", || {
            self.call("PUT", "/v1/system/gc", None)?;
            let now = self.alloc_ids()?;
            let extra: Vec<&String> = now.symmetric_difference(base).collect();
            Ok(((now == *base).then_some(()), format!("{extra:?} differ")))
        })
    }
}

/// Sets `keys` in `into`; an object value is merged key by key, so one
/// `PreemptionConfig` key leaves the others as they are.
fn merge(into: &mut Map<String, Value>, keys: &Map<String, Value>) {
    for (key, value) in keys {
        match (into.get_mut(key), value) {
            (Some(Value::Object(old)), Value::Object(new)) => merge(old, new),
            _ => {
                into.insert(key.clone(), value.clone());
            }
        }
    }
}

/// The `ID`s of a list.
fn ids(list: &Value) -> BTreeSet<String> {
    let items = list.as_array().into_iter().flatten();
    items
        .filter_map(|i| i.get("ID")?.as_str().map(str::to_owned))
        .collect()
}

/// The string at `pointer`, or `default`.
fn text<'v>(value: &'v Value, pointer: &str, default: &'v str) -> &'v str {
    value
        .pointer(pointer)
        .and_then(Value::as_str)
        .unwrap_or(default)
}

/// How many elements of a list have the string `value` at `pointer`.
fn count(list: &Value, pointer: &str, value: &str) -> usize {
    list.as_array()
        .into_iter()
        .flatten()
        .filter(|i| text(i, pointer, "") == value)
        .count()
}

/// Runs a scenario's capture sequence: the scheduler configuration, the
/// setup jobs, then per step the settled pre-state and its runs, each a
/// registration, its finished evaluation and the job's allocations. A job
/// is purged after its step unless the next step registers it again; then
/// the cluster must return to the allocations before that job, or the
/// recording aborts. Returns the capture with the agent's IDs.
///
/// # Errors
/// Fails on a failed call, a wait that gives up, or a pre-state that does
/// not come back.
pub fn record(scenario: &Scenario, client: &Client<'_>) -> Result<Value> {
    let agent = client.get("/v1/agent/self")?;
    if let Some(keys) = &scenario.scheduler_configuration {
        let config = client.get("/v1/operator/scheduler/configuration")?;
        let mut merged = config
            .get("SchedulerConfig")
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        merge(&mut merged, keys);
        client.call(
            "PUT",
            "/v1/operator/scheduler/configuration",
            Some(&Value::Object(merged)),
        )?;
    }
    for setup in &scenario.setup {
        let (body, id, ns) = scenario.job(&setup.job);
        client.register(body)?;
        client.wait(&format!("allocations of {id} running"), || {
            let allocs = client.get(&format!("/v1/job/{id}/allocations?namespace={ns}"))?;
            let n = allocs.as_array().map_or(0, Vec::len);
            let running = count(&allocs, "/ClientStatus", "running");
            // n.max(1): no allocation yet is not done either.
            Ok((
                (running == n.max(1)).then_some(()),
                format!("{running} of {n} running"),
            ))
        })?;
    }
    let mut steps = Vec::new();
    let mut base = None;
    for (i, step) in scenario.steps.iter().enumerate() {
        let (body, id, ns) = scenario.job(&step.job);
        let again = scenario.steps.get(i + 1).is_some_and(|next| {
            let (_, next_id, next_ns) = scenario.job(&next.job);
            (next_id.as_str(), next_ns.as_str()) == (id.as_str(), ns.as_str())
        });
        client.settle(&id, &ns)?;
        let before = client.before(&id, &ns)?;
        let restore_to = base
            .get_or_insert_with(|| before.get("allocations").map(ids).unwrap_or_default())
            .clone();
        let mut job = Value::Null;
        let mut runs = Vec::new();
        for run in 0..scenario.runs {
            if run > 0 {
                client.settle(&id, &ns)?;
            }
            let evaluation = client.register(body)?;
            if run == 0 {
                job = client.get(&format!("/v1/job/{id}?namespace={ns}"))?;
            }
            let allocations = client.allocations(&id, &ns)?;
            runs.push(json!({ "evaluation": evaluation, "allocations": allocations }));
            if !again {
                client.restore(&id, &ns, &restore_to)?;
            }
        }
        if !again {
            base = None;
        }
        steps.push(json!({
            "name": step.name,
            "before": before,
            "job": job,
            "eval_type": runs.first().and_then(|r| r.pointer("/evaluation/Type")),
            "runs": runs,
        }));
    }
    let version = agent
        .pointer("/config/Version/Version")
        .and_then(Value::as_str);
    Ok(json!({
        "scenario": scenario.name,
        "deterministic": scenario.deterministic,
        "runs": scenario.runs,
        "provenance": {
            "binary": format!("nomad {}", version.unwrap_or("unknown")),
            "source": scenario.source,
            "clients": CLIENTS,
            "jobs": scenario.job_files(),
        },
        "steps": steps,
    }))
}

/// The recording schema from a raw capture: every UUID, in values and map
/// keys, becomes `<uuid:N>` through one [`IdMap`]; a run's allocations
/// lose their copy of the job (the step's `job` holds it); times and
/// indexes stay as they are.
#[must_use]
pub fn assemble(mut raw: Value) -> Value {
    let steps = raw.get_mut("steps").and_then(Value::as_array_mut);
    let runs = steps.into_iter().flatten();
    let runs = runs
        .filter_map(|s| s.get_mut("runs")?.as_array_mut())
        .flatten();
    let allocs = runs
        .filter_map(|r| r.get_mut("allocations")?.as_array_mut())
        .flatten();
    for alloc in allocs.filter_map(Value::as_object_mut) {
        alloc.remove("Job");
    }
    symbols(raw, &mut IdMap::default())
}

fn symbols(value: Value, map: &mut IdMap) -> Value {
    match value {
        Value::String(s) => Value::String(symbol(&s, map)),
        Value::Array(list) => list.into_iter().map(|v| symbols(v, map)).collect(),
        Value::Object(obj) => Value::Object(
            obj.into_iter()
                .map(|(k, v)| (symbol(&k, map), symbols(v, map)))
                .collect(),
        ),
        other => other,
    }
}

fn symbol(text: &str, map: &mut IdMap) -> String {
    UUID.replace_all(text, |c: &regex::Captures<'_>| {
        format!("<uuid:{}>", map.uuid(&c[0]))
    })
    .into_owned()
}

/// Records a scenario and writes `<dir>/<name>.json`, pretty when
/// deterministic and compact when random; nothing when the recording fails.
///
/// # Errors
/// As [`record`], or when the file cannot be written.
pub fn record_to(scenario: &Scenario, client: &Client<'_>, dir: &Path) -> Result<PathBuf> {
    let recording = assemble(record(scenario, client)?);
    let file = dir.join(format!("{}.json", scenario.name));
    if scenario.deterministic {
        fixtures::write(&file, &recording)?;
    } else {
        // 200 runs of one step: compact keeps fixtures/sched/recorded under its 5 MB budget.
        std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
        std::fs::write(&file, format!("{recording}\n"))
            .with_context(|| format!("writing {}", file.display()))?;
    }
    Ok(file)
}
