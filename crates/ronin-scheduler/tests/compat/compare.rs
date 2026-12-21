//! Comparing ronin with the reference (SCH-004; scheduler plan Q43–Q46).
//!
//! Per step, the reference's runs must agree with each other on counts and
//! metrics, and in a deterministic scenario on nodes too (else the
//! recording is unstable and the step is not judged).
//! ronin must then match them: per group the placed, stopped, preempted and
//! queued counts, the failed groups' metrics, and the nodes: exactly when
//! the scenario is deterministic, else as a distribution over as many
//! seeds as the reference has runs (χ², p ≥ 0.01). A difference listed in
//! the deviations is accepted; a listed one that no longer happens is
//! stale.

use std::collections::BTreeMap;
use std::path::Path;

use serde::Deserialize;

use super::chi2::homogeneity;
use super::observe::{Observed, observe_reference, observe_ronin};
use super::recording::{Recording, Step, load};

/// The p-value below which two node distributions differ.
const ALPHA: f64 = 0.01;

/// A known, accepted difference (`fixtures/sched/deviations.toml`).
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct Deviation {
    pub scenario: String,
    pub step: String,
    pub field: String,
    pub reason: String,
}

#[derive(Deserialize)]
struct Deviations {
    #[serde(default)]
    deviation: Vec<Deviation>,
}

/// One difference between the reference and ronin.
#[derive(Debug, Clone, PartialEq)]
pub struct Difference {
    pub scenario: String,
    pub step: String,
    pub field: String,
    pub reference: String,
    pub ronin: String,
}

/// The result for one recording.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Report {
    pub scenario: String,
    /// Steps at parity.
    pub passed: Vec<String>,
    pub failed: Vec<Difference>,
    pub accepted: Vec<Difference>,
    /// Listed deviations that did not happen.
    pub stale: Vec<Deviation>,
    /// Steps whose reference runs disagree with each other.
    pub unstable: Vec<String>,
}

/// Reads the deviations at `path`; none when it does not exist.
pub fn load_deviations(path: &Path) -> Result<Vec<Deviation>, String> {
    if !path.exists() {
        return Ok(Vec::new());
    }
    let text = std::fs::read_to_string(path).map_err(|e| format!("{}: {e}", path.display()))?;
    toml::from_str::<Deviations>(&text)
        .map(|d| d.deviation)
        .map_err(|e| format!("{}: {e}", path.display()))
}

/// Compares every recording (`*.json`) in `dir`, by file name; none when
/// the directory does not exist.
pub fn suite(dir: &Path, deviations: &[Deviation]) -> Result<Vec<Report>, String> {
    if !dir.exists() {
        return Ok(Vec::new());
    }
    let mut files: Vec<_> = std::fs::read_dir(dir)
        .map_err(|e| format!("{}: {e}", dir.display()))?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|x| x == "json"))
        .collect();
    files.sort();
    files
        .iter()
        .map(|f| Ok(compare(&load(f)?, deviations)))
        .collect()
}

/// Compares `rec` with ronin. See the module docs.
pub fn compare(rec: &Recording, deviations: &[Deviation]) -> Report {
    let mut report = Report {
        scenario: rec.scenario.clone(),
        ..Report::default()
    };
    let mut found = Vec::new();
    for step in &rec.steps {
        match judge(rec, step) {
            None => report.unstable.push(step.name.clone()),
            Some(diffs) => {
                let mut ok = true;
                for (field, reference, ronin) in diffs {
                    let d = Difference {
                        scenario: rec.scenario.clone(),
                        step: step.name.clone(),
                        field,
                        reference,
                        ronin,
                    };
                    let listed = deviations.iter().find(|v| {
                        (&v.scenario, &v.step, &v.field) == (&d.scenario, &d.step, &d.field)
                    });
                    if let Some(v) = listed {
                        found.push(v.clone());
                        report.accepted.push(d);
                    } else {
                        ok = false;
                        report.failed.push(d);
                    }
                }
                if ok {
                    report.passed.push(step.name.clone());
                }
            }
        }
    }
    report.stale = deviations
        .iter()
        .filter(|v| v.scenario == rec.scenario && !found.contains(v))
        .cloned()
        .collect();
    report
}

/// The differences of one step as (field, reference, ronin); `None` when
/// the reference's runs disagree (on nodes too when deterministic).
fn judge(rec: &Recording, step: &Step) -> Option<Vec<(String, String, String)>> {
    let runs: Vec<Observed> = step
        .runs
        .iter()
        .map(|r| observe_reference(step, r))
        .collect();
    let first = runs.first()?;
    if runs.iter().any(|o| {
        (&o.groups, &o.failed) != (&first.groups, &first.failed)
            || (rec.deterministic && o.nodes != first.nodes)
    }) {
        return None;
    }
    let ours = match observe_ronin(step, 1) {
        Ok(o) => o,
        Err(e) => return Some(vec![("error".into(), String::new(), e)]),
    };
    let mut diffs = Vec::new();
    let groups: std::collections::BTreeSet<&String> =
        first.groups.keys().chain(ours.groups.keys()).collect();
    for g in groups {
        let (a, b) = (
            first.groups.get(g).cloned().unwrap_or_default(),
            ours.groups.get(g).cloned().unwrap_or_default(),
        );
        for (name, x, y) in [
            ("placed", a.placed.to_string(), b.placed.to_string()),
            ("stopped", a.stopped.to_string(), b.stopped.to_string()),
            (
                "preempted",
                a.preempted.to_string(),
                b.preempted.to_string(),
            ),
            ("queued", a.queued.to_string(), b.queued.to_string()),
        ] {
            if x != y {
                diffs.push((format!("groups.{g}.{name}"), x, y));
            }
        }
    }
    let failed: std::collections::BTreeSet<&String> =
        first.failed.keys().chain(ours.failed.keys()).collect();
    for g in failed {
        let (a, b) = (first.failed.get(g), ours.failed.get(g));
        if a != b {
            diffs.push((format!("failed.{g}"), format!("{a:?}"), format!("{b:?}")));
        }
    }
    if rec.deterministic {
        if first.nodes != ours.nodes {
            diffs.push((
                "nodes".into(),
                format!("{:?}", first.nodes),
                format!("{:?}", ours.nodes),
            ));
        }
    } else {
        let reference = histogram(runs.iter().map(|o| o.nodes.as_slice()));
        let seeds = match seeded_nodes(runs.len(), |seed| observe_ronin(step, seed)) {
            Ok(seeds) => seeds,
            Err(e) => {
                diffs.push(("error".into(), String::new(), e));
                return Some(diffs);
            }
        };
        let ronin = histogram(seeds.iter().map(Vec::as_slice));
        let p = homogeneity(&reference, &ronin);
        if p < ALPHA {
            diffs.push((
                "nodes.distribution".into(),
                format!("{reference:?}"),
                format!("{ronin:?} (p = {p:.2e})"),
            ));
        }
    }
    Some(diffs)
}

/// ronin's node lists for seeds 1…`n`. The first seed that errs fails the
/// lot: dropping it would skew the χ² test.
pub fn seeded_nodes(
    n: usize,
    observe: impl Fn(u64) -> Result<Observed, String>,
) -> Result<Vec<Vec<String>>, String> {
    (1..=n as u64)
        .map(|seed| {
            observe(seed)
                .map(|o| o.nodes)
                .map_err(|e| format!("seed {seed}: {e}"))
        })
        .collect()
}

/// How often each outcome occurred: one observation per run, the run's
/// sorted node names joined by commas (placements of one run are not
/// independent, so they are not counted one by one).
pub fn histogram<'a>(runs: impl Iterator<Item = &'a [String]>) -> BTreeMap<String, u64> {
    let mut h = BTreeMap::new();
    for nodes in runs {
        *h.entry(nodes.join(",")).or_insert(0) += 1;
    }
    h
}

/// Deviations whose scenario has no report: misspelled, renamed or no
/// longer recorded.
pub fn orphaned(deviations: &[Deviation], reports: &[Report]) -> Vec<Deviation> {
    deviations
        .iter()
        .filter(|d| !reports.iter().any(|r| r.scenario == d.scenario))
        .cloned()
        .collect()
}

/// Scenarios of which no step was judged (all unstable).
pub fn unjudged(reports: &[Report]) -> Vec<String> {
    reports
        .iter()
        .filter(|r| r.passed.is_empty() && r.failed.is_empty() && r.accepted.is_empty())
        .map(|r| r.scenario.clone())
        .collect()
}
