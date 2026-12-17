//! Repository tooling invoked as `cargo xtask <command>`.
//!
//! | Command | Spec |
//! |---|---|
//! | `layers` | 03 §2: crate dependency direction and forbidden transitive deps |
//! | `coverage-gate` | 08 §3: per-crate line/branch thresholds, no ratchet-down (COV-2/3/5) |
//! | `exemptions` | 08 §3: coverage exemption register (COV-6) |
//! | `trace` | 08 §4: requirement → test traceability |
//! | `similarity` | 02 §2: clean-room similarity scanner (CR-4) |
//! | `mutation-score` | 08 §3: minimum cargo-mutants score (COV-8) |
//! | `ui-vendor` | 07 §1: vendored UI assets match `ui/vendor.lock` |
//! | `fixtures` | 02 §3, 08 §5: record and diff black-box API fixtures |
//! | `gotemplate-golden` | 06 §7: Go `text/template` goldens for `ronin-gotemplate` |
//! | `schema-check` | 02 §3, 04 §4: captured objects against `docs/protocol/schema` |
//! | `structs-gen` | 03 §2: `ronin-structs` types from `docs/protocol/schema` |

pub mod coverage;
pub mod exemptions;
pub mod fixtures;
pub mod gotemplate;
pub mod layers;
pub mod mutants;
pub mod schema;
pub mod similarity;
pub mod structs_gen;
pub mod trace;
pub mod vendor;

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};

#[derive(Debug, Parser)]
#[command(name = "xtask", about = "ronin repository tooling")]
struct Cli {
    /// Workspace root (defaults to the parent of the xtask crate).
    #[arg(long, global = true)]
    root: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Debug, Subcommand)]
enum Command {
    /// Check crate dependency layering (xtask/layers.toml).
    Layers {
        /// Read `cargo metadata` JSON from this file instead of running cargo.
        #[arg(long)]
        metadata: Option<PathBuf>,
    },
    /// Enforce per-crate coverage thresholds on a `cargo llvm-cov --json --summary-only` report.
    CoverageGate {
        /// The llvm-cov JSON report.
        #[arg(long)]
        report: PathBuf,
        /// Threshold configuration.
        #[arg(long, default_value = "coverage.toml")]
        config: PathBuf,
        /// Baseline used for the no-ratchet-down rule.
        #[arg(long, default_value = "coverage-baseline.json")]
        baseline: PathBuf,
        /// Write the current numbers as the new baseline (after the gate passes).
        #[arg(long)]
        update_baseline: bool,
        /// Read `cargo metadata` JSON from this file instead of running cargo.
        #[arg(long)]
        metadata: Option<PathBuf>,
    },
    /// Generate (or check) docs/coverage-exemptions.md.
    Exemptions {
        /// Fail if the file is out of date instead of writing it.
        #[arg(long)]
        check: bool,
    },
    /// Build the requirement traceability report.
    Trace {
        /// Output directory for trace.json and trace.html.
        #[arg(long, default_value = "target/trace")]
        out: PathBuf,
        /// Requirement IDs or ID prefixes (e.g. `DEV-`) that must have at least one test.
        #[arg(long, value_delimiter = ',')]
        require: Vec<String>,
    },
    /// Scan ronin sources for long token runs shared with a reference corpus.
    Similarity {
        /// Corpus directory (e.g. a BUSL source checkout available only to this CI job).
        #[arg(long, env = "NOMAD_CORPUS_DIR")]
        corpus: PathBuf,
        /// Minimum shared run, in tokens, that counts as a match.
        #[arg(long, default_value_t = 30)]
        min_tokens: usize,
        /// Allow-list of accepted fingerprints.
        #[arg(long, default_value = "xtask/similarity-allow.txt")]
        allow: PathBuf,
    },
    /// Enforce a minimum mutation score on cargo-mutants output.
    MutationScore {
        /// cargo-mutants `outcomes.json`.
        #[arg(long, default_value = "mutants.out/outcomes.json")]
        outcomes: PathBuf,
        /// Minimum score in percent.
        #[arg(long, default_value_t = 85.0)]
        min: f64,
    },
    /// Verify vendored UI assets against ui/vendor.lock (refresh with devenv/scripts/ui-vendor.sh).
    UiVendor,
    /// Generate (or check) Go text/template goldens for ronin-gotemplate.
    GotemplateGolden {
        /// Fail if the stored goldens differ instead of writing them.
        #[arg(long)]
        check: bool,
    },
    /// Check every captured object against the wire schema.
    SchemaCheck,
    /// Generate the ronin-structs types from the wire schema.
    StructsGen {
        /// Fail if the generated file is stale instead of writing it.
        #[arg(long)]
        check: bool,
    },
    /// Record and compare black-box API fixtures.
    Fixtures {
        #[command(subcommand)]
        command: FixturesCommand,
    },
}

#[derive(Debug, Subcommand)]
enum FixturesCommand {
    /// Replay scenarios against an agent and write normalised recordings.
    Record {
        /// Base URL of the agent, e.g. `http://127.0.0.1:4646`.
        #[arg(long)]
        target: String,
        /// Output directory.
        #[arg(long, default_value = "fixtures/api/recorded")]
        out: PathBuf,
        /// Scenario files.
        #[arg(required = true)]
        scenarios: Vec<PathBuf>,
    },
    /// Compare two recordings; fails on any difference.
    Diff {
        /// The expected recording (e.g. from the reference agent).
        expected: PathBuf,
        /// The actual recording (e.g. from ronin).
        actual: PathBuf,
        /// A scenario file: both sides are normalised with its rules first.
        #[arg(long)]
        scenario: Option<PathBuf>,
    },
}

/// Runs xtask with the given arguments. Returns the process exit code.
pub fn run<I, T>(args: I, out: &mut dyn Write, err: &mut dyn Write) -> u8
where
    I: IntoIterator<Item = T>,
    T: Into<std::ffi::OsString> + Clone,
{
    let cli = match Cli::try_parse_from(args) {
        Ok(cli) => cli,
        Err(e) => {
            let target: &mut dyn Write = if e.use_stderr() { err } else { out };
            let _ = write!(target, "{}", e.render());
            return if e.use_stderr() { 2 } else { 0 };
        }
    };
    let root = cli.root.clone().unwrap_or_else(default_root);
    match execute(cli.command, &root, out) {
        Ok(()) => 0,
        Err(e) => {
            let _ = writeln!(err, "error: {e:#}");
            1
        }
    }
}

fn default_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
}

fn execute(command: Command, root: &Path, out: &mut dyn Write) -> Result<()> {
    match command {
        Command::Layers { metadata } => {
            let metadata = metadata.map(|m| root.join(m));
            let meta = layers::Metadata::load(root, metadata.as_deref())?;
            let config = layers::Config::load(&root.join("xtask/layers.toml"))?;
            let violations = layers::check(&meta, &config);
            report_violations(out, "layers", &violations)
        }
        Command::CoverageGate {
            report,
            config,
            baseline,
            update_baseline,
            metadata,
        } => coverage_gate(
            root,
            out,
            &report,
            &config,
            &baseline,
            update_baseline,
            metadata.as_deref(),
        ),
        Command::Exemptions { check } => {
            let entries = exemptions::scan(root)?;
            let rendered = exemptions::render(&entries);
            let path = root.join(exemptions::OUTPUT);
            if check {
                let current = std::fs::read_to_string(&path).unwrap_or_default();
                if current != rendered {
                    bail!(
                        "{} is out of date; run `cargo xtask exemptions`",
                        exemptions::OUTPUT
                    );
                }
                writeln!(out, "exemptions: up to date ({} entries)", entries.len())?;
            } else {
                std::fs::write(&path, rendered)
                    .with_context(|| format!("writing {}", path.display()))?;
                writeln!(out, "exemptions: wrote {} entries", entries.len())?;
            }
            Ok(())
        }
        Command::Trace {
            out: out_dir,
            require,
        } => {
            let report = trace::build(root)?;
            let out_dir = root.join(out_dir);
            std::fs::create_dir_all(&out_dir)?;
            std::fs::write(
                out_dir.join("trace.json"),
                serde_json::to_string_pretty(&report)?,
            )?;
            std::fs::write(out_dir.join("trace.html"), trace::render_html(&report))?;
            writeln!(
                out,
                "trace: {} requirements, {} covered by tests, report in {}",
                report.requirements.len(),
                report
                    .requirements
                    .iter()
                    .filter(|r| !r.tests.is_empty())
                    .count(),
                out_dir.display()
            )?;
            report_violations(out, "trace", &trace::violations(&report, &require))
        }
        Command::Similarity {
            corpus,
            min_tokens,
            allow,
        } => {
            let allow = similarity::AllowList::load_optional(&root.join(allow))?;
            let matches = similarity::scan(root, &corpus, min_tokens, &allow)?;
            let lines: Vec<String> = matches.iter().map(ToString::to_string).collect();
            report_violations(out, "similarity", &lines)
        }
        Command::MutationScore { outcomes, min } => {
            let outcomes = mutants::Outcomes::load(&root.join(outcomes))?;
            let (summary, violations) = mutants::check(&outcomes, min);
            writeln!(out, "{summary}")?;
            report_violations(out, "mutation-score", &violations)
        }
        Command::UiVendor => report_violations(out, "ui-vendor", &vendor::check(root)?),
        Command::Fixtures { command } => fixtures_command(command, root, out),
        Command::SchemaCheck => schema_check(root, out),
        Command::StructsGen { check } => {
            writeln!(out, "{}", structs_gen::run(root, check)?)?;
            Ok(())
        }
        Command::GotemplateGolden { check } => {
            writeln!(
                out,
                "{}",
                gotemplate::run(root, &gotemplate::GoCommand::default(), check)?
            )?;
            Ok(())
        }
    }
}

fn schema_check(root: &Path, out: &mut dyn Write) -> Result<()> {
    let (lines, clean) = schema::run(root)?;
    for line in &lines {
        writeln!(out, "{line}")?;
    }
    if !clean {
        bail!("schema-check: {} finding(s)", lines.len());
    }
    writeln!(out, "schema-check: ok")?;
    Ok(())
}

fn coverage_gate(
    root: &Path,
    out: &mut dyn Write,
    report: &Path,
    config: &Path,
    baseline: &Path,
    update_baseline: bool,
    metadata: Option<&Path>,
) -> Result<()> {
    let metadata = metadata.map(|m| root.join(m));
    let meta = layers::Metadata::load(root, metadata.as_deref())?;
    let thresholds = coverage::Thresholds::load(&root.join(config))?;
    let report = coverage::Report::load(&root.join(report))?;
    let baseline_path = root.join(baseline);
    let previous = coverage::Baseline::load_optional(&baseline_path)?;
    let results = coverage::evaluate(
        &report,
        &meta.workspace_crates(),
        &thresholds,
        previous.as_ref(),
    );
    write!(out, "{}", coverage::render_table(&results))?;
    let failures: Vec<String> = results.iter().flat_map(|r| r.failures.clone()).collect();
    report_violations(out, "coverage-gate", &failures)?;
    if update_baseline {
        coverage::Baseline::from_results(&results).save(&baseline_path)?;
        writeln!(out, "baseline written to {}", baseline_path.display())?;
    }
    Ok(())
}

fn fixtures_command(command: FixturesCommand, root: &Path, out: &mut dyn Write) -> Result<()> {
    match command {
        FixturesCommand::Record {
            target,
            out: dir,
            scenarios,
        } => {
            let transport = fixtures::HttpTransport::default();
            for path in scenarios {
                let mut scenario = fixtures::Scenario::load(&root.join(&path))?;
                scenario.root = root.to_path_buf();
                let recording = fixtures::record(&scenario, &target, &transport)?;
                let file = root.join(&dir).join(format!("{}.json", scenario.name));
                fixtures::write(&file, &recording)?;
                writeln!(
                    out,
                    "recorded {} ({} steps) to {}",
                    scenario.name,
                    scenario.steps.len(),
                    file.display()
                )?;
            }
            Ok(())
        }
        FixturesCommand::Diff {
            expected,
            actual,
            scenario,
        } => {
            let expected = fixtures::read(&root.join(expected))?;
            let actual = fixtures::read(&root.join(actual))?;
            let differences = match scenario {
                Some(path) => {
                    let scenario = fixtures::Scenario::load(&root.join(path))?;
                    fixtures::compare(&expected, &actual, &scenario.normalize)
                }
                None => fixtures::diff(&expected, &actual),
            };
            report_violations(out, "fixtures diff", &differences)
        }
    }
}

fn report_violations(out: &mut dyn Write, what: &str, violations: &[String]) -> Result<()> {
    if violations.is_empty() {
        writeln!(out, "{what}: ok")?;
        return Ok(());
    }
    for v in violations {
        writeln!(out, "  - {v}")?;
    }
    bail!("{what}: {} violation(s)", violations.len())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run_args(args: &[&str]) -> (u8, String, String) {
        let mut out = Vec::new();
        let mut err = Vec::new();
        let code = run(args, &mut out, &mut err);
        (
            code,
            String::from_utf8(out).unwrap(),
            String::from_utf8(err).unwrap(),
        )
    }

    #[test]
    fn help_and_usage_errors() {
        let (code, out, _) = run_args(&["xtask", "--help"]);
        assert_eq!(code, 0);
        assert!(out.contains("coverage-gate"));
        let (code, _, err) = run_args(&["xtask", "bogus"]);
        assert_eq!(code, 2);
        assert!(err.contains("bogus"));
    }

    #[test]
    fn default_root_is_workspace() {
        assert!(default_root().join("Cargo.toml").exists());
        assert!(default_root().join("xtask").is_dir());
    }

    #[test]
    fn violations_are_listed_and_fail() {
        let mut out = Vec::new();
        assert!(report_violations(&mut out, "x", &[]).is_ok());
        let err = report_violations(&mut out, "x", &["a".into(), "b".into()]).unwrap_err();
        assert_eq!(err.to_string(), "x: 2 violation(s)");
        assert_eq!(String::from_utf8(out).unwrap(), "x: ok\n  - a\n  - b\n");
    }

    #[test]
    fn errors_are_reported_on_stderr() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().to_str().unwrap();
        let (code, _, err) = run_args(&["xtask", "--root", root, "exemptions", "--check"]);
        assert_eq!(code, 1);
        assert!(err.starts_with("error: "));
    }
}
