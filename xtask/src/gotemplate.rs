//! Golden outputs for `ronin-gotemplate` from Go's own `text/template`.
//!
//! Case files in `fixtures/gotemplate/cases/*.toml` are rendered by the Go
//! harness in `devenv/gotemplate-harness`; the results are stored in
//! `fixtures/gotemplate/golden.json`, which the Rust conformance test compares
//! against. `--check` regenerates and fails if the stored goldens differ, so
//! they can never drift from Go.

use std::io::Write as _;
use std::path::Path;
use std::process::{Command, Stdio};

use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::Value;

/// Case files, relative to the workspace root.
pub const CASES_DIR: &str = "fixtures/gotemplate/cases";
/// Golden output file, relative to the workspace root.
pub const GOLDEN: &str = "fixtures/gotemplate/golden.json";
/// Go harness module, relative to the workspace root.
pub const HARNESS: &str = "devenv/gotemplate-harness";

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CaseFile {
    case: Vec<Case>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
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

/// A case as the harness reads it.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct HarnessCase {
    /// `<file stem>/<case name>`.
    pub name: String,
    /// Template source.
    pub template: String,
    /// Data as JSON (null when absent).
    pub data: Value,
    /// Named Go struct fixture instead of JSON data.
    pub fixture: String,
    /// `missingkey` option.
    pub missingkey: String,
    /// Custom delimiters.
    pub delims: Vec<String>,
    /// Register the harness's custom functions.
    pub funcs: bool,
}

/// Loads all case files under `root`.
///
/// # Errors
/// Fails on unreadable or invalid files, invalid JSON data or duplicate names.
pub fn load_cases(root: &Path) -> Result<Vec<HarnessCase>> {
    let dir = root.join(CASES_DIR);
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .filter(|p| p.extension().is_some_and(|e| e == "toml"))
        .collect();
    files.sort();
    let mut cases = Vec::new();
    for file in files {
        let stem = file
            .file_stem()
            .map(|s| s.to_string_lossy().into_owned())
            .unwrap_or_default();
        let text = std::fs::read_to_string(&file)
            .with_context(|| format!("reading {}", file.display()))?;
        let parsed: CaseFile =
            toml::from_str(&text).with_context(|| format!("parsing {}", file.display()))?;
        for case in parsed.case {
            let name = format!("{stem}/{}", case.name);
            let data = match &case.data {
                Some(json) => serde_json::from_str(json)
                    .with_context(|| format!("{name}: invalid JSON data"))?,
                None => Value::Null,
            };
            if cases.iter().any(|c: &HarnessCase| c.name == name) {
                bail!("duplicate case name {name}");
            }
            cases.push(HarnessCase {
                name,
                template: case.template,
                data,
                fixture: case.fixture.unwrap_or_default(),
                missingkey: case.missingkey.unwrap_or_default(),
                delims: case.delims.unwrap_or_default(),
                funcs: case.funcs,
            });
        }
    }
    Ok(cases)
}

/// Runs the Go harness.
pub trait Go {
    /// Feeds `input` (JSON cases) to the harness and returns its stdout.
    ///
    /// # Errors
    /// Fails if Go cannot run or the harness fails.
    fn run(&self, harness: &Path, input: &str) -> Result<String>;
}

/// Runs `<program> run .` in the harness directory (the program is `go` in practice).
pub struct GoCommand {
    /// The Go executable.
    pub program: std::ffi::OsString,
}

impl Default for GoCommand {
    fn default() -> Self {
        Self {
            program: "go".into(),
        }
    }
}

impl Go for GoCommand {
    fn run(&self, harness: &Path, input: &str) -> Result<String> {
        let mut child = Command::new(&self.program)
            .args(["run", "."])
            .current_dir(harness)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .context("running go (is the Go toolchain installed? use the dev image)")?;
        // A harness that exits before reading all its input closes the pipe.
        // Its exit status and stderr say why, so they decide; an input it
        // did not get makes it fail or answer with invalid JSON, which
        // `generate` rejects.
        let _ = child
            .stdin
            .take()
            .context("go stdin")?
            .write_all(input.as_bytes());
        let output = child.wait_with_output()?;
        if !output.status.success() {
            bail!(
                "go harness failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            );
        }
        Ok(String::from_utf8_lossy(&output.stdout).into_owned())
    }
}

/// Renders all cases with Go and returns the golden file content.
///
/// # Errors
/// Fails if cases cannot be loaded or the harness fails or returns invalid JSON.
pub fn generate(root: &Path, go: &dyn Go) -> Result<String> {
    let cases = load_cases(root)?;
    let input = serde_json::to_string(&cases)?;
    let raw = go.run(&root.join(HARNESS), &input)?;
    let parsed: Value = serde_json::from_str(&raw).context("harness returned invalid JSON")?;
    let mut text = serde_json::to_string_pretty(&parsed)?;
    text.push('\n');
    Ok(text)
}

/// Writes the goldens, or with `check` compares them. Returns a status line.
///
/// # Errors
/// Fails on harness errors, or with `check` when the stored goldens differ.
pub fn run(root: &Path, go: &dyn Go, check: bool) -> Result<String> {
    let golden = generate(root, go)?;
    let path = root.join(GOLDEN);
    let cases =
        serde_json::from_str::<serde_json::Map<String, Value>>(&golden).map_or(0, |m| m.len());
    if check {
        let stored = std::fs::read_to_string(&path).unwrap_or_default();
        if stored != golden {
            bail!("{GOLDEN} is out of date; run `cargo xtask gotemplate-golden`");
        }
        return Ok(format!("gotemplate-golden: up to date ({cases} cases)"));
    }
    std::fs::write(&path, golden).with_context(|| format!("writing {}", path.display()))?;
    Ok(format!("gotemplate-golden: wrote {cases} cases"))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Echoes one result per case: output = template, no error.
    struct Echo;

    impl Go for Echo {
        fn run(&self, _harness: &Path, input: &str) -> Result<String> {
            let cases: Vec<Value> = serde_json::from_str(input)?;
            let out: serde_json::Map<String, Value> = cases
                .iter()
                .map(|c| {
                    (
                        c["name"].as_str().unwrap_or_default().to_owned(),
                        serde_json::json!({"output": c["template"], "error": null}),
                    )
                })
                .collect();
            Ok(serde_json::to_string(&out)?)
        }
    }

    struct Broken(&'static str);

    impl Go for Broken {
        fn run(&self, _harness: &Path, _input: &str) -> Result<String> {
            if self.0.is_empty() {
                bail!("go missing");
            }
            Ok(self.0.to_owned())
        }
    }

    fn workspace(files: &[(&str, &str)]) -> tempfile::TempDir {
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir_all(dir.path().join(CASES_DIR)).unwrap();
        for (name, text) in files {
            std::fs::write(dir.path().join(CASES_DIR).join(name), text).unwrap();
        }
        dir
    }

    const A: &str = "[[case]]\nname = \"x\"\ntemplate = \"{{.}}\"\ndata = '[1, 2]'\nmissingkey = \"error\"\ndelims = [\"<\", \">\"]\nfuncs = true\n";
    const B: &str = "[[case]]\nname = \"y\"\ntemplate = \"t\"\nfixture = \"job\"\n";

    #[test]
    fn loads_cases_with_prefixed_names_and_defaults() {
        let dir = workspace(&[("b.toml", B), ("a.toml", A), ("notes.txt", "ignored")]);
        let cases = load_cases(dir.path()).unwrap();
        assert_eq!(cases.len(), 2);
        assert_eq!(
            cases[0],
            HarnessCase {
                name: "a/x".into(),
                template: "{{.}}".into(),
                data: serde_json::json!([1, 2]),
                fixture: String::new(),
                missingkey: "error".into(),
                delims: vec!["<".into(), ">".into()],
                funcs: true,
            }
        );
        assert_eq!(
            (
                cases[1].name.as_str(),
                cases[1].fixture.as_str(),
                &cases[1].data
            ),
            ("b/y", "job", &Value::Null)
        );
    }

    #[test]
    fn invalid_cases_are_rejected() {
        let dup = workspace(&[("a.toml", &format!("{A}{A}"))]);
        assert!(
            load_cases(dup.path())
                .unwrap_err()
                .to_string()
                .contains("duplicate case name a/x")
        );
        let bad_json = workspace(&[(
            "a.toml",
            "[[case]]\nname = \"x\"\ntemplate = \"\"\ndata = '{'\n",
        )]);
        assert!(
            load_cases(bad_json.path())
                .unwrap_err()
                .to_string()
                .contains("invalid JSON data")
        );
        let unreadable = workspace(&[]);
        std::fs::write(
            unreadable.path().join(CASES_DIR).join("bad.toml"),
            [0xff, 0xfe],
        )
        .unwrap();
        assert!(load_cases(unreadable.path()).is_err());
        let bad_toml = workspace(&[("a.toml", "[[case]]\nnope = 1\n")]);
        assert!(load_cases(bad_toml.path()).is_err());
        assert!(load_cases(Path::new("/nonexistent")).is_err());
    }

    #[test]
    fn writes_and_checks_goldens() {
        let dir = workspace(&[("a.toml", A)]);
        assert!(
            run(dir.path(), &Echo, true)
                .unwrap_err()
                .to_string()
                .contains("out of date")
        );
        assert_eq!(
            run(dir.path(), &Echo, false).unwrap(),
            "gotemplate-golden: wrote 1 cases"
        );
        let golden = std::fs::read_to_string(dir.path().join(GOLDEN)).unwrap();
        assert!(golden.contains("\"a/x\""), "{golden}");
        assert!(golden.ends_with("}\n"), "{golden}");
        assert_eq!(
            run(dir.path(), &Echo, true).unwrap(),
            "gotemplate-golden: up to date (1 cases)"
        );
    }

    #[test]
    fn harness_failures_are_reported() {
        let dir = workspace(&[("a.toml", A)]);
        assert!(
            run(dir.path(), &Broken(""), false)
                .unwrap_err()
                .to_string()
                .contains("go missing")
        );
        assert!(
            run(dir.path(), &Broken("not json"), false)
                .unwrap_err()
                .to_string()
                .contains("invalid JSON")
        );
        std::fs::remove_dir_all(dir.path().join("fixtures")).unwrap();
        assert!(run(dir.path(), &Echo, false).is_err());
    }

    #[test]
    fn go_command_reports_missing_harness() {
        let dir = tempfile::tempdir().unwrap();
        assert!(
            GoCommand::default()
                .run(&dir.path().join("missing"), "[]")
                .is_err()
        );

        // Stand-ins for `go`: one echoes stdin, one fails.
        let script = |name: &str, body: &str| {
            use std::os::unix::fs::PermissionsExt;
            let path = dir.path().join(name);
            std::fs::write(&path, format!("#!/bin/sh\n{body}\n")).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
            GoCommand {
                program: path.into_os_string(),
            }
        };
        assert_eq!(
            script("echo-go", "cat").run(dir.path(), "[1]").unwrap(),
            "[1]"
        );
        let err = script("bad-go", "echo oops >&2; exit 3")
            .run(dir.path(), "[]")
            .unwrap_err();
        assert_eq!(err.to_string(), "go harness failed: oops");
        // A harness that fails before reading its input: the failure is
        // reported, not the broken pipe of an input larger than the pipe.
        let big = "x".repeat(1 << 20);
        let err = script("early-go", "echo oops >&2; exit 3")
            .run(dir.path(), &big)
            .unwrap_err();
        assert_eq!(err.to_string(), "go harness failed: oops");
    }
}
