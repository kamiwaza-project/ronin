//! Black-box CLI fixture recording (spec 02 §3, CR-2; spec 08 §5 `compat-cli`).
//!
//! The reference `nomad` binary runs inside the reference container and
//! talks to its agent through a recording proxy (`fixtures cli-proxy`). The
//! proxy forwards every request unchanged and appends one JSON line per
//! exchange to a log. `PUT /__step/<name>` marks the start of a step in the
//! log, after running the step's `setup` API calls against the agent; those
//! calls are API scenario steps ([`fixtures::Step`]) with the same `wait`
//! rules, and they do not pass through the proxy.
//!
//! `fixtures/cli/record.sh` runs the commands `fixtures cli-plan` prints,
//! which save each step's stdout, stderr and exit code. `fixtures
//! cli-assemble` joins them with the proxy log and normalises the result
//! with [`normalize_cli`].
//!
//! ```toml
//! name = "cli-lists"
//! [[step]]
//! name = "eval-list-json"
//! args = ["eval", "list", "-json"]
//! env = { NOMAD_CLI_SHOW_HINTS = "0" }
//! [[step.setup]]
//! name = "settled"
//! path = "/v1/evaluations"
//! wait = { pointer = "/0/Status", equals = "complete" }
//! ```

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write as _;
use std::io::{BufRead, BufReader, Write};
use std::net::{TcpListener, TcpStream};
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex, PoisonError, mpsc};
use std::time::Duration;

use anyhow::{Context, Result, bail};
use regex::Regex;
use serde::Deserialize;
use serde_json::{Map, Value, json};

use kiyome_xtask::fixtures::{self, Normalize, UUID, compile};

/// A recorded sequence of CLI invocations.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliScenario {
    /// Name; also the output file name.
    pub name: String,
    /// What the scenario covers.
    #[serde(default)]
    pub description: String,
    /// The compose profile `record.sh` starts for it; `reference` when
    /// unset (`reference-cluster`: three servers, two clients).
    pub profile: Option<String>,
    /// Rules for the JSON bodies of the exchanges, applied before
    /// [`normalize_cli`]: `volatile_keys` and `time_keys`; `index_keys`
    /// ranks raft indexes over the whole recording, as numbers (see
    /// `IndexRanks`). UUIDs and addresses are always left to [`normalize_cli`].
    #[serde(default)]
    pub normalize: Normalize,
    /// Keys whose values are Go maps: their members come in random order,
    /// so the members of an object under one of these keys are sorted, in
    /// bodies and in stdout. Every other object keeps its order as printed.
    #[serde(default)]
    pub map_keys: Vec<String>,
    /// Keys whose numbers are measured and differ between runs (an
    /// allocation's placement time, a process's memory): they become `0`
    /// in bodies and in JSON stdout; the text the CLI derives from them is
    /// left to [`normalize_cli`].
    #[serde(default)]
    pub measured_keys: Vec<String>,
    /// Invocations, in order.
    #[serde(rename = "step")]
    pub steps: Vec<CliStep>,
}

/// One invocation of the reference CLI.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CliStep {
    /// Step name: `[A-Za-z0-9_.-]+`.
    pub name: String,
    /// Arguments after `nomad`. `${name}` stands for a value captured by a
    /// setup call of this or an earlier step, `${name:N}` for its first N
    /// characters (IDs the agent picks).
    #[serde(default)]
    pub args: Vec<String>,
    /// Extra environment variables.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// The step prints a usage text (help text is outside compatibility):
    /// a replay compares stderr and the exit code only.
    #[serde(default)]
    pub usage: bool,
    /// Do not point `NOMAD_ADDR` at the proxy: the step brings its own
    /// address (an unreachable or malformed one).
    #[serde(default)]
    pub address_override: bool,
    /// API calls made against the agent before the step, not recorded.
    #[serde(default)]
    pub setup: Vec<fixtures::Step>,
    /// A second CLI call made while the step runs, not recorded.
    pub alongside: Option<Alongside>,
}

/// A CLI call that runs `after` seconds into its step, in the background,
/// with no `NOMAD_ADDR` (its arguments name the agent, so it bypasses the
/// proxy); its output goes to `<raw>/<step>.alongside`. The arguments are
/// literal: captured values are not filled in.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Alongside {
    /// Seconds after the step starts.
    pub after: u64,
    /// Arguments after `nomad`.
    pub args: Vec<String>,
}

pub(crate) static STEP_NAME: LazyLock<Regex> = LazyLock::new(|| compile(r"^[A-Za-z0-9_.-]+$"));
static VAR: LazyLock<Regex> =
    LazyLock::new(|| compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)(?::(\d+))?\}"));

/// Whether a step's arguments name captured values.
fn has_vars(args: &[String]) -> bool {
    args.iter().any(|a| VAR.is_match(a))
}

/// Puts captured values in place of `${name}` and `${name:N}` in an argument.
fn resolve(arg: &str, vars: &BTreeMap<String, String>) -> Result<String> {
    let mut missing = None;
    let out = VAR.replace_all(arg, |c: &regex::Captures<'_>| {
        let Some(value) = vars.get(&c[1]) else {
            missing = Some(c[1].to_owned());
            return String::new();
        };
        match c.get(2).and_then(|n| n.as_str().parse().ok()) {
            Some(n) => value.chars().take(n).collect(),
            None => value.clone(),
        }
    });
    if let Some(name) = missing {
        bail!("no captured value {name:?}");
    }
    Ok(out.into_owned())
}

impl CliScenario {
    /// Loads a scenario file and checks its name and step names.
    ///
    /// # Errors
    /// Fails if the file cannot be read or parsed, the scenario name is not
    /// `[A-Za-z0-9_.-]+` or is `.` or `..`, or a step name is not
    /// `[A-Za-z0-9_.-]+` or repeats.
    pub fn load(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let scenario: Self =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        // The name becomes the output file name.
        if !STEP_NAME.is_match(&scenario.name) || matches!(scenario.name.as_str(), "." | "..") {
            bail!(
                "scenario name {:?} is not [A-Za-z0-9_.-]+ (nor . or ..)",
                scenario.name
            );
        }
        let mut seen = std::collections::BTreeSet::new();
        for step in &scenario.steps {
            if !STEP_NAME.is_match(&step.name) {
                bail!("step name {:?} is not [A-Za-z0-9_.-]+", step.name);
            }
            if !seen.insert(step.name.as_str()) {
                bail!("step name {:?} repeats", step.name);
            }
        }
        Ok(scenario)
    }
}

// ---------------------------------------------------------------- normalise

static ID8: LazyLock<Regex> = LazyLock::new(|| compile(r"\b[0-9a-f]{8}\b"));
static RFC3339: LazyLock<Regex> = LazyLock::new(|| {
    compile(r"\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})")
});
/// Unix nanoseconds from 2001 to 2286: 19 digits starting with 1.
static UNIX_NANOS: LazyLock<Regex> = LazyLock::new(|| compile(r"\b1\d{18}\b"));
static AGO: LazyLock<Regex> =
    LazyLock::new(|| compile(r"\b(?:\d+(?:\.\d+)?(?:ns|µs|us|ms|s|m|h|d))+ ago\b"));
/// An IPv4 address, with a port after `:` or, escaped in a query, `%3A`.
static IPV4: LazyLock<Regex> =
    LazyLock::new(|| compile(r"\b\d{1,3}(?:\.\d{1,3}){3}(?:(?::|%3A)\d{1,5})?\b"));
static DIGIT: LazyLock<Regex> = LazyLock::new(|| compile(r"\d"));
/// Measured values in text (see `measured_keys`): `alloc status -verbose`'s
/// `Allocation Time`, `node status`'s `Uptime` and its `-stats` lines (a
/// CPU's `User`, `System`, `Idle`; memory `Available`, `Used`, `Free`), the
/// memory used before `/<limit>` in `Task Resources`, and the host's CPU
/// use in `node status`.
static ALLOC_TIME: LazyLock<Regex> = LazyLock::new(|| {
    compile(r"(?m)^((?:Allocation Time|Uptime|User|System|Idle|Available|Used|Free) +=) .*$")
});
static HOST_CPU: LazyLock<Regex> =
    LazyLock::new(|| compile(r"(?m)^(Host Resource Utilization\nCPU +Memory +Disk\n)\d+/"));
/// The node attribute `os.signals`: a Go set, joined in random order.
static SIGNALS: LazyLock<Regex> = LazyLock::new(|| compile(r"\bSIG[A-Z0-9]+(?:,SIG[A-Z0-9]+)+\b"));
/// `server members -verbose`'s Tags cell: a Go map joined in random order.
static TAGS: LazyLock<Regex> =
    LazyLock::new(|| compile(r"(?m)\b[a-z_]+=[^,\s]*(?:,[a-z_]+=[^,\s]*)+$"));
/// `node drain`'s line from its node watcher, which races the allocation
/// watcher's lines right after it: the line moves after them.
static DRAIN_DONE: LazyLock<Regex> = LazyLock::new(|| {
    compile(
        r#"(?m)^(\S+: Drain complete for node \S+\n)((?:\S+: (?:Alloc "|All allocations on node ).*\n)+)"#,
    )
});
static NODE_PATH: LazyLock<Regex> = LazyLock::new(|| compile(r"^/v1/node/[^/]+$"));
/// `status`'s answer to a prefix that matched in several search contexts:
/// one block per context, in Go map order (random), so the blocks are sorted.
static CONTEXT_MATCHES: LazyLock<Regex> = LazyLock::new(|| {
    compile(r"(?m)^(Multiple matches found for id .*\n)((?:\n[A-Za-z ]+:\n(?:.+\n)+)+)")
});
static SPACES: LazyLock<Regex> = LazyLock::new(|| compile(r" {2,}"));
static MEMORY_USED: LazyLock<Regex> =
    LazyLock::new(|| compile(r"\b\d+(?:\.\d+)? (?:B|KiB|MiB|GiB|TiB)/"));
/// A periodic or dispatched child job's ID: the parent's ID, `/` (or
/// `%2F`), then `periodic-<launch time>` or `dispatch-<launch time>-<random>`.
static CHILD_JOB: LazyLock<Regex> =
    LazyLock::new(|| compile(r"(periodic|dispatch)-1\d{9}(-[0-9a-f]{8})?\b"));
/// A blocking query's index (Q15).
static QUERY_INDEX: LazyLock<Regex> = LazyLock::new(|| compile(r"(?:^|&)index=(\d+)"));
/// The indexes `job plan` prints, and the job's index in the agent's answer
/// to a `-check-index` that does not match (text body and stderr).
static PLAN_INDEX: LazyLock<Regex> = LazyLock::new(|| {
    compile(r"(?:Job Modify Index: |-check-index |conflicting job modify index: )(\d+)")
});

/// The date and time a masked RFC 3339 time shows.
pub const MASKED_TIME: &str = "2000-01-01T00:00:00";
/// The fraction a masked RFC 3339 time with a fraction shows: Go drops
/// trailing zeros (`RFC3339Nano`), so the length follows the value.
pub const MASKED_FRACTION: &str = ".999999999";
/// The value masked Unix nanoseconds show (19 digits, like the times masked).
pub const MASKED_NANOS: &str = "1000000000000000000";

/// UUIDs seen so far in a recording, numbered in order of appearance.
#[derive(Debug, Default)]
pub struct IdMap {
    uuids: HashMap<String, usize>,
}

impl IdMap {
    /// The number of `uuid` (lower case), assigning the next one if new.
    pub fn uuid(&mut self, uuid: &str) -> usize {
        let next = self.uuids.len() + 1;
        *self.uuids.entry(uuid.to_ascii_lowercase()).or_insert(next)
    }

    /// The number of the first-numbered UUID starting with `prefix`.
    #[must_use]
    pub fn by_prefix(&self, prefix: &str) -> Option<usize> {
        self.uuids
            .iter()
            .filter(|(uuid, _)| uuid.starts_with(prefix))
            .map(|(_, n)| *n)
            .min()
    }
}

/// Normalises CLI output or an exchange's text.
///
/// A UUID becomes `<uuid:N>`, and an 8-character prefix of a UUID seen
/// before becomes `<id8:N>` with the same N. Times and addresses keep their
/// width and format, so that table columns and time formats stay checked:
/// an RFC 3339 time other than Go's zero time shows [`MASKED_TIME`], a
/// fraction of any length [`MASKED_FRACTION`] and its offset as it was
/// (`2026-12-20T15:18:10.12+01:00` → `2000-01-01T00:00:00.999999999+01:00`); Unix
/// nanoseconds show [`MASKED_NANOS`]; an IPv4 address outside 127.0.0.0/8,
/// with or without a port, has every digit replaced by `0`
/// (`10.89.5.2:4647` → `00.00.0.0:0000`). Relative times (`15s ago`)
/// become `<ago>`; measured values, an `Allocation Time` or `Uptime`
/// line's value, a memory amount before `/` (not in `node status`'s
/// `Allocated Resources` block: sums) and the CPU use under `Host Resource
/// Utilization`, become `<measured>`. In a block (lines between blank
/// lines) with either, every run of spaces is cut to two. A periodic or
/// dispatched child job's launch time shows `1000000000` and a dispatched
/// one's random suffix `00000000`. A comma list of signals (`os.signals`, a
/// Go set) is sorted, and so is a comma list of `key=value` pairs ending a
/// line (`server members -verbose`'s tags, a Go map), `node drain`'s `Drain complete` line moves after
/// the allocation lines right after it, and the context blocks of
/// `status`'s `Multiple matches found` are sorted.
pub fn normalize_cli(text: &str, map: &mut IdMap) -> String {
    let out = CHILD_JOB.replace_all(text, |c: &regex::Captures<'_>| {
        let suffix = if c.get(2).is_some() { "-00000000" } else { "" };
        format!("{}-1000000000{suffix}", &c[1])
    });
    let out = UUID.replace_all(&out, |c: &regex::Captures<'_>| {
        format!("<uuid:{}>", map.uuid(&c[0]))
    });
    let out = ID8.replace_all(&out, |c: &regex::Captures<'_>| {
        map.by_prefix(&c[0])
            .map_or_else(|| c[0].to_owned(), |n| format!("<id8:{n}>"))
    });
    let out = RFC3339.replace_all(&out, |c: &regex::Captures<'_>| {
        let time = &c[0];
        if time.starts_with("0001-01-01T00:00:00") {
            return time.to_owned();
        }
        let rest = time.get(MASKED_TIME.len()..).unwrap_or_default();
        let offset = rest.trim_start_matches(|c: char| c == '.' || c.is_ascii_digit());
        let fraction = if rest.len() > offset.len() {
            MASKED_FRACTION
        } else {
            ""
        };
        format!("{MASKED_TIME}{fraction}{offset}")
    });
    let out = UNIX_NANOS.replace_all(&out, MASKED_NANOS);
    let out = AGO.replace_all(&out, "<ago>");
    let out = ALLOC_TIME.replace_all(&out, "$1 <measured>");
    let out = HOST_CPU.replace_all(&out, "${1}<measured>/");
    let out = SIGNALS.replace_all(&out, |c: &regex::Captures<'_>| {
        let mut signals: Vec<&str> = c[0].split(',').collect();
        signals.sort_unstable();
        signals.join(",")
    });
    let out = TAGS.replace_all(&out, |c: &regex::Captures<'_>| {
        let mut tags: Vec<&str> = c[0].split(',').collect();
        tags.sort_unstable();
        tags.join(",")
    });
    let out = DRAIN_DONE.replace_all(&out, "$2$1");
    let out = CONTEXT_MATCHES.replace_all(&out, |c: &regex::Captures<'_>| {
        let mut blocks: Vec<&str> = c[2].trim_matches('\n').split("\n\n").collect();
        blocks.sort_unstable();
        format!("{}\n{}\n", &c[1], blocks.join("\n\n"))
    });
    // A relative time's or measured value's width varies, and with it the
    // padding of its table or key block: there, runs of spaces are cut to two.
    let out = out
        .split("\n\n")
        .map(|block| {
            // `node status`'s allocated resources are sums, not measured.
            let block = if block.starts_with("Allocated Resources\n") {
                block.to_owned()
            } else {
                MEMORY_USED.replace_all(block, "<measured>/").into_owned()
            };
            if block.contains("<ago>") || block.contains("<measured>") {
                SPACES.replace_all(&block, "  ").into_owned()
            } else {
                block
            }
        })
        .collect::<Vec<_>>()
        .join("\n\n");
    IPV4.replace_all(&out, |c: &regex::Captures<'_>| {
        if c[0].starts_with("127.") {
            c[0].to_owned()
        } else {
            // `%3A` is the escaped `:`, no digits to mask.
            DIGIT.replace_all(&c[0], "0").replace("%0A", "%3A")
        }
    })
    .into_owned()
}

/// A JSON key's text decoded.
fn decoded(key: &str) -> String {
    serde_json::from_str::<String>(key).unwrap_or_default()
}

/// A JSON value that keeps the text of its scalars and keys.
#[derive(Debug)]
enum RawJson<'a> {
    Scalar(&'a str),
    Array(Vec<RawJson<'a>>),
    Object(Vec<(&'a str, RawJson<'a>)>),
}

/// A tiny JSON reader that keeps raw token text, so that re-emitting a
/// value changes nothing but its layout and member order.
struct RawParser<'a> {
    text: &'a str,
    at: usize,
}

impl<'a> RawParser<'a> {
    fn skip_ws(&mut self) {
        let rest = self.text.get(self.at..).unwrap_or_default();
        self.at += rest.len() - rest.trim_start_matches([' ', '\t', '\n', '\r']).len();
    }

    fn peek(&self) -> Option<u8> {
        self.text.as_bytes().get(self.at).copied()
    }

    fn eat(&mut self, byte: u8) -> bool {
        self.skip_ws();
        let found = self.peek() == Some(byte);
        if found {
            self.at += 1;
        }
        found
    }

    fn string(&mut self) -> Option<&'a str> {
        let start = self.at;
        let bytes = self.text.as_bytes();
        self.at += 1;
        loop {
            match bytes.get(self.at)? {
                b'\\' => self.at += 2,
                b'"' => {
                    self.at += 1;
                    return self.text.get(start..self.at);
                }
                _ => self.at += 1,
            }
        }
    }

    fn value(&mut self) -> Option<RawJson<'a>> {
        self.skip_ws();
        match self.peek()? {
            b'"' => self.string().map(RawJson::Scalar),
            b'[' => {
                self.at += 1;
                let mut items = Vec::new();
                if !self.eat(b']') {
                    loop {
                        items.push(self.value()?);
                        if self.eat(b']') {
                            break;
                        }
                        self.eat(b',').then_some(())?;
                    }
                }
                Some(RawJson::Array(items))
            }
            b'{' => {
                self.at += 1;
                let mut members = Vec::new();
                if !self.eat(b'}') {
                    loop {
                        self.skip_ws();
                        (self.peek() == Some(b'"')).then_some(())?;
                        let key = self.string()?;
                        self.eat(b':').then_some(())?;
                        members.push((key, self.value()?));
                        if self.eat(b'}') {
                            break;
                        }
                        self.eat(b',').then_some(())?;
                    }
                }
                Some(RawJson::Object(members))
            }
            _ => {
                let start = self.at;
                let rest = self.text.get(start..)?;
                let len = rest
                    .find(|c: char| matches!(c, ',' | ']' | '}') || c.is_whitespace())
                    .unwrap_or(rest.len());
                self.at += len;
                (len > 0)
                    .then(|| rest.get(..len))
                    .flatten()
                    .map(RawJson::Scalar)
            }
        }
    }
}

impl RawJson<'_> {
    /// Sorts the members of every object that is the value of a key in
    /// `map_keys` (`is_map` for this value).
    fn sort(&mut self, map_keys: &[String], is_map: bool) {
        match self {
            Self::Scalar(_) => {}
            Self::Array(items) => {
                for item in items {
                    item.sort(map_keys, false);
                }
            }
            Self::Object(members) => {
                if is_map {
                    members.sort_by_cached_key(|(k, _)| decoded(k));
                }
                for (k, v) in members.iter_mut() {
                    v.sort(map_keys, map_keys.contains(&decoded(k)));
                }
            }
        }
    }

    /// Adds to `out` every key outside `map_keys` whose object looks like a
    /// Go map: two or more members, one of them not named like an exported
    /// Go field (an ASCII capital first). Struct members are exported names.
    fn unlisted_maps(&self, map_keys: &[String], key: Option<&str>, out: &mut BTreeSet<String>) {
        match self {
            Self::Scalar(_) => {}
            Self::Array(items) => {
                for item in items {
                    item.unlisted_maps(map_keys, key, out);
                }
            }
            Self::Object(members) => {
                let decoded = |k: &str| serde_json::from_str::<String>(k).unwrap_or_default();
                if let Some(key) = key.filter(|k| !map_keys.iter().any(|m| m == k))
                    && members.len() > 1
                    && members
                        .iter()
                        .any(|(k, _)| !decoded(k).starts_with(|c: char| c.is_ascii_uppercase()))
                {
                    out.insert(key.to_owned());
                }
                for (k, v) in members {
                    v.unlisted_maps(map_keys, Some(&decoded(k)), out);
                }
            }
        }
    }

    /// See [`canonical_json`].
    fn canonical(&mut self, measured: &[String], lists: bool) {
        match self {
            Self::Scalar(_) => {}
            Self::Array(items) => {
                for v in items.iter_mut() {
                    v.canonical(measured, lists);
                }
                let keys: Option<Vec<(u64, String)>> =
                    items.iter().map(RawJson::list_key).collect();
                if let Some(keys) = keys.filter(|_| lists) {
                    let mut pairs: Vec<_> = keys.into_iter().zip(items.drain(..)).collect();
                    pairs.sort_by(|(a, _), (b, _)| a.cmp(b));
                    items.extend(pairs.into_iter().map(|(_, v)| v));
                }
            }
            Self::Object(members) => {
                for (k, v) in members.iter_mut() {
                    let number = matches!(v, Self::Scalar(s) if s.parse::<f64>().is_ok());
                    if number && measured.contains(&decoded(k)) {
                        *v = Self::Scalar("0");
                    } else {
                        v.canonical(measured, lists);
                    }
                }
            }
        }
    }

    /// The `CreateIndex` of an object whose `ID` is a UUID, and its `Name`
    /// (empty without one): allocations placed by one plan share a
    /// `CreateIndex` (Q18). Without a `CreateIndex`, 0 and the ID: the
    /// raft configuration's servers, listed in a different order per run.
    fn list_key(&self) -> Option<(u64, String)> {
        let Self::Object(members) = self else {
            return None;
        };
        let member = |name: &str| {
            members
                .iter()
                .find(|(k, _)| decoded(k) == name)
                .and_then(|(_, v)| match v {
                    Self::Scalar(s) => Some(*s),
                    _ => None,
                })
        };
        let id = serde_json::from_str::<String>(member("ID")?).ok()?;
        UUID.is_match(&id).then_some(())?;
        let Some(index) = member("CreateIndex") else {
            return Some((0, id));
        };
        let name = member("Name").map(decoded).unwrap_or_default();
        Some((index.parse().ok()?, name))
    }

    /// Writes the value compact (`indent` = `None`) or as Go's
    /// `MarshalIndent` with `indent` does.
    fn emit(&self, indent: Option<&str>, depth: usize, out: &mut String) {
        let (open, close, items): (char, char, Vec<(Option<&str>, &RawJson<'_>)>) = match self {
            Self::Scalar(s) => {
                out.push_str(s);
                return;
            }
            Self::Array(items) => ('[', ']', items.iter().map(|v| (None, v)).collect()),
            Self::Object(members) => (
                '{',
                '}',
                members.iter().map(|(k, v)| (Some(*k), v)).collect(),
            ),
        };
        out.push(open);
        for (i, (key, value)) in items.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            if let Some(indent) = indent {
                out.push('\n');
                out.push_str(&indent.repeat(depth + 1));
            }
            if let Some(key) = key {
                out.push_str(key);
                out.push(':');
                if indent.is_some() {
                    out.push(' ');
                }
            }
            value.emit(indent, depth + 1, out);
        }
        if let Some(indent) = indent.filter(|_| !items.is_empty()) {
            out.push('\n');
            out.push_str(&indent.repeat(depth));
        }
        out.push(close);
    }
}

/// Sorts the members of the Go maps in a JSON text, the objects under a key
/// in `map_keys`, keeping the text of every key and scalar: Go writes map
/// keys in random order. Struct objects keep their order as printed. Only
/// compact text and Go's four-space `MarshalIndent` layout are rewritten;
/// any other text, and trailing whitespace, stays as it is.
#[must_use]
pub fn sort_json(text: &str, map_keys: &[String]) -> String {
    rewrite_json(text, &mut |v| v.sort(map_keys, false))
}

/// [`sort_json`], and then: numbers under a key in `measured` (measured
/// values that differ between runs) become `0`; with `lists`, arrays of
/// objects whose `ID` is a UUID are sorted by `CreateIndex`, then `Name`, because the
/// agent lists them by ID, which is random (bodies only: the CLI's own
/// order is a fact).
#[must_use]
pub fn canonical_json(text: &str, map_keys: &[String], measured: &[String], lists: bool) -> String {
    rewrite_json(text, &mut |v| {
        v.sort(map_keys, false);
        v.canonical(measured, lists);
    })
}

/// Applies `f` to a JSON text in compact or Go's four-space layout, keeping
/// trailing whitespace; in other text, to each block from a line `{` to the
/// next line `}` (`job history -full`). Anything else stays as it is.
fn rewrite_json(text: &str, f: &mut dyn FnMut(&mut RawJson<'_>)) -> String {
    let body = text.trim_end();
    if let Some(mut out) = rewrite_whole(body, f) {
        out.push_str(text.get(body.len()..).unwrap_or_default());
        return out;
    }
    let lines: Vec<&str> = text.split('\n').collect();
    let mut out: Vec<String> = Vec::new();
    let mut start = None;
    for (i, line) in lines.iter().enumerate() {
        match (*line, start) {
            ("{", None) => start = Some(i),
            ("}", Some(from)) => {
                let block = lines.get(from..=i).unwrap_or_default().join("\n");
                out.push(rewrite_whole(&block, f).unwrap_or(block));
                start = None;
            }
            (_, None) => out.push((*line).to_owned()),
            (_, Some(_)) => {}
        }
    }
    if let Some(from) = start {
        out.extend(lines.iter().skip(from).map(|l| (*l).to_owned()));
    }
    out.join("\n")
}

/// `f` applied to `text` if it is exactly one JSON value in compact or Go's
/// four-space layout.
fn rewrite_whole(text: &str, f: &mut dyn FnMut(&mut RawJson<'_>)) -> Option<String> {
    let mut parser = RawParser { text, at: 0 };
    let mut value = parser.value().filter(|_| parser.at == text.len())?;
    for indent in [None, Some("    ")] {
        let mut same = String::new();
        value.emit(indent, 0, &mut same);
        if same == text {
            f(&mut value);
            let mut out = String::new();
            value.emit(indent, 0, &mut out);
            return Some(out);
        }
    }
    None
}

/// The keys outside `map_keys` whose objects in a JSON text look like Go
/// maps (see [`RawJson::unlisted_maps`]); none for text that is no JSON.
#[must_use]
pub fn unlisted_maps(text: &str, map_keys: &[String]) -> BTreeSet<String> {
    let mut out = BTreeSet::new();
    let mut parser = RawParser { text, at: 0 };
    if let Some(value) = parser.value() {
        value.unlisted_maps(map_keys, None, &mut out);
    }
    out
}

/// Applies the scenario's JSON rules to a body that parses as JSON; any
/// other body, or one the rules leave alone, is returned as it is.
fn normalize_body(body: &str, rules: &Normalize) -> String {
    let Ok(mut value) = serde_json::from_str::<Value>(body) else {
        return body.to_owned();
    };
    let original = value.clone();
    let rules = Normalize {
        time_keys: rules.time_keys.clone(),
        volatile_keys: rules.volatile_keys.clone(),
        keep_uuids: true,
        ..Normalize::default()
    };
    fixtures::normalize(&mut value, &rules);
    if value == original {
        body.to_owned()
    } else {
        value.to_string()
    }
}

// --------------------------------------------------------------------- plan

/// Quotes `s` for a POSIX shell.
#[must_use]
pub fn shell_quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', r"'\''"))
}

/// The shell commands that run a scenario's steps. They expect `mark`
/// (which announces a step to the proxy and saves its answer, the resolved
/// arguments, as `$RAW/<step>.args`), `$CONTAINER` and `$RAW` from the
/// caller, and write `$RAW/<step>.stdout`, `.stderr` and `.exit`.
#[must_use]
pub fn plan(scenario: &CliScenario, address: &str) -> String {
    let mut out = String::new();
    for step in &scenario.steps {
        let mut env = Vec::new();
        if !step.address_override {
            env.push(format!("NOMAD_ADDR={address}"));
        }
        env.extend(step.env.iter().map(|(k, v)| format!("{k}={v}")));
        let mut cmd = String::from("podman exec");
        for e in &env {
            let _ = write!(cmd, " -e {}", shell_quote(e));
        }
        cmd.push_str(" \"$CONTAINER\" nomad");
        let name = &step.name;
        if has_vars(&step.args) {
            // `mark` saved the arguments the proxy resolved, one per line.
            cmd = format!("(set -f; IFS='\n'; exec {cmd} $(cat \"$RAW/{name}.args\"))");
        } else {
            for a in &step.args {
                let _ = write!(cmd, " {}", shell_quote(a));
            }
        }
        let _ = writeln!(out, "mark {}", shell_quote(name));
        if let Some(side) = &step.alongside {
            let args: Vec<String> = side.args.iter().map(|a| shell_quote(a)).collect();
            let _ = writeln!(
                out,
                "(sleep {}; podman exec \"$CONTAINER\" nomad {} >\"$RAW/{name}.alongside\" 2>&1) & alongside=$!",
                side.after,
                args.join(" ")
            );
        }
        let _ = writeln!(
            out,
            "if {cmd} >\"$RAW/{name}.stdout\" 2>\"$RAW/{name}.stderr\"; then echo 0; else echo $?; fi >\"$RAW/{name}.exit\""
        );
        // Its own PID: the caller's shell runs the proxy in the background too.
        if step.alongside.is_some() {
            let _ = writeln!(out, "wait \"$alongside\"");
        }
    }
    out
}

// -------------------------------------------------------------------- proxy

/// The recording proxy's state.
pub struct Proxy {
    upstream: String,
    agent: ureq::Agent,
    log: Mutex<std::fs::File>,
    setup: Mutex<BTreeMap<String, Vec<fixtures::Step>>>,
    args: BTreeMap<String, Vec<String>>,
    vars: Mutex<BTreeMap<String, String>>,
    root: std::path::PathBuf,
    index_header: String,
}

/// A request as read from the client.
#[derive(Debug, Default)]
struct Request {
    method: String,
    target: String,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.as_str())
    }
}

/// A response to send back.
struct Response {
    status: u16,
    headers: Vec<(String, String)>,
    body: Vec<u8>,
}

impl Response {
    fn text(status: u16, text: &str) -> Self {
        Self {
            status,
            headers: vec![("Content-Type".into(), "text/plain".into())],
            body: text.as_bytes().to_vec(),
        }
    }
}

/// How the proxy's own failures start; `assemble` refuses them.
const PROXY_ERROR: &str = "cli-proxy: ";

/// Request and response headers a proxy does not pass on.
const HOP_BY_HOP: [&str; 7] = [
    "host",
    "connection",
    "content-length",
    "transfer-encoding",
    "keep-alive",
    "te",
    "upgrade",
];

impl Proxy {
    /// A proxy to `upstream` (`http://host:port`) that appends to `log`
    /// and runs `scenario`'s setup calls when a step is marked; their
    /// `index_above` waits read `index_header` (`[fixtures]` in xtask.toml).
    ///
    /// # Errors
    /// Fails if the log cannot be created.
    pub fn new(
        upstream: &str,
        log: &Path,
        scenario: CliScenario,
        root: &Path,
        index_header: &str,
    ) -> Result<Self> {
        std::fs::create_dir_all(log.parent().unwrap_or(log))?;
        let file =
            std::fs::File::create(log).with_context(|| format!("creating {}", log.display()))?;
        let config = ureq::Agent::config_builder()
            .http_status_as_error(false)
            .max_redirects(0)
            // Blocking queries wait up to five minutes.
            .timeout_global(Some(Duration::from_secs(600)))
            .build();
        Ok(Self {
            upstream: upstream.trim_end_matches('/').to_owned(),
            agent: ureq::Agent::new_with_config(config),
            log: Mutex::new(file),
            args: scenario
                .steps
                .iter()
                .map(|s| (s.name.clone(), s.args.clone()))
                .collect(),
            setup: Mutex::new(
                scenario
                    .steps
                    .into_iter()
                    .map(|s| (s.name, s.setup))
                    .collect(),
            ),
            vars: Mutex::default(),
            root: root.to_path_buf(),
            index_header: index_header.to_owned(),
        })
    }

    fn append(&self, line: &Value) -> Result<()> {
        let mut log = self.log.lock().unwrap_or_else(PoisonError::into_inner);
        writeln!(log, "{line}")?;
        log.flush()?;
        Ok(())
    }

    /// Answers one request. The second value is true for `PUT /__stop`.
    fn handle(&self, request: &Request) -> (Response, bool) {
        match (request.method.as_str(), request.target.as_str()) {
            ("GET", "/__ping") => (Response::text(200, "ok"), false),
            ("PUT", "/__stop") => (Response::text(200, "ok"), true),
            ("PUT", target) if target.starts_with("/__step/") => {
                let name = target.trim_start_matches("/__step/");
                match self.mark(name) {
                    Ok(args) => (Response::text(200, &args), false),
                    Err(e) => (Response::text(500, &format!("{e:#}")), false),
                }
            }
            (_, target) if target.starts_with("/__") => (Response::text(404, "unknown"), false),
            _ => (self.forward(request), false),
        }
    }

    /// Runs a step's setup calls, keeps their captured values, then starts
    /// the step in the log, with its resolved arguments if it has
    /// variables. Answers those arguments, one per line.
    fn mark(&self, name: &str) -> Result<String> {
        let steps = self
            .setup
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(name)
            .with_context(|| format!("no step {name:?} left in the scenario"))?;
        // A step without setup calls records nothing.
        let scenario = fixtures::Scenario {
            name: format!("{name}-setup"),
            description: String::new(),
            normalize: Normalize {
                keep_uuids: true,
                ..Normalize::default()
            },
            compose_profile: None,
            steps,
            root: self.root.clone(),
            index_header: self.index_header.clone(),
        };
        let recording = fixtures::record(
            &scenario,
            &self.upstream,
            &fixtures::HttpTransport::default(),
        )
        .with_context(|| format!("setup of step {name:?}"))?;
        let mut vars = self.vars.lock().unwrap_or_else(PoisonError::into_inner);
        let recorded = recording.get("steps").and_then(Value::as_array);
        for (step, rec) in scenario.steps.iter().zip(recorded.into_iter().flatten()) {
            for (var, pointer) in &step.capture {
                let body = rec.pointer("/response/body").unwrap_or(&Value::Null);
                let value = fixtures::capture(body, pointer)?;
                vars.insert(var.clone(), value);
            }
        }
        let args = self.args.get(name).map(Vec::as_slice).unwrap_or_default();
        let resolved = args
            .iter()
            .map(|a| resolve(a, &vars))
            .collect::<Result<Vec<_>>>()
            .with_context(|| format!("arguments of step {name:?}"))?;
        if has_vars(args) {
            self.append(&json!({ "step": name, "args": resolved }))?;
        } else {
            self.append(&json!({ "step": name }))?;
        }
        Ok(resolved.iter().map(|a| a.clone() + "\n").collect())
    }

    /// Forwards a request upstream and logs the exchange.
    fn forward(&self, request: &Request) -> Response {
        let (path, query) = request
            .target
            .split_once('?')
            .unwrap_or((request.target.as_str(), ""));
        let request_headers: Map<String, Value> = request
            .headers
            .iter()
            .filter(|(k, _)| !HOP_BY_HOP.contains(&k.to_ascii_lowercase().as_str()))
            .map(|(k, v)| (k.to_ascii_lowercase(), Value::String(v.clone())))
            .collect();
        let response = match self.send(request) {
            Ok(r) => r,
            Err(e) => {
                let _ = writeln!(std::io::stderr(), "{PROXY_ERROR}{e:#}");
                Response::text(502, &format!("{PROXY_ERROR}{e:#}"))
            }
        };
        let mut headers = BTreeMap::new();
        for (k, v) in &response.headers {
            headers
                .entry(k.to_ascii_lowercase())
                .and_modify(|joined: &mut String| {
                    joined.push_str(", ");
                    joined.push_str(v);
                })
                .or_insert_with(|| v.clone());
        }
        let body = fixtures::decode_body(
            headers.get("content-encoding").map(String::as_str),
            response.body.clone(),
        )
        .unwrap_or_else(|_| response.body.clone());
        let line = json!({
            "method": request.method,
            "path": path,
            "query": query,
            "request_headers": request_headers,
            "request_body": String::from_utf8_lossy(&request.body),
            "status": response.status,
            "headers": headers,
            "body": String::from_utf8_lossy(&body),
        });
        match self.append(&line) {
            Ok(()) => response,
            Err(e) => Response::text(502, &format!("{PROXY_ERROR}{e:#}")),
        }
    }

    fn send(&self, request: &Request) -> Result<Response> {
        let url = format!("{}{}", self.upstream, request.target);
        let mut builder = ureq::http::Request::builder()
            .method(request.method.as_str())
            .uri(&url);
        for (k, v) in &request.headers {
            if !HOP_BY_HOP.contains(&k.to_ascii_lowercase().as_str()) {
                builder = builder.header(k, v);
            }
        }
        let mut response = self
            .agent
            .run(builder.body(request.body.clone())?)
            .with_context(|| format!("{} {url}", request.method))?;
        let headers = response
            .headers()
            .iter()
            .filter(|(k, _)| !HOP_BY_HOP.contains(&k.as_str()))
            .map(|(k, v)| {
                (
                    k.as_str().to_owned(),
                    String::from_utf8_lossy(v.as_bytes()).into_owned(),
                )
            })
            .collect();
        let status = response.status().as_u16();
        let body = response
            .body_mut()
            .with_config()
            .limit(64 << 20)
            .read_to_vec()?;
        Ok(Response {
            status,
            headers,
            body,
        })
    }
}

/// Reads one request; `None` at the end of the connection.
fn read_request(reader: &mut dyn BufRead) -> Result<Option<Request>> {
    let mut line = String::new();
    if reader.read_line(&mut line)? == 0 {
        return Ok(None);
    }
    let mut parts = line.split_whitespace();
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        bail!("malformed request line {line:?}");
    };
    let mut request = Request {
        method: method.to_owned(),
        target: target.to_owned(),
        ..Request::default()
    };
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            bail!("connection closed in the headers");
        }
        let header = line.trim_end_matches(['\r', '\n']);
        if header.is_empty() {
            break;
        }
        let (k, v) = header
            .split_once(':')
            .with_context(|| format!("malformed header {header:?}"))?;
        request
            .headers
            .push((k.trim().to_owned(), v.trim().to_owned()));
    }
    if request
        .header("transfer-encoding")
        .is_some_and(|v| v.eq_ignore_ascii_case("chunked"))
    {
        request.body = read_chunked(reader)?;
    } else if let Some(length) = request.header("content-length") {
        let length: usize = length.parse().context("content-length")?;
        request.body = vec![0; length];
        reader.read_exact(&mut request.body)?;
    }
    Ok(Some(request))
}

fn read_chunked(reader: &mut dyn BufRead) -> Result<Vec<u8>> {
    let mut body = Vec::new();
    let mut line = String::new();
    loop {
        line.clear();
        reader.read_line(&mut line)?;
        let size = line.trim().split(';').next().unwrap_or_default();
        let size = usize::from_str_radix(size, 16).context("chunk size")?;
        let mut chunk = vec![0; size + 2];
        reader.read_exact(&mut chunk)?;
        chunk.truncate(size);
        if size == 0 {
            return Ok(body);
        }
        body.extend(chunk);
    }
}

fn write_response(out: &mut dyn Write, response: &Response) -> Result<()> {
    let reason = ureq::http::StatusCode::from_u16(response.status)
        .ok()
        .and_then(|s| s.canonical_reason())
        .unwrap_or("");
    let mut head = format!("HTTP/1.1 {} {reason}\r\n", response.status);
    for (k, v) in &response.headers {
        let _ = write!(head, "{k}: {v}\r\n");
    }
    let _ = write!(head, "Content-Length: {}\r\n\r\n", response.body.len());
    out.write_all(head.as_bytes())?;
    out.write_all(&response.body)?;
    out.flush()?;
    Ok(())
}

fn connection(stream: TcpStream, proxy: &Proxy, stop: &mpsc::Sender<()>) -> Result<()> {
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut writer = stream;
    while let Some(request) = read_request(&mut reader)? {
        let (response, stopping) = proxy.handle(&request);
        write_response(&mut writer, &response)?;
        if stopping {
            let _ = stop.send(());
        }
    }
    Ok(())
}

/// Serves `listener` until a client sends `PUT /__stop`.
///
/// # Errors
/// Fails only if the accepting thread ends without a stop.
pub fn serve(listener: TcpListener, proxy: Arc<Proxy>) -> Result<()> {
    let (stop, stopped) = mpsc::channel();
    std::thread::spawn(move || {
        for stream in listener.incoming().flatten() {
            let proxy = Arc::clone(&proxy);
            let stop = stop.clone();
            std::thread::spawn(move || connection(stream, &proxy, &stop));
        }
    });
    stopped.recv().context("the proxy stopped accepting")
}

// ----------------------------------------------------------------- assemble

/// What the CLI's own address (`NOMAD_ADDR`, the proxy) becomes in its output.
pub const CLI_ADDR: &str = "<cli-addr>";

/// Response headers a recording keeps.
const KEEP_HEADERS: [&str; 5] = [
    "content-type",
    "x-nomad-index",
    "x-nomad-knownleader",
    "x-nomad-lastcontact",
    "x-nomad-nexttoken",
];
/// Request headers a recording keeps.
const KEEP_REQUEST_HEADERS: [&str; 4] = [
    "user-agent",
    "accept-encoding",
    "x-nomad-token",
    "content-type",
];

/// Builds a recording from the proxy log and the step outputs in `raw`
/// (`<step>.stdout`, `.stderr`, `.exit`), normalised.
///
/// # Errors
/// Fails on unreadable inputs, a malformed log, a log step the scenario
/// does not have, or a scenario step the log never started.
pub fn assemble(scenario: &CliScenario, log: &str, raw: &Path, address: &str) -> Result<Value> {
    let (exchanges, resolved) = split_log(scenario, log)?;
    let ranks = IndexRanks::new(&scenario.normalize.index_keys, exchanges.values().flatten());
    let mut map = IdMap::default();
    let mut steps = Vec::new();
    let mut looks_like_maps = BTreeSet::new();
    // The second pass knows every UUID, so a short ID seen before its full
    // form (an argument, a lookup query) is normalised too.
    for _ in 0..2 {
        steps.clear();
        for step in &scenario.steps {
            let mut recorded = Vec::new();
            for entry in exchanges.get(step.name.as_str()).into_iter().flatten() {
                recorded.push(exchange(entry, scenario, &mut map, &ranks));
            }
            let read = |ext: &str| {
                let path = raw.join(format!("{}.{ext}", step.name));
                std::fs::read_to_string(&path)
                    .with_context(|| format!("reading {}", path.display()))
            };
            // The CLI's own address (the proxy's) shows in hints; a replay puts
            // its own address in its place.
            let own = |text: String| {
                if step.address_override {
                    text
                } else {
                    text.replace(address, CLI_ADDR)
                }
            };
            let (stdout, stderr) = (own(read("stdout")?), own(read("stderr")?));
            let stdout = ranks.rank(Some(&PLAN_INDEX), &stdout);
            let stdout = ranks.rank(ranks.member.as_ref(), &stdout);
            let stderr = ranks.rank(Some(&PLAN_INDEX), &stderr);
            // A failed log write leaves no exchange, only the CLI's output.
            if stdout.contains(PROXY_ERROR) || stderr.contains(PROXY_ERROR) {
                bail!("step {:?}: the proxy failed, not the agent", step.name);
            }
            let bodies = recorded.iter().flat_map(|e| {
                ["body", "request_body"]
                    .map(|k| e.get(k).and_then(Value::as_str).unwrap_or_default())
            });
            for text in bodies.chain([stdout.as_str()]) {
                looks_like_maps.extend(unlisted_maps(text, &scenario.map_keys));
            }
            let stdout =
                canonical_json(&stdout, &scenario.map_keys, &scenario.measured_keys, false);
            let stdout = normalize_cli(&stdout, &mut map);
            let stderr = normalize_cli(&stderr, &mut map);
            let exit: i64 = read("exit")?
                .trim()
                .parse()
                .with_context(|| format!("exit code of step {:?}", step.name))?;
            let mut env = Map::new();
            for (k, v) in &step.env {
                env.insert(k.clone(), Value::String(v.clone()));
            }
            // Arguments hold the agent's IDs (resolved, or fixed ones written
            // out) and addresses: normalised like output.
            let args = resolved.get(&step.name).unwrap_or(&step.args);
            let args: Vec<String> = args.iter().map(|a| normalize_cli(a, &mut map)).collect();
            steps.push(json!({
                "name": step.name,
                "args": args,
                "env": env,
                "usage": step.usage,
                "exchanges": recorded,
                "stdout": stdout,
                "stderr": stderr,
                "exit": exit,
            }));
        }
    }
    warn_unlisted_maps(&scenario.name, looks_like_maps);
    Ok(json!({ "name": scenario.name, "steps": steps }))
}

type StepExchanges<'a> = BTreeMap<&'a str, Vec<Value>>;

/// Moves a step's blocking node reads (`/v1/node/<id>?index=…`) to its
/// end: `node drain`'s monitor blocks on the node and on its allocations
/// side by side, and which answer the proxy logs first is a race.
fn node_watch_last(list: &mut [Value]) {
    list.sort_by_key(|e| {
        let text = |k: &str| e.get(k).and_then(Value::as_str).unwrap_or_default();
        NODE_PATH.is_match(text("path")) && QUERY_INDEX.is_match(text("query"))
    });
}

/// The log's exchanges per scenario step, and the resolved arguments of
/// the steps logged with them.
fn split_log<'a>(
    scenario: &'a CliScenario,
    log: &str,
) -> Result<(StepExchanges<'a>, HashMap<String, Vec<String>>)> {
    let mut exchanges: BTreeMap<&str, Vec<Value>> = BTreeMap::new();
    let mut current: Option<String> = None;
    let mut by_step: HashMap<String, Vec<Value>> = HashMap::new();
    let mut resolved: HashMap<String, Vec<String>> = HashMap::new();
    for (i, line) in log
        .lines()
        .enumerate()
        .filter(|(_, l)| !l.trim().is_empty())
    {
        let entry: Value =
            serde_json::from_str(line).with_context(|| format!("log line {}", i + 1))?;
        if let Some(step) = entry.get("step").and_then(Value::as_str) {
            if let Some(args) = entry.get("args") {
                resolved.insert(step.to_owned(), serde_json::from_value(args.clone())?);
            }
            current = Some(step.to_owned());
            by_step.entry(step.to_owned()).or_default();
            continue;
        }
        let step = current
            .as_ref()
            .with_context(|| format!("log line {}: an exchange before any step", i + 1))?;
        if let Some(body) = entry
            .get("body")
            .and_then(Value::as_str)
            .filter(|b| b.starts_with(PROXY_ERROR))
        {
            bail!(
                "log line {}: the proxy failed, not the agent: {body}",
                i + 1
            );
        }
        by_step.entry(step.clone()).or_default().push(entry);
    }
    for name in by_step.keys() {
        if !scenario.steps.iter().any(|s| &s.name == name) {
            bail!("the log has step {name:?}, which the scenario does not");
        }
    }
    for step in &scenario.steps {
        let mut list = by_step
            .remove(&step.name)
            .with_context(|| format!("the log never started step {:?}", step.name))?;
        node_watch_last(&mut list);
        exchanges.insert(step.name.as_str(), list);
    }
    Ok((exchanges, resolved))
}

/// Warns on stderr about each key of [`unlisted_maps`]: a missed Go map
/// shows otherwise only as a diff between two recordings.
fn warn_unlisted_maps(scenario: &str, keys: BTreeSet<String>) {
    for key in keys {
        let _ = writeln!(
            std::io::stderr(),
            "warning: {scenario:?}: the object under {key:?} looks like a Go map; add it to map_keys if it is one"
        );
    }
}

/// Raft indexes differ between runs when the client's writes interleave
/// differently (Q15): with `index_keys`, every index of a recording becomes
/// its ascending rank among the recording's indexes, a number still, so
/// that a replay serves it and the CLI sends it back (`index=`) as recorded.
/// Ranked are the response body members under `index_keys`, the
/// `x-nomad-index` header, `index=` in queries, the same members in `-json`
/// stdout, the indexes `job plan` prints and an index conflict's index
/// (body and stderr); 0 stays 0. Request bodies keep the user's numbers
/// (`-check-index 5`).
#[derive(Debug, Default)]
struct IndexRanks {
    member: Option<Regex>,
    ranks: BTreeMap<u64, u64>,
}

impl IndexRanks {
    fn new<'a>(keys: &[String], entries: impl Iterator<Item = &'a Value>) -> Self {
        if keys.is_empty() {
            return Self::default();
        }
        let names: Vec<String> = keys.iter().map(|k| regex::escape(k)).collect();
        // `": "` as well: `-json` stdout is indented (`"CreateIndex": 9`).
        let member = compile(&format!(r#""(?:{})": ?(\d+)"#, names.join("|")));
        let mut seen = BTreeSet::new();
        for entry in entries {
            let text = |key: &str| entry.get(key).and_then(Value::as_str).unwrap_or_default();
            let mut found = |re: &Regex, text: &str| {
                seen.extend(
                    re.captures_iter(text)
                        .filter_map(|c| c[1].parse::<u64>().ok()),
                );
            };
            found(&member, text("body"));
            found(&QUERY_INDEX, text("query"));
            let header = entry
                .pointer("/headers/x-nomad-index")
                .and_then(Value::as_str);
            seen.extend(header.and_then(|h| h.parse::<u64>().ok()));
        }
        seen.remove(&0);
        Self {
            member: Some(member),
            ranks: seen.into_iter().zip(1..).collect(),
        }
    }

    /// `text` with the index each match of `re` captures ranked.
    fn rank(&self, re: Option<&Regex>, text: &str) -> String {
        let Some(re) = re.filter(|_| !self.ranks.is_empty()) else {
            return text.to_owned();
        };
        re.replace_all(text, |c: &regex::Captures<'_>| {
            let (all, index) = (&c[0], &c[1]);
            match index.parse().ok().and_then(|i: u64| self.ranks.get(&i)) {
                Some(rank) => format!("{}{rank}", all.strip_suffix(index).unwrap_or(all)),
                None => all.to_owned(),
            }
        })
        .into_owned()
    }
}

/// One logged exchange as recorded.
fn exchange(entry: &Value, scenario: &CliScenario, map: &mut IdMap, ranks: &IndexRanks) -> Value {
    let (rules, maps) = (&scenario.normalize, scenario.map_keys.as_slice());
    let measured = scenario.measured_keys.as_slice();
    let text = |key: &str| entry.get(key).and_then(Value::as_str).unwrap_or_default();
    let mut norm = |s: &str| normalize_cli(s, map);
    let path = norm(text("path"));
    let query = norm(&ranks.rank(Some(&QUERY_INDEX), text("query")));
    let request_body = norm(&sort_json(
        &normalize_body(text("request_body"), rules),
        maps,
    ));
    let kept =
        |key: &str, keep: &[&str], norm: &mut dyn FnMut(&str) -> String| -> Map<String, Value> {
            entry
                .get(key)
                .and_then(Value::as_object)
                .into_iter()
                .flatten()
                .filter(|(k, _)| keep.contains(&k.as_str()))
                .map(|(k, v)| {
                    (
                        k.clone(),
                        Value::String(norm(v.as_str().unwrap_or_default())),
                    )
                })
                .collect()
        };
    let request_headers = kept("request_headers", &KEEP_REQUEST_HEADERS, &mut norm);
    let mut headers = kept("headers", &KEEP_HEADERS, &mut norm);
    if let Some(Value::String(index)) = headers.get_mut("x-nomad-index")
        && let Some(rank) = index.parse().ok().and_then(|i: u64| ranks.ranks.get(&i))
    {
        *index = rank.to_string();
    }
    let body = norm(&canonical_json(
        &normalize_body(
            &ranks.rank(
                Some(&PLAN_INDEX),
                &ranks.rank(ranks.member.as_ref(), text("body")),
            ),
            rules,
        ),
        maps,
        measured,
        true,
    ));
    let mut out = Map::new();
    out.insert("method".into(), text("method").into());
    out.insert("path".into(), path.into());
    out.insert("query".into(), query.into());
    out.insert("request_headers".into(), Value::Object(request_headers));
    if !request_body.is_empty() {
        out.insert("request_body".into(), request_body.into());
    }
    let status = entry.get("status").cloned().unwrap_or(Value::Null);
    out.insert("status".into(), status);
    out.insert("headers".into(), Value::Object(headers));
    out.insert("body".into(), body.into());
    Value::Object(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read as _;

    const UUID_A: &str = "70d5e321-9a4c-4b4e-8d0e-6c1f2a3b4c5d";
    const UUID_B: &str = "70d5e321-0000-4b4e-8d0e-6c1f2a3b4c5d";

    #[test]
    fn short_ids_follow_their_uuid() {
        let mut map = IdMap::default();
        assert_eq!(map.uuid(UUID_A), 1);
        assert_eq!(normalize_cli("ID  70d5e321  x", &mut map), "ID  <id8:1>  x");
        // An 8-character word that starts no UUID stays.
        assert_eq!(normalize_cli("deadbeef", &mut map), "deadbeef");
        // A second UUID with the same prefix: both full forms are told
        // apart, and the short form names the first.
        assert_eq!(
            normalize_cli(&format!("{UUID_B} {UUID_A}"), &mut map),
            "<uuid:2> <uuid:1>"
        );
        assert_eq!(normalize_cli("70d5e321", &mut map), "<id8:1>");
        assert_eq!(map.by_prefix("ffffffff"), None);
        // Upper case maps to the same number.
        assert_eq!(normalize_cli(&UUID_A.to_uppercase(), &mut map), "<uuid:1>");
    }

    #[test]
    fn ago_and_time_are_normalised() {
        let mut map = IdMap::default();
        assert_eq!(normalize_cli("Created 15s ago", &mut map), "Created <ago>");
        // Padding next to relative times is cut, in their block only.
        assert_eq!(
            normalize_cli("A    B\n9s ago    x\n\nC    D", &mut map),
            "A  B\n<ago>  x\n\nC    D"
        );
        assert_eq!(
            normalize_cli(
                "Allocation Time     = 96.625µs\n0/50 MHz  1.4 MiB/32 MiB  300 MiB",
                &mut map
            ),
            "Allocation Time  = <measured>\n0/50 MHz  <measured>/32 MiB  300 MiB"
        );
        // A header padded for a long measured cell and one padded for a
        // short cell normalise equal.
        let long =
            "CPU       Memory          Disk     Addresses\n0/50 MHz  1.4 MiB/32 MiB  300 MiB  ";
        let short = "CPU       Memory      Disk     Addresses\n0/50 MHz  0 B/32 MiB  300 MiB  ";
        assert_eq!(
            normalize_cli(long, &mut map),
            normalize_cli(short, &mut map)
        );
        assert_eq!(normalize_cli("1m5s ago|2h3m ago", &mut map), "<ago>|<ago>");
        // Times keep their width, fraction length and offset.
        assert_eq!(
            normalize_cli("2026-12-20T14:59:01Z", &mut map),
            "2000-01-01T00:00:00Z"
        );
        assert_eq!(
            normalize_cli("2026-12-20T14:59:01.123456+01:00!", &mut map),
            "2000-01-01T00:00:00.999999999+01:00!"
        );
        assert_eq!(
            normalize_cli("2026-12-20T10:34:45-05:00", &mut map),
            "2000-01-01T00:00:00-05:00"
        );
        assert_eq!(
            normalize_cli("0001-01-01T00:00:00Z", &mut map),
            "0001-01-01T00:00:00Z"
        );
        assert_eq!(
            normalize_cli(r#""CreateTime": 1766242741123456789,"#, &mut map),
            r#""CreateTime": 1000000000000000000,"#
        );
        assert_eq!(normalize_cli("ago 15 ago", &mut map), "ago 15 ago");
    }

    #[test]
    fn addresses_are_normalised() {
        let mut map = IdMap::default();
        assert_eq!(
            normalize_cli(
                "http://127.0.0.1:4646/ui and 10.89.5.2 v2.0.7 10.89.5.12:4647 address=10.89.5.2%3A4647",
                &mut map
            ),
            "http://127.0.0.1:4646/ui and 00.00.0.0 v2.0.7 00.00.0.00:0000 address=00.00.0.0%3A0000"
        );
    }

    #[test]
    fn body_rules_apply_to_json_only() {
        let rules = Normalize {
            volatile_keys: vec!["stats".into()],
            time_keys: vec!["T".into()],
            ..Normalize::default()
        };
        assert_eq!(
            normalize_body(r#"{"stats":{"a":1},"b":2}"#, &rules),
            r#"{"b":2,"stats":"<volatile>"}"#
        );
        // Untouched JSON keeps its text and key order.
        assert_eq!(
            normalize_body(r#"{"z":1, "a":2}"#, &rules),
            r#"{"z":1, "a":2}"#
        );
        assert_eq!(normalize_body("not json", &rules), "not json");
        // UUIDs are left to normalize_cli.
        let body = format!(r#"{{"T":5,"ID":"{UUID_A}"}}"#);
        assert_eq!(
            normalize_body(&body, &rules),
            format!(r#"{{"ID":"{UUID_A}","T":"<time>"}}"#)
        );
    }

    #[test]
    fn json_members_are_sorted_keeping_their_text() {
        // Go's MarshalIndent layout, with HTML escapes kept as they are.
        // Only objects under a map key are sorted; struct objects keep
        // their order as printed.
        let maps = ["b".to_owned(), "x\"y".to_owned()];
        let go = "[\n    {\n        \"b\": {\n            \"z\": [],\n            \"y\": {\n                \"q\": 1,\n                \"p\": 2\n            }\n        },\n        \"a\": \"\\u0026\",\n        \"c\": [\n            1,\n            true\n        ]\n    }\n]\n";
        assert_eq!(
            sort_json(go, &maps),
            "[\n    {\n        \"b\": {\n            \"y\": {\n                \"q\": 1,\n                \"p\": 2\n            },\n            \"z\": []\n        },\n        \"a\": \"\\u0026\",\n        \"c\": [\n            1,\n            true\n        ]\n    }\n]\n"
        );
        assert_eq!(
            sort_json(r#"{"z":1,"x\"y":{"d":"x\"y","c":null}}"#, &maps),
            r#"{"z":1,"x\"y":{"c":null,"d":"x\"y"}}"#
        );
        assert_eq!(
            sort_json(r#"{"b":[{"z":1,"y":2}]}"#, &maps),
            r#"{"b":[{"z":1,"y":2}]}"#
        );
        assert_eq!(sort_json("[]\n", &maps), "[]\n");
        assert_eq!(sort_json("7", &maps), "7");
        // Other layouts, and text that is no JSON, stay.
        for text in [
            "{\"b\": 1, \"a\": 2}",
            " {}",
            "No running jobs\n",
            "",
            "{\"a\" 1}",
            "{\"a\":1 2}",
            "[1 2]",
            "{1:2}",
            "[\"open",
            "{\"a\":1}x",
            "[,]",
        ] {
            assert_eq!(sort_json(text, &maps), text);
        }
    }

    #[test]
    fn canonical_json_fixes_random_parts() {
        let a = "70d5e321-9a4c-4b4e-8d0e-6c1f2a3b4c5d";
        let b = "10d5e321-9a4c-4b4e-8d0e-6c1f2a3b4c5d";
        let body = format!(
            r#"[{{"ID":"{a}","CreateIndex":9,"AllocationTime":5}},{{"ID":"{b}","CreateIndex":3,"AllocationTime":"x"}}]"#
        );
        let measured = vec!["AllocationTime".to_owned()];
        // Bodies: sorted by CreateIndex, measured numbers zeroed.
        assert_eq!(
            canonical_json(&body, &[], &measured, true),
            format!(
                r#"[{{"ID":"{b}","CreateIndex":3,"AllocationTime":"x"}},{{"ID":"{a}","CreateIndex":9,"AllocationTime":0}}]"#
            )
        );
        // Stdout keeps the CLI's order; IDs that are no UUIDs keep it too.
        assert!(canonical_json(&body, &[], &[], false).starts_with(&format!(r#"[{{"ID":"{a}""#)));
        let jobs = r#"[{"ID":"web","CreateIndex":9},{"ID":"a","CreateIndex":3}]"#;
        assert_eq!(canonical_json(jobs, &[], &[], true), jobs);
        for other in [r#"[1,{"ID":"x"}]"#, r#"[{"ID":{"a":1},"CreateIndex":1}]"#] {
            assert_eq!(canonical_json(other, &[], &[], true), other);
        }
        // A JSON block inside text output.
        let maps = vec!["Config".to_owned()];
        let text = "Full = JSON Job:\n{\n    \"Config\": {\n        \"b\": 1,\n        \"a\": 2\n    }\n}\n\nVersion = 0\n{\nnot json\n}\n{";
        assert_eq!(
            sort_json(text, &maps),
            "Full = JSON Job:\n{\n    \"Config\": {\n        \"a\": 2,\n        \"b\": 1\n    }\n}\n\nVersion = 0\n{\nnot json\n}\n{"
        );
    }

    #[test]
    fn lists_without_create_index_sort_by_id() {
        // The raft configuration's servers come in a different order per
        // run; their IDs are fixed (the `reference-cluster` profile).
        let body = r#"{"Servers":[{"ID":"5e000003-0000-4000-8000-000000000003","Node":"a"},{"ID":"5e000001-0000-4000-8000-000000000001","Node":"b"}]}"#;
        assert_eq!(
            canonical_json(body, &[], &[], true),
            r#"{"Servers":[{"ID":"5e000001-0000-4000-8000-000000000001","Node":"b"},{"ID":"5e000003-0000-4000-8000-000000000003","Node":"a"}]}"#
        );
    }

    #[test]
    fn same_create_index_sorts_by_name() {
        // Allocations placed by one plan share a CreateIndex (Q18).
        let a = "70d5e321-9a4c-4b4e-8d0e-6c1f2a3b4c5d";
        let b = "10d5e321-9a4c-4b4e-8d0e-6c1f2a3b4c5d";
        let c = "20d5e321-9a4c-4b4e-8d0e-6c1f2a3b4c5d";
        let body = format!(
            r#"[{{"ID":"{a}","CreateIndex":9,"Name":"web.g[1]"}},{{"ID":"{b}","CreateIndex":9,"Name":"web.g[0]"}},{{"ID":"{c}","CreateIndex":3}}]"#
        );
        assert_eq!(
            canonical_json(&body, &[], &[], true),
            format!(
                r#"[{{"ID":"{c}","CreateIndex":3}},{{"ID":"{b}","CreateIndex":9,"Name":"web.g[0]"}},{{"ID":"{a}","CreateIndex":9,"Name":"web.g[1]"}}]"#
            )
        );
    }

    #[test]
    fn raft_indexes_become_ranks() {
        // Q15: indexes differ between runs; their order over the recording
        // stays. 0 stays 0; numbers under other keys stay.
        let scenario: CliScenario = toml::from_str(
            r#"
name = "r"
step = []
[normalize]
index_keys = ["CreateIndex", "ModifyIndex", "JobModifyIndex", "Index"]
"#,
        )
        .unwrap();
        let entries = [
            json!({"method": "GET", "path": "/v1/deployment/x", "query": "index=73&stale=&reindex=3",
                "headers": {"x-nomad-index": "75"}, "request_body": r#"{"JobModifyIndex":11}"#,
                "body": r#"{"CreateIndex":9,"ModifyIndex":73,"Other":5,"Index":0,"JobModifyIndex":11}"#}),
            json!({"query": "", "headers": {"x-nomad-index": "9"}, "body": "[]"}),
        ];
        let ranks = IndexRanks::new(&scenario.normalize.index_keys, entries.iter());
        let recorded = exchange(&entries[0], &scenario, &mut IdMap::default(), &ranks);
        assert_eq!(recorded["query"], "index=3&stale=&reindex=3");
        assert_eq!(recorded["headers"]["x-nomad-index"], "4");
        assert_eq!(
            recorded["body"],
            r#"{"CreateIndex":1,"ModifyIndex":3,"Other":5,"Index":0,"JobModifyIndex":2}"#
        );
        // Request bodies hold the user's numbers (`-check-index 5`).
        assert_eq!(recorded["request_body"], r#"{"JobModifyIndex":11}"#);
        assert_eq!(
            ranks.rank(
                Some(&PLAN_INDEX),
                "Job Modify Index: 11\nnomad job run -check-index 11 x\nJob Modify Index: 0 7"
            ),
            "Job Modify Index: 2\nnomad job run -check-index 2 x\nJob Modify Index: 0 7"
        );
        // cli-phase1-flags/job-inspect-json: indented -json stdout.
        assert_eq!(
            ranks.rank(
                ranks.member.as_ref(),
                "{\n    \"ModifyIndex\": 73,\n    \"Other\": 73\n}"
            ),
            "{\n    \"ModifyIndex\": 3,\n    \"Other\": 73\n}"
        );
        // cli-phase1-flags/scale-check-index: the agent names the job's index.
        assert_eq!(
            ranks.rank(
                Some(&PLAN_INDEX),
                "index 1: job exists with conflicting job modify index: 73"
            ),
            "index 1: job exists with conflicting job modify index: 3"
        );
        // Without index_keys nothing is ranked.
        let none = IndexRanks::new(&[], entries.iter());
        assert_eq!(none.rank(Some(&QUERY_INDEX), "index=73"), "index=73");
        let recorded = exchange(&entries[0], &two_steps(), &mut IdMap::default(), &none);
        assert_eq!(recorded["headers"]["x-nomad-index"], "75");
    }

    #[test]
    fn monitor_allocation_lines_keep_their_order() {
        // The reference printed the created allocation before the modified
        // one whatever the body order (cli-job-writes/scale): kept as printed.
        let mut map = IdMap::default();
        let text = "    t: Allocation \"b\" created: x\n    t: Allocation \"a\" modified: x\n";
        assert_eq!(normalize_cli(text, &mut map), text);
    }

    #[test]
    fn node_measures_are_normalised() {
        // cli-nodes/node-status: the host's uptime and CPU use are
        // measured; the allocated resources are sums, kept with their padding.
        let mut map = IdMap::default();
        let text = "Status          = ready\nUptime          = 8h59m39s\n\n\
                    Allocated Resources\nCPU          Memory         Disk\n\
                    50/4000 MHz  32 MiB/12 GiB  300 MiB/92 GiB\n\n\
                    Host Resource Utilization\nCPU           Memory          Disk\n\
                    379/4000 MHz  857 MiB/12 GiB  (overlay)\n";
        assert_eq!(
            normalize_cli(text, &mut map),
            "Status  = ready\nUptime  = <measured>\n\n\
             Allocated Resources\nCPU          Memory         Disk\n\
             50/4000 MHz  32 MiB/12 GiB  300 MiB/92 GiB\n\n\
             Host Resource Utilization\nCPU  Memory  Disk\n<measured>/4000 MHz  <measured>/12 GiB  (overlay)\n"
        );
        // cli-phase1-flags/node-status-stats: per CPU and memory, measured;
        // the CPU's name and the total stay.
        let text = "CPU    = cpu0\nUser   = 1.03%\nSystem = 3.09%\nIdle   = 89.69%\n\n\
                    Memory Stats\nTotal     = 12 GiB\nAvailable = 10 GiB\n\
                    Used      = 970 MiB\nFree      = 2.2 GiB\n";
        assert_eq!(
            normalize_cli(text, &mut map),
            "CPU  = cpu0\nUser  = <measured>\nSystem = <measured>\nIdle  = <measured>\n\n\
             Memory Stats\nTotal  = 12 GiB\nAvailable = <measured>\n\
             Used  = <measured>\nFree  = <measured>\n"
        );
    }

    #[test]
    fn signal_lists_are_sorted() {
        // The node attribute os.signals lists a Go set, in random order.
        let mut map = IdMap::default();
        assert_eq!(
            normalize_cli(r#""os.signals": "SIGTSTP,SIGABRT,SIGINT","#, &mut map),
            r#""os.signals": "SIGABRT,SIGINT,SIGTSTP","#
        );
        assert_eq!(normalize_cli("SIGINT", &mut map), "SIGINT");
    }

    #[test]
    fn tag_lists_are_sorted() {
        // server members -verbose prints a member's tags, a Go map, in random order.
        let mut map = IdMap::default();
        assert_eq!(
            normalize_cli("dc1  global  vsn=1,dc=dc1,build=2.0.7\n", &mut map),
            "dc1  global  build=2.0.7,dc=dc1,vsn=1\n"
        );
        assert_eq!(normalize_cli("a=1\n", &mut map), "a=1\n");
    }

    #[test]
    fn drain_complete_goes_last() {
        // cli-nodes/drain-monitor-alloc: the node watcher's line and the
        // allocation watcher's lines race.
        let mut map = IdMap::default();
        let text = "t: Alloc \"a\" draining\nt: Drain complete for node n\nt: Alloc \"a\" status running -> complete\nt: All allocations on node \"n\" have stopped\n";
        assert_eq!(
            normalize_cli(text, &mut map),
            "t: Alloc \"a\" draining\nt: Alloc \"a\" status running -> complete\nt: All allocations on node \"n\" have stopped\nt: Drain complete for node n\n"
        );
        let done = "t: Drain complete for node n\n";
        assert_eq!(normalize_cli(done, &mut map), done);
        // It moves past the allocation watcher's lines only.
        let early =
            "t: Drain complete for node n\nt: Ctrl-C to stop monitoring\nt: Alloc \"a\" draining\n";
        assert_eq!(
            normalize_cli(early, &mut map),
            "t: Drain complete for node n\nt: Ctrl-C to stop monitoring\nt: Alloc \"a\" draining\n"
        );
    }

    #[test]
    fn context_matches_are_sorted() {
        // cli-operator-status/status-two-contexts: Go map order.
        let mut map = IdMap::default();
        let text = "Multiple matches found for id \"ab\"\n\nNodes:\nn1\nn2\n\nJobs:\nj\n";
        assert_eq!(
            normalize_cli(text, &mut map),
            "Multiple matches found for id \"ab\"\n\nJobs:\nj\n\nNodes:\nn1\nn2\n"
        );
        let other = "Nodes:\nn\n\nJobs:\nj\n";
        assert_eq!(normalize_cli(other, &mut map), other);
    }

    #[test]
    fn node_watch_goes_last() {
        // cli-nodes/drain-monitor-alloc: the node and allocation
        // watchers block side by side; their answers race in the log.
        let ex = |path: &str, query: &str| json!({"method": "GET", "path": path, "query": query});
        let mut list = vec![
            ex("/v1/node/n", ""),
            ex("/v1/node/n/allocations", "index=31&stale="),
            ex("/v1/node/n", "index=30&stale="),
            ex("/v1/node/n/allocations", "index=33&stale="),
        ];
        node_watch_last(&mut list);
        let order: Vec<_> = list.iter().map(|e| e["query"].as_str().unwrap()).collect();
        assert_eq!(
            order,
            ["", "index=31&stale=", "index=33&stale=", "index=30&stale="]
        );
    }

    #[test]
    fn child_job_ids_are_normalised() {
        // A periodic child's ID carries its launch time, a dispatched one's
        // also a random suffix; both keep their width.
        let mut map = IdMap::default();
        assert_eq!(
            normalize_cli(
                "cron/periodic-1797800109 dispatch/dispatch-1797800109-f4a2a04a ui/jobs/dispatch%2Fdispatch-1797800017-848cb30e@default periodic-17",
                &mut map
            ),
            "cron/periodic-1000000000 dispatch/dispatch-1000000000-00000000 ui/jobs/dispatch%2Fdispatch-1000000000-00000000@default periodic-17"
        );
    }

    #[test]
    fn go_maps_outside_map_keys_are_found() {
        let maps = ["Drivers".to_owned()];
        let text = r#"{"Meta":{"b":"1","a":"2"},"Drivers":{"x":1,"y":2},"Job":{"ID":"a","Name":"b"},"One":{"k":1},"List":[{"env":{"A":"1","b":"2"}}]}"#;
        assert_eq!(
            unlisted_maps(text, &maps).into_iter().collect::<Vec<_>>(),
            ["Meta", "env"]
        );
        assert!(unlisted_maps(r#"{"a":1,"b":2}"#, &maps).is_empty());
        assert!(unlisted_maps("No running jobs\n", &maps).is_empty());
        // Writes the warning lines to stderr.
        warn_unlisted_maps("s", unlisted_maps(text, &maps));
    }

    #[test]
    fn plan_quotes_args_and_env() {
        let scenario: CliScenario = toml::from_str(
            r#"
name = "s"
[[step]]
name = "a"
args = ["eval", "list", "-t", "{{range .}}{{.ID}} {{end}}", "it's"]
env = { NOMAD_CLI_SHOW_HINTS = "0" }
[[step]]
name = "b"
address_override = true
args = ["status", "-address=http://127.0.0.1:1"]
[[step]]
name = "c"
args = ["alloc", "status", "${id:8}"]
"#,
        )
        .unwrap();
        let text = plan(&scenario, "http://proxy:4747");
        assert_eq!(
            text,
            "mark 'a'\n\
             if podman exec -e 'NOMAD_ADDR=http://proxy:4747' -e 'NOMAD_CLI_SHOW_HINTS=0' \"$CONTAINER\" nomad 'eval' 'list' '-t' '{{range .}}{{.ID}} {{end}}' 'it'\\''s' >\"$RAW/a.stdout\" 2>\"$RAW/a.stderr\"; then echo 0; else echo $?; fi >\"$RAW/a.exit\"\n\
             mark 'b'\n\
             if podman exec \"$CONTAINER\" nomad 'status' '-address=http://127.0.0.1:1' >\"$RAW/b.stdout\" 2>\"$RAW/b.stderr\"; then echo 0; else echo $?; fi >\"$RAW/b.exit\"\n\
             mark 'c'\n\
             if (set -f; IFS='\n'; exec podman exec -e 'NOMAD_ADDR=http://proxy:4747' \"$CONTAINER\" nomad $(cat \"$RAW/c.args\")) >\"$RAW/c.stdout\" 2>\"$RAW/c.stderr\"; then echo 0; else echo $?; fi >\"$RAW/c.exit\"\n"
        );
    }

    #[test]
    fn plan_runs_alongside_commands() {
        let scenario: CliScenario = toml::from_str(
            r#"
name = "s"
profile = "reference-cluster"
[[step]]
name = "a"
args = ["node", "drain", "-enable", "-yes", "cc"]
alongside = { after = 5, args = ["node", "drain", "-disable", "-yes", "cc"] }
"#,
        )
        .unwrap();
        assert_eq!(scenario.profile.as_deref(), Some("reference-cluster"));
        assert_eq!(
            plan(&scenario, "http://proxy:4747"),
            "mark 'a'\n\
             (sleep 5; podman exec \"$CONTAINER\" nomad 'node' 'drain' '-disable' '-yes' 'cc' >\"$RAW/a.alongside\" 2>&1) & alongside=$!\n\
             if podman exec -e 'NOMAD_ADDR=http://proxy:4747' \"$CONTAINER\" nomad 'node' 'drain' '-enable' '-yes' 'cc' >\"$RAW/a.stdout\" 2>\"$RAW/a.stderr\"; then echo 0; else echo $?; fi >\"$RAW/a.exit\"\n\
             wait \"$alongside\"\n"
        );
    }

    #[test]
    fn resolve_fills_captured_values() {
        let vars = BTreeMap::from([("id".to_owned(), "70d5e321-aaaa".to_owned())]);
        assert_eq!(resolve("${id}", &vars).unwrap(), "70d5e321-aaaa");
        assert_eq!(resolve("-x=${id:8}!", &vars).unwrap(), "-x=70d5e321!");
        assert_eq!(resolve("${id:99}", &vars).unwrap(), "70d5e321-aaaa");
        assert_eq!(resolve("$id {id}", &vars).unwrap(), "$id {id}");
        assert!(
            resolve("${nope}", &vars)
                .unwrap_err()
                .to_string()
                .contains("nope")
        );
        assert!(has_vars(&["a".into(), "${id}".into()]));
        assert!(!has_vars(&["a".into(), "$id".into()]));
    }

    #[test]
    fn load_checks_the_scenario_name() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.toml");
        for bad in ["../x", "a/b", "a b", ".", "..", ""] {
            std::fs::write(&path, format!("name = {bad:?}\n[[step]]\nname = \"a\"\n")).unwrap();
            let err = CliScenario::load(&path).unwrap_err().to_string();
            assert!(err.contains("scenario name"), "{bad:?}: {err}");
        }
        std::fs::write(&path, "name = \"cli-x.1_y\"\n[[step]]\nname = \"a\"\n").unwrap();
        assert!(CliScenario::load(&path).is_ok());
    }

    #[test]
    fn load_checks_step_names() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("s.toml");
        std::fs::write(&path, "name = \"s\"\n[[step]]\nname = \"a b\"\n").unwrap();
        assert!(
            CliScenario::load(&path)
                .unwrap_err()
                .to_string()
                .contains("is not")
        );
        std::fs::write(
            &path,
            "name = \"s\"\n[[step]]\nname = \"a\"\n[[step]]\nname = \"a\"\n",
        )
        .unwrap();
        assert!(
            CliScenario::load(&path)
                .unwrap_err()
                .to_string()
                .contains("repeats")
        );
        std::fs::write(
            &path,
            "name = \"s\"\n[[step]]\nname = \"a\"\nargs = [\"x\"]\n",
        )
        .unwrap();
        assert_eq!(CliScenario::load(&path).unwrap().steps.len(), 1);
        assert!(CliScenario::load(&dir.path().join("missing.toml")).is_err());
        std::fs::write(&path, "name = 1").unwrap();
        assert!(CliScenario::load(&path).is_err());
    }

    fn two_steps() -> CliScenario {
        toml::from_str(
            r#"
name = "two"
[normalize]
volatile_keys = ["stats"]
[[step]]
name = "first"
args = ["eval", "list", "-peer-address=10.89.240.11:4647", "70d5e321"]
env = { NOMAD_CLI_SHOW_HINTS = "0" }
address_override = true
[[step]]
name = "second"
args = ["status"]
usage = true
"#,
        )
        .unwrap()
    }

    fn write_outputs(dir: &Path, step: &str, stdout: &str, stderr: &str, exit: &str) {
        std::fs::write(dir.join(format!("{step}.stdout")), stdout).unwrap();
        std::fs::write(dir.join(format!("{step}.stderr")), stderr).unwrap();
        std::fs::write(dir.join(format!("{step}.exit")), exit).unwrap();
    }

    #[test]
    fn assemble_splits_exchanges_by_step() {
        let dir = tempfile::tempdir().unwrap();
        write_outputs(dir.path(), "first", "ID\n70d5e321\n", "http://p:1", "0\n");
        write_outputs(dir.path(), "second", "usage", "hint: http://p:1/ui", "1\n");
        let log = format!(
            "{}\n{}\n\n{}\n{}\n{}\n",
            json!({"step": "first"}),
            json!({"method": "GET", "path": "/v1/evaluations", "query": "", "status": 200,
                "request_headers": {"user-agent": "Go-http-client/1.1", "accept-encoding": "gzip", "x-other": "1"},
                "request_body": "",
                "headers": {"content-type": "application/json", "x-nomad-index": "7", "date": "now"},
                "body": format!(r#"[{{"ID":"{UUID_A}"}}]"#)}),
            json!({"step": "second", "args": ["status", &UUID_A[..8], "x"]}),
            json!({"method": "GET", "path": "/v1/jobs", "query": "prefix=web", "status": 200,
                "request_headers": {}, "request_body": "{}", "headers": {}, "body": "[]"}),
            json!({"method": "GET", "path": "/v1/agent/self", "query": "", "status": 200,
                "request_headers": {}, "request_body": "", "headers": {},
                "body": r#"{"stats":{"uptime":"5s"},"member":{"Addr":"10.89.5.2"}}"#}),
        );
        let rec = assemble(&two_steps(), &log, dir.path(), "http://p:1").unwrap();
        assert_eq!(
            rec,
            json!({"name": "two", "steps": [
                // Literal arguments are normalised too (fixed IDs, addresses).
                {"name": "first", "args": ["eval", "list", "-peer-address=00.00.000.00:0000", "<id8:1>"],
                 "env": {"NOMAD_CLI_SHOW_HINTS": "0"},
                 "usage": false,
                 "exchanges": [{"method": "GET", "path": "/v1/evaluations", "query": "",
                    "request_headers": {"user-agent": "Go-http-client/1.1", "accept-encoding": "gzip"},
                    "status": 200,
                    "headers": {"content-type": "application/json", "x-nomad-index": "7"},
                    "body": r#"[{"ID":"<uuid:1>"}]"#}],
                 "stdout": "ID\n<id8:1>\n", "stderr": "http://p:1", "exit": 0},
                {"name": "second", "args": ["status", "<id8:1>", "x"], "env": {}, "usage": true,
                 "exchanges": [
                    {"method": "GET", "path": "/v1/jobs", "query": "prefix=web", "request_headers": {},
                     "request_body": "{}", "status": 200, "headers": {}, "body": "[]"},
                    {"method": "GET", "path": "/v1/agent/self", "query": "", "request_headers": {},
                     "status": 200, "headers": {},
                     "body": r#"{"member":{"Addr":"00.00.0.0"},"stats":"<volatile>"}"#}],
                 "stdout": "usage", "stderr": "hint: <cli-addr>/ui", "exit": 1},
            ]})
        );
    }

    #[test]
    fn assemble_rejects_inconsistent_inputs() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = two_steps();
        let err = |log: &str| {
            format!(
                "{:#}",
                assemble(&scenario, log, dir.path(), "x").unwrap_err()
            )
        };
        assert!(err("nope").contains("log line 1"));
        assert!(err(r#"{"method":"GET"}"#).contains("before any step"));
        assert!(err(r#"{"step":"third"}"#).contains("does not"));
        assert!(err(r#"{"step":"first"}"#).contains("never started step \"second\""));
        let both = "{\"step\":\"first\"}\n{\"step\":\"second\"}\n";
        assert!(err(both).contains("first.stdout"));
        write_outputs(dir.path(), "first", "", "", "x");
        assert!(err(both).contains("exit code"));
    }

    #[test]
    fn assemble_fails_on_proxy_errors() {
        let dir = tempfile::tempdir().unwrap();
        let scenario = two_steps();
        write_outputs(dir.path(), "first", "", "", "0");
        write_outputs(dir.path(), "second", "", "", "0");
        let failed = json!({"method": "GET", "path": "/v1/jobs", "query": "", "status": 502,
            "request_headers": {}, "request_body": "", "headers": {},
            "body": "cli-proxy: GET http://up/v1/jobs: refused"});
        let log = format!(
            "{}\n{failed}\n{}\n",
            json!({"step": "first"}),
            json!({"step": "second"})
        );
        let err = format!(
            "{:#}",
            assemble(&scenario, &log, dir.path(), "x").unwrap_err()
        );
        assert!(err.contains("log line 2: the proxy failed"), "{err}");
        // A failed log write leaves no exchange, only the CLI's output.
        write_outputs(
            dir.path(),
            "second",
            "",
            "Error: 502 (cli-proxy: disk full)",
            "1",
        );
        let log = "{\"step\":\"first\"}\n{\"step\":\"second\"}\n";
        let err = format!(
            "{:#}",
            assemble(&scenario, log, dir.path(), "http://p:1").unwrap_err()
        );
        assert!(err.contains("step \"second\": the proxy failed"), "{err}");
        write_outputs(dir.path(), "second", "cli-proxy: x", "", "1");
        let err = format!(
            "{:#}",
            assemble(&scenario, log, dir.path(), "http://p:1").unwrap_err()
        );
        assert!(err.contains("the proxy failed"), "{err}");
    }

    // ------------------------------------------------------------ proxy

    /// An upstream that answers each connection's first request with a
    /// fixed gzip body and hands the request text to the test.
    fn upstream() -> (String, mpsc::Receiver<String>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = format!("http://{}", listener.local_addr().unwrap());
        let (tx, rx) = mpsc::channel();
        std::thread::spawn(move || {
            for stream in listener.incoming().flatten() {
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let request = read_request(&mut reader).unwrap().unwrap();
                let body = if request.target.starts_with("/v1/nodes") {
                    let mut gz =
                        flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                    gz.write_all(b"[\"gz\"]").unwrap();
                    gz.finish().unwrap()
                } else if request.target.starts_with("/v1/job/x") {
                    br#"{"ID":"abc123456"}"#.to_vec()
                } else {
                    b"[]".to_vec()
                };
                tx.send(format!(
                    "{} {} {:?} {}",
                    request.method,
                    request.target,
                    request.header("x-nomad-token"),
                    String::from_utf8_lossy(&request.body)
                ))
                .unwrap();
                let mut w = stream;
                let encoding = if request.target.starts_with("/v1/nodes")
                    || request.target.starts_with("/v1/bad")
                {
                    "Content-Encoding: gzip\r\n"
                } else {
                    ""
                };
                write!(
                    w,
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nX-Nomad-Index: 9\r\nVary: a\r\nVary: b\r\n{encoding}Content-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .unwrap();
                w.write_all(&body).unwrap();
            }
        });
        (addr, rx)
    }

    fn send(addr: &str, raw: &str) -> String {
        let mut stream = TcpStream::connect(addr).unwrap();
        stream.write_all(raw.as_bytes()).unwrap();
        stream.shutdown(std::net::Shutdown::Write).unwrap();
        let mut out = String::new();
        let mut bytes = Vec::new();
        stream.read_to_end(&mut bytes).unwrap();
        out.push_str(&String::from_utf8_lossy(&bytes));
        out
    }

    #[test]
    #[allow(clippy::too_many_lines)] // one proxy, every kind of request
    fn proxy_forwards_logs_and_marks_steps() {
        let (up, seen) = upstream();
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("raw/log.jsonl");
        let scenario: CliScenario = toml::from_str(
            r#"
name = "p"
[[step]]
name = "one"
[[step.setup]]
name = "register"
method = "PUT"
path = "/v1/jobs"
body = '{"Job": {}}'
expect_status = 200
[[step]]
name = "two"
[[step.setup]]
name = "read"
path = "/v1/jobs"
expect_status = 404
[[step]]
name = "three"
args = ["alloc", "${id:3}", "${id}"]
[[step.setup]]
name = "read"
path = "/v1/job/x"
capture = { id = "/ID" }
[[step]]
name = "four"
args = ["${nope}"]
"#,
        )
        .unwrap();
        let proxy = Arc::new(Proxy::new(&up, &log, scenario, dir.path(), "x-nomad-index").unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let server = {
            let proxy = Arc::clone(&proxy);
            std::thread::spawn(move || serve(listener, proxy))
        };

        let ping = send(&addr, "GET /__ping HTTP/1.1\r\nHost: x\r\n\r\n");
        assert!(ping.starts_with("HTTP/1.1 200 OK\r\n"), "{ping}");
        assert!(send(&addr, "GET /__nope HTTP/1.1\r\n\r\n").starts_with("HTTP/1.1 404 "));

        let marked = send(
            &addr,
            "PUT /__step/one HTTP/1.1\r\nContent-Length: 0\r\n\r\n",
        );
        assert!(marked.starts_with("HTTP/1.1 200 "), "{marked}");
        assert_eq!(seen.recv().unwrap(), "PUT /v1/jobs None {\"Job\": {}}");
        // A marked step's setup runs once.
        let again = send(&addr, "PUT /__step/one HTTP/1.1\r\n\r\n");
        assert!(again.starts_with("HTTP/1.1 500 "), "{again}");
        assert!(again.contains("no step"), "{again}");

        // Two requests on one connection, the second with a chunked body.
        let answer = send(
            &addr,
            "GET /v1/nodes?prefix=a HTTP/1.1\r\nHost: x\r\nUser-Agent: Go-http-client/1.1\r\nAccept-Encoding: gzip\r\nX-Nomad-Token: t\r\n\r\n\
             PUT /v1/evaluations HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n3;x=1\r\nabc\r\n2\r\nde\r\n0\r\n\r\n",
        );
        assert_eq!(answer.matches("HTTP/1.1 200 OK").count(), 2, "{answer}");
        assert!(answer.contains("content-encoding: gzip\r\n"), "{answer}");
        assert_eq!(seen.recv().unwrap(), "GET /v1/nodes?prefix=a Some(\"t\") ");
        assert_eq!(seen.recv().unwrap(), "PUT /v1/evaluations None abcde");

        // The setup's expected status does not match: the mark fails.
        let failed = send(&addr, "PUT /__step/two HTTP/1.1\r\n\r\n");
        assert!(failed.starts_with("HTTP/1.1 500 "), "{failed}");
        assert!(failed.contains("setup of step"), "{failed}");
        let _ = seen.recv().unwrap();

        // Captured values fill in the arguments, which the mark answers.
        let three = send(&addr, "PUT /__step/three HTTP/1.1\r\n\r\n");
        assert!(
            three.ends_with("\r\n\r\nalloc\nabc\nabc123456\n"),
            "{three}"
        );
        let _ = seen.recv().unwrap();
        let four = send(&addr, "PUT /__step/four HTTP/1.1\r\n\r\n");
        assert!(four.starts_with("HTTP/1.1 500 "), "{four}");
        assert!(four.contains("nope"), "{four}");

        // A body that does not decode as its encoding says is logged as sent.
        let bad = send(&addr, "GET /v1/bad HTTP/1.1\r\n\r\n");
        assert!(bad.starts_with("HTTP/1.1 200 "), "{bad}");
        let _ = seen.recv().unwrap();

        let stopped = send(&addr, "PUT /__stop HTTP/1.1\r\n\r\n");
        assert!(stopped.starts_with("HTTP/1.1 200 "));
        server.join().unwrap().unwrap();

        let text = std::fs::read_to_string(&log).unwrap();
        let lines: Vec<Value> = text
            .lines()
            .map(|l| serde_json::from_str(l).unwrap())
            .collect();
        assert_eq!(lines.len(), 5, "{text}");
        assert_eq!(lines[0], json!({"step": "one"}));
        assert_eq!(
            lines[3],
            json!({"step": "three", "args": ["alloc", "abc", "abc123456"]})
        );
        assert_eq!(lines[1]["path"], "/v1/nodes");
        assert_eq!(lines[1]["query"], "prefix=a");
        assert_eq!(lines[1]["body"], "[\"gz\"]");
        assert_eq!(lines[1]["headers"]["vary"], "a, b");
        assert_eq!(lines[1]["headers"]["x-nomad-index"], "9");
        assert_eq!(
            lines[1]["request_headers"],
            json!({"user-agent": "Go-http-client/1.1", "accept-encoding": "gzip", "x-nomad-token": "t"})
        );
        assert_eq!(lines[2]["request_body"], "abcde");
        assert_eq!(lines[2]["body"], "[]");
        assert_eq!(lines[4]["body"], "[]");
    }

    #[test]
    fn proxy_answers_502_when_the_log_fails() {
        let (up, seen) = upstream();
        let dir = tempfile::tempdir().unwrap();
        // Writes to /dev/full fail with ENOSPC (the dev container is Linux).
        let scenario: CliScenario = toml::from_str("name = \"p\"\nstep = []\n").unwrap();
        let proxy = Proxy::new(
            &up,
            Path::new("/dev/full"),
            scenario,
            dir.path(),
            "x-nomad-index",
        )
        .unwrap();
        let request = Request {
            method: "GET".into(),
            target: "/v1/jobs".into(),
            ..Request::default()
        };
        let (response, _) = proxy.handle(&request);
        assert_eq!(seen.recv().unwrap(), "GET /v1/jobs None ");
        assert_eq!(response.status, 502);
        assert!(String::from_utf8_lossy(&response.body).starts_with("cli-proxy: "));
    }

    #[test]
    fn proxy_reports_an_unreachable_upstream() {
        let closed = TcpListener::bind("127.0.0.1:0").unwrap();
        let up = format!("http://{}", closed.local_addr().unwrap());
        drop(closed);
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("log.jsonl");
        let scenario: CliScenario = toml::from_str("name = \"p\"\nstep = []\n").unwrap();
        let proxy = Proxy::new(&up, &log, scenario, dir.path(), "x-nomad-index").unwrap();
        let request = Request {
            method: "GET".into(),
            target: "/v1/jobs".into(),
            ..Request::default()
        };
        let (response, stop) = proxy.handle(&request);
        assert!(!stop);
        assert_eq!(response.status, 502);
        let line: Value =
            serde_json::from_str(std::fs::read_to_string(&log).unwrap().trim()).unwrap();
        assert_eq!(line["status"], 502);
        assert!(
            line["body"]
                .as_str()
                .unwrap()
                .starts_with("cli-proxy: GET ")
        );
        assert!(
            Proxy::new(
                &up,
                dir.path(),
                toml::from_str("name = \"p\"\nstep = []\n").unwrap(),
                dir.path(),
                "x-nomad-index"
            )
            .is_err()
        );
    }

    #[test]
    fn malformed_requests_end_the_connection() {
        let read = |raw: &str| read_request(&mut raw.as_bytes()).map(|r| r.map(|r| r.target));
        assert_eq!(read("").unwrap(), None);
        assert!(
            read("GET\r\n")
                .unwrap_err()
                .to_string()
                .contains("request line")
        );
        assert!(
            read("GET / HTTP/1.1\r\n")
                .unwrap_err()
                .to_string()
                .contains("closed")
        );
        assert!(read("GET / HTTP/1.1\r\nnocolon\r\n\r\n").is_err());
        assert!(read("GET / HTTP/1.1\r\nContent-Length: x\r\n\r\n").is_err());
        assert!(read("GET / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\nzz\r\n").is_err());
        assert_eq!(
            read("GET /a HTTP/1.1\r\n\r\n").unwrap().as_deref(),
            Some("/a")
        );
    }
}
