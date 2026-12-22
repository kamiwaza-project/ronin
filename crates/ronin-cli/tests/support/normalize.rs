//! The recordings' text normalisation, applied to ronin's output, and its
//! inverse for the fake server's answers.
//!
//! The rules are those of `docs/protocol/cli.md` ("Recording procedure"),
//! copied from the recorder because a crate cannot depend on `xtask`. Only
//! the text rules are copied: ronin prints JSON with sorted keys, so the
//! recorder's sorting of Go maps (`map_keys`) leaves ronin's output as it is,
//! and the numbers it zeroes (`measured_keys`) are served as recorded.

use std::collections::HashMap;
use std::sync::LazyLock;

use regex::{Captures, Regex};

fn compile(re: &str) -> Regex {
    Regex::new(re).unwrap()
}

static UUID: LazyLock<Regex> = LazyLock::new(|| {
    compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
});
static ID8: LazyLock<Regex> = LazyLock::new(|| compile(r"\b[0-9a-f]{8}\b"));
static RFC3339: LazyLock<Regex> = LazyLock::new(|| {
    compile(r"\b\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})")
});
static UNIX_NANOS: LazyLock<Regex> = LazyLock::new(|| compile(r"\b1\d{18}\b"));
static AGO: LazyLock<Regex> =
    LazyLock::new(|| compile(r"\b(?:\d+(?:\.\d+)?(?:ns|µs|us|ms|s|m|h|d))+ ago\b"));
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
/// `status`'s answer to a prefix that matched in several search contexts:
/// one block per context, in Go map order (random), so the blocks are sorted.
static CONTEXT_MATCHES: LazyLock<Regex> = LazyLock::new(|| {
    compile(r"(?m)^(Multiple matches found for id .*\n)((?:\n[A-Za-z ]+:\n(?:.+\n)+)+)")
});
static SPACES: LazyLock<Regex> = LazyLock::new(|| compile(r" {2,}"));
static MEMORY_USED: LazyLock<Regex> =
    LazyLock::new(|| compile(r"\b\d+(?:\.\d+)? (?:B|KiB|MiB|GiB|TiB)/"));
/// A periodic or dispatched child job's launch time and random suffix.
static CHILD_JOB: LazyLock<Regex> =
    LazyLock::new(|| compile(r"(periodic|dispatch)-1\d{9}(-[0-9a-f]{8})?\b"));

/// The date and time a masked RFC 3339 time shows.
const MASKED_TIME: &str = "2000-01-01T00:00:00";
/// The fraction a masked time with a fraction shows.
const MASKED_FRACTION: &str = ".999999999";
/// What masked Unix nanoseconds show.
const MASKED_NANOS: &str = "1000000000000000000";

/// The address the replay's output shows for the CLI's own address.
pub const CLI_ADDR: &str = "<cli-addr>";

/// UUIDs seen so far, numbered in order of appearance.
#[derive(Debug, Default)]
pub struct IdMap {
    uuids: HashMap<String, usize>,
}

impl IdMap {
    /// A map that already knows the restored UUIDs `1..=count` by their
    /// numbers, so ronin's output numbers them as the recording does.
    pub fn seeded(count: usize) -> IdMap {
        let mut map = IdMap::default();
        for n in 1..=count {
            map.uuids.insert(uuid(n), n);
        }
        map
    }

    fn uuid(&mut self, uuid: &str) -> usize {
        let next = self.uuids.len() + 1;
        *self.uuids.entry(uuid.to_ascii_lowercase()).or_insert(next)
    }

    fn by_prefix(&self, prefix: &str) -> Option<usize> {
        self.uuids
            .iter()
            .filter(|(uuid, _)| uuid.starts_with(prefix))
            .map(|(_, n)| *n)
            .min()
    }
}

/// Normalises CLI output as the recorder does (`docs/protocol/cli.md`).
pub fn normalize_cli(text: &str, map: &mut IdMap) -> String {
    let out = CHILD_JOB.replace_all(text, |c: &Captures<'_>| {
        let suffix = if c.get(2).is_some() { "-00000000" } else { "" };
        format!("{}-1000000000{suffix}", &c[1])
    });
    let out = UUID.replace_all(&out, |c: &Captures<'_>| {
        format!("<uuid:{}>", map.uuid(&c[0]))
    });
    let out = ID8.replace_all(&out, |c: &Captures<'_>| {
        map.by_prefix(&c[0])
            .map_or_else(|| c[0].to_owned(), |n| format!("<id8:{n}>"))
    });
    let out = RFC3339.replace_all(&out, |c: &Captures<'_>| {
        let time = &c[0];
        if time.starts_with("0001-01-01T00:00:00") {
            return time.to_owned();
        }
        let rest = &time[MASKED_TIME.len()..];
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
    let out = SIGNALS.replace_all(&out, |c: &Captures<'_>| {
        let mut signals: Vec<&str> = c[0].split(',').collect();
        signals.sort_unstable();
        signals.join(",")
    });
    let out = TAGS.replace_all(&out, |c: &Captures<'_>| {
        let mut tags: Vec<&str> = c[0].split(',').collect();
        tags.sort_unstable();
        tags.join(",")
    });
    let out = DRAIN_DONE.replace_all(&out, "$2$1");
    let out = CONTEXT_MATCHES.replace_all(&out, |c: &Captures<'_>| {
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
    IPV4.replace_all(&out, |c: &Captures<'_>| {
        if c[0].starts_with("127.") {
            c[0].to_owned()
        } else {
            DIGIT.replace_all(&c[0], "0").replace("%0A", "%3A")
        }
    })
    .into_owned()
}

/// The concrete UUID served for `<uuid:n>`. Each has its own first eight
/// characters, so that `<id8:n>` maps back to `n` alone.
pub fn uuid(n: usize) -> String {
    format!("{:08x}-1111-4222-8333-{n:012x}", 0xc0ff_ee00_usize + n)
}

/// The concrete time served for a masked RFC 3339 time, before its fraction
/// and offset.
const RESTORED_TIME: &str = "2026-12-20T15:18:10";
/// The fraction served for a masked fraction.
const RESTORED_FRACTION: &str = ".123456789";
/// The Unix nanoseconds served for masked ones: the same instant as
/// [`RESTORED_TIME`] and [`RESTORED_FRACTION`] in UTC.
const RESTORED_NANOS: &str = "1797779890123456789";

static MASKED_ID: LazyLock<Regex> = LazyLock::new(|| compile(r"<(uuid|id8):(\d+)>"));
static MASKED_RFC3339: LazyLock<Regex> =
    LazyLock::new(|| compile(r"2000-01-01T00:00:00(\.999999999)?(Z|[+-]\d{2}:\d{2})"));
static MASKED_UNIX_NANOS: LazyLock<Regex> = LazyLock::new(|| compile(r"\b1000000000000000000\b"));
/// A masked IPv4 address with a masked four-digit port (`00.00.0.0:0000`).
static MASKED_ADDR_PORT: LazyLock<Regex> =
    LazyLock::new(|| compile(r"\b(0{1,3}(?:\.0{1,3}){3}):0000\b"));

/// Puts concrete values in place of the masks in recorded text: UUIDs and
/// their prefixes, times (keeping fraction and offset) and Unix
/// nanoseconds. Masked addresses (`00.00.0.0`) and `<volatile>` stay.
pub fn restore(text: &str) -> String {
    let out = MASKED_ID.replace_all(text, |c: &Captures<'_>| {
        let full = uuid(c[2].parse().unwrap());
        if &c[1] == "uuid" {
            full
        } else {
            full[..8].to_owned()
        }
    });
    let out = MASKED_RFC3339.replace_all(&out, |c: &Captures<'_>| {
        let fraction = if c.get(1).is_some() {
            RESTORED_FRACTION
        } else {
            ""
        };
        format!("{RESTORED_TIME}{fraction}{}", &c[2])
    });
    MASKED_UNIX_NANOS
        .replace_all(&out, RESTORED_NANOS)
        .into_owned()
}

/// [`restore`] for a served body; there a masked four-digit port after a
/// masked address becomes 4647, the RPC port of every recorded server, so
/// that `server members` finds its leader (`/v1/status/leader` against the
/// tags `rpc_addr` and `port`, `cli-server/members`). ronin's output and
/// requests mask it again.
pub fn restore_body(text: &str) -> String {
    MASKED_ADDR_PORT
        .replace_all(&restore(text), "$1:4647")
        .into_owned()
}

/// The highest `N` of a `<uuid:N>` in `text`, 0 when there is none.
pub fn uuid_count(text: &str) -> usize {
    MASKED_ID
        .captures_iter(text)
        .filter_map(|c| c[2].parse().ok())
        .max()
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    // req: CLI-003 (the replay's normalisation matches the recorder's)
    #[test]
    fn recorded_strings_round_trip() {
        // From cli-lists: eval-list, status-time-zone, node-status-verbose,
        // eval-list-per-page, eval-list-json and the node list body.
        let recorded = [
            "<id8:4>  50        job-register  a&b<c   default    <none>   complete  false\n",
            "a&b<c  batch  50        running  2000-01-01T00:00:00+05:30\n",
            "web    batch  50        running  2000-01-01T00:00:00Z\n",
            "<uuid:2>  default    dc1  nomad-reference  <none>  00.00.0.0  2.0.7    false  eligible     ready\n",
            "nomad eval list -per-page 1 -page-token 15.<uuid:4>\n",
            "        \"CreateTime\": 1000000000000000000,\n",
            "\"UpdateTime\":\"2000-01-01T00:00:00.999999999Z\"",
        ];
        let count = recorded.iter().map(|t| uuid_count(t)).max().unwrap();
        for text in recorded {
            let served = restore(text);
            assert!(
                !served.contains("<uuid") && !served.contains("<id8"),
                "{served}"
            );
            let mut map = IdMap::seeded(count);
            assert_eq!(normalize_cli(&served, &mut map), text);
        }
    }

    #[test]
    fn rules_follow_the_recorder() {
        let mut map = IdMap::default();
        let text = "a 70d5e321-9a4c-4b4e-8d0e-6c1f2a3b4c5d 70d5e321 deadbeef \
                    0001-01-01T00:00:00Z 15s ago 1m3s ago 10.89.5.2:4647 127.0.0.1:4646 \
                    address=10.89.5.2%3A4647";
        assert_eq!(
            normalize_cli(text, &mut map),
            "a <uuid:1> <id8:1> deadbeef 0001-01-01T00:00:00Z <ago> <ago> \
             00.00.0.0:0000 127.0.0.1:4646 address=00.00.0.0%3A0000"
        );
        let text =
            "A    B\n9s ago    x\n\nAllocation Time     = 96.625µs\n0/50 MHz  1.4 MiB/32 MiB";
        assert_eq!(
            normalize_cli(text, &mut map),
            "A  B\n<ago>  x\n\nAllocation Time  = <measured>\n0/50 MHz  <measured>/32 MiB"
        );
        let long = "CPU       Memory          Disk\n0/50 MHz  1.4 MiB/32 MiB  300 MiB  ";
        let short = "CPU       Memory      Disk\n0/50 MHz  0 B/32 MiB  300 MiB  ";
        assert_eq!(
            normalize_cli(long, &mut map),
            normalize_cli(short, &mut map)
        );
    }

    #[test]
    fn monitor_allocation_lines_keep_their_order() {
        // The reference printed the created allocation before the modified
        // one whatever the body order (cli-job-writes/scale): kept as printed.
        let mut map = IdMap::default();
        let text = "    t: Allocation \"b\" created: x\n    t: Allocation \"a\" modified: x\n";
        assert_eq!(normalize_cli(text, &mut map), text);
    }

    // req: CLI-003 (node status and node drain: the recorder's node rules)
    #[test]
    fn node_rules_follow_the_recorder() {
        let mut map = IdMap::default();
        let text = "Uptime          = 0s\n\n\
                    Host Resource Utilization\nCPU         Memory      Disk\n\
                    0/4000 MHz  0 B/12 GiB  (overlay)\n\n\
                    Allocated Resources\nCPU          Memory\n50/4000 MHz  32 MiB/12 GiB\n\n\
                    Allocation Resource Utilization\nCPU         Memory\n0/4000 MHz  1.4 MiB/12 GiB\n\n\
                    os.signals = SIGTSTP,SIGABRT\n";
        assert_eq!(
            normalize_cli(text, &mut map),
            "Uptime  = <measured>\n\n\
             Host Resource Utilization\nCPU  Memory  Disk\n<measured>/4000 MHz  <measured>/12 GiB  (overlay)\n\n\
             Allocated Resources\nCPU          Memory\n50/4000 MHz  32 MiB/12 GiB\n\n\
             Allocation Resource Utilization\nCPU  Memory\n0/4000 MHz  <measured>/12 GiB\n\n\
             os.signals = SIGABRT,SIGTSTP\n"
        );
        // node status -stats (cli-phase1-flags/node-status-stats).
        let text = "CPU    = cpu0\nUser   = 1.03%\nSystem = 3.09%\nIdle   = 89.69%\n\n\
                    Memory Stats\nTotal     = 12 GiB\nAvailable = 10 GiB\n\
                    Used      = 970 MiB\nFree      = 2.2 GiB\n";
        assert_eq!(
            normalize_cli(text, &mut map),
            "CPU  = cpu0\nUser  = <measured>\nSystem = <measured>\nIdle  = <measured>\n\n\
             Memory Stats\nTotal  = 12 GiB\nAvailable = <measured>\n\
             Used  = <measured>\nFree  = <measured>\n"
        );
        let text = "t: Drain complete for node n\nt: Alloc \"a\" status running -> complete\n";
        assert_eq!(
            normalize_cli(text, &mut map),
            "t: Alloc \"a\" status running -> complete\nt: Drain complete for node n\n"
        );
        let early = "t: Drain complete for node n\nt: Ctrl-C to stop monitoring\n";
        assert_eq!(normalize_cli(early, &mut map), early);
    }

    #[test]
    fn context_matches_follow_the_recorder() {
        let mut map = IdMap::default();
        let text = "Multiple matches found for id \"ab\"\n\nNodes:\nn\n\nJobs:\nj\n";
        assert_eq!(
            normalize_cli(text, &mut map),
            "Multiple matches found for id \"ab\"\n\nJobs:\nj\n\nNodes:\nn\n"
        );
    }

    #[test]
    fn child_job_ids_follow_the_recorder() {
        let mut map = IdMap::default();
        assert_eq!(
            normalize_cli(
                "cron/periodic-1797800109 dispatch/dispatch-1797800109-f4a2a04a jobs/dispatch%2Fdispatch-1797800017-848cb30e@default periodic-17",
                &mut map
            ),
            "cron/periodic-1000000000 dispatch/dispatch-1000000000-00000000 jobs/dispatch%2Fdispatch-1000000000-00000000@default periodic-17"
        );
    }

    #[test]
    fn restored_prefixes_are_distinct() {
        let prefixes: std::collections::HashSet<String> =
            (1..=300).map(|n| uuid(n)[..8].to_owned()).collect();
        assert_eq!(prefixes.len(), 300);
        assert_eq!(uuid_count("no ids"), 0);
    }
}
