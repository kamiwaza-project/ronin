//! Relative times such as `1m9s ago` (CLI core plan Q11).

use jiff::Timestamp;

/// How long before `now` a Unix-nanosecond time was, as the reference
/// prints it: `58s ago`, `1m9s ago` (recorded, `docs/protocol/cli.md`,
/// "Job reads (C2)"), then `1h2m ago` and `2d3h ago`. Whole units, cut
/// down. A time after `now` reads `0s ago`.
///
/// Provisional (Q11): hours, days and future times are unrecorded.
#[must_use]
pub fn ago(then_nanos: i64, now: Timestamp) -> String {
    // i128 holds any difference of an i64 and a jiff timestamp.
    let secs = (now.as_nanosecond() - i128::from(then_nanos)).max(0) / 1_000_000_000;
    let (days, hours, mins) = (secs / 86_400, secs / 3600, secs / 60);
    let text = if days > 0 {
        format!("{days}d{}h", hours % 24)
    } else if hours > 0 {
        format!("{hours}h{}m", mins % 60)
    } else if mins > 0 {
        format!("{mins}m{}s", secs % 60)
    } else {
        format!("{secs}s")
    };
    format!("{text} ago")
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: i64 = 1_000_000_000;

    fn at(secs: i64) -> String {
        ago(0, Timestamp::from_second(secs).unwrap())
    }

    // req: CLI-003 (relative times: recorded seconds and minutes,
    // provisional hours, days and future times, CLI core plan Q11)
    #[test]
    fn relative_time_bounds() {
        assert_eq!(at(0), "0s ago");
        assert_eq!(at(58), "58s ago");
        assert_eq!(at(59), "59s ago");
        assert_eq!(at(60), "1m0s ago");
        assert_eq!(at(69), "1m9s ago");
        assert_eq!(at(3599), "59m59s ago");
        assert_eq!(at(3600), "1h0m ago");
        assert_eq!(at(3600 + 2 * 60 + 5), "1h2m ago");
        assert_eq!(at(86_399), "23h59m ago");
        assert_eq!(at(86_400), "1d0h ago");
        assert_eq!(at(2 * 86_400 + 3 * 3600 + 59), "2d3h ago");
        // Part seconds are cut, not rounded.
        let now = Timestamp::from_second(10).unwrap();
        assert_eq!(ago(S / 2, now), "9s ago");
        // The future, and the extremes, never go negative or panic.
        assert_eq!(ago(20 * S, now), "0s ago");
        assert_eq!(ago(i64::MAX, now), "0s ago");
        assert!(ago(i64::MIN, Timestamp::MAX).ends_with("h ago"));
    }
}
