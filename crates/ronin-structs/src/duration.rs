//! Go durations as text (jobs HTTP API plan Q92): [`parse_go`] reads
//! `time.ParseDuration`'s syntax (no negatives), [`format_go`] writes
//! `Duration.String`'s form. Both from the public Go docs
//! (<https://pkg.go.dev/time#ParseDuration>, <https://pkg.go.dev/time#Duration.String>).

use std::fmt::Write as _;
use std::time::Duration;

/// `s` as a Go duration: an optional `+`, then `0` or one or more decimal
/// numbers (`5`, `1.5`, `.5`, `5.`), each with a unit (`ns`, `us`, `µs` or
/// `μs`, `ms`, `s`, `m`, `h`). A negative duration is refused.
#[must_use]
pub fn parse_go(s: &str) -> Option<Duration> {
    let mut rest = s.strip_prefix('+').unwrap_or(s);
    if rest == "0" {
        return Some(Duration::ZERO);
    }
    if rest.is_empty() {
        return None;
    }
    let mut total: u128 = 0;
    while !rest.is_empty() {
        let number_len = rest
            .find(|c: char| !(c.is_ascii_digit() || c == '.'))
            .unwrap_or(rest.len());
        let (number, tail) = rest.split_at(number_len);
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        // At most one `.`, and a digit on one side of it.
        if fraction.contains('.') || (whole.is_empty() && fraction.is_empty()) {
            return None;
        }
        let unit_len = tail
            .find(|c: char| c.is_ascii_digit() || c == '.')
            .unwrap_or(tail.len());
        let (unit, tail) = tail.split_at(unit_len);
        let scale: u128 = match unit {
            "ns" => 1,
            "us" | "\u{b5}s" | "\u{3bc}s" => 1_000,
            "ms" => 1_000_000,
            "s" => 1_000_000_000,
            "m" => 60_000_000_000,
            "h" => 3_600_000_000_000,
            _ => return None,
        };
        total = total.checked_add(scaled(whole, fraction, scale)?)?;
        rest = tail;
    }
    let total = u64::try_from(total).ok()?;
    Some(Duration::from_nanos(total))
}

/// `whole.fraction` units of `scale` nanoseconds, the fraction truncated to
/// whole nanoseconds; `None` on overflow.
fn scaled(whole: &str, fraction: &str, scale: u128) -> Option<u128> {
    let whole: u128 = if whole.is_empty() {
        0
    } else {
        whole.parse().ok()?
    };
    let mut nanos = whole.checked_mul(scale)?;
    let mut place = scale;
    for digit in fraction.bytes() {
        place /= 10;
        if place == 0 {
            break;
        }
        nanos = nanos.checked_add(u128::from(digit - b'0') * place)?;
    }
    Some(nanos)
}

/// `d` as Go's `Duration.String` writes it: `0s`; below a second in the
/// largest of `ns`, `µs`, `ms` that fits (`1.5µs`, `500ms`); otherwise
/// `[<h>h][<m>m]<s>s`, minutes shown whenever hours are (`1h0m0s`), the
/// seconds with their fraction and no trailing zeros (`1.5s`).
#[must_use]
pub fn format_go(d: Duration) -> String {
    let nanos = d.as_nanos();
    if nanos == 0 {
        return "0s".to_owned();
    }
    if nanos < 1_000 {
        return format!("{nanos}ns");
    }
    if nanos < 1_000_000 {
        return format!("{}µs", decimal(nanos, 1_000));
    }
    if nanos < 1_000_000_000 {
        return format!("{}ms", decimal(nanos, 1_000_000));
    }
    let mut out = String::new();
    let hours = nanos / 3_600_000_000_000;
    let minutes = nanos / 60_000_000_000 % 60;
    let seconds = nanos % 60_000_000_000;
    if hours > 0 {
        let _ = write!(out, "{hours}h");
    }
    if hours > 0 || minutes > 0 {
        let _ = write!(out, "{minutes}m");
    }
    let _ = write!(out, "{}s", decimal(seconds, 1_000_000_000));
    out
}

/// `n / unit` with its fraction, trailing zeros dropped.
fn decimal(n: u128, unit: u128) -> String {
    let whole = n / unit;
    let fraction = n % unit;
    if fraction == 0 {
        return whole.to_string();
    }
    let width = unit.ilog10() as usize;
    let digits = format!("{fraction:0width$}");
    format!("{whole}.{}", digits.trim_end_matches('0'))
}
