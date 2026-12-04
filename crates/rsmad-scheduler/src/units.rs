//! Quantities with units in constraints (public `device` block docs:
//! bytes, byte rates, hertz and watts; Nomad "can convert between these
//! units", "only within the same base unit").
//!
//! A quantity is a number, optional whitespace and a unit. Byte units are
//! decimal (`KB`, `MB`, …) or binary (`KiB`, `MiB`, …); byte rates add
//! `/s`; frequencies are `Hz`, `KHz`/`kHz`, `MHz`, `GHz`, `THz`; power is
//! `mW`, `W`, `kW`/`KW`, `MW`, `GW`. Which spellings Nomad accepts is not
//! documented beyond its examples (plan Q9).

/// A base unit: values in different bases do not compare.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Base {
    /// Bytes.
    Bytes,
    /// Bytes per second.
    ByteRate,
    /// Hertz.
    Hertz,
    /// Watts.
    Watts,
}

/// Parses `"2 GiB"` into its value in the base unit.
#[must_use]
pub fn quantity(text: &str) -> Option<(f64, Base)> {
    let text = text.trim();
    let split = text
        .find(|c: char| c.is_ascii_alphabetic())
        .filter(|i| *i > 0)?;
    let number: f64 = text.get(..split)?.trim().parse().ok()?;
    let unit = text.get(split..)?.trim();
    let (unit, rate) = match unit.strip_suffix("/s") {
        Some(u) => (u, true),
        None => (unit, false),
    };
    let (factor, base) = bytes(unit)
        .map(|f| (f, if rate { Base::ByteRate } else { Base::Bytes }))
        .or_else(|| {
            (!rate)
                .then(|| hertz(unit).map(|f| (f, Base::Hertz)))
                .flatten()
        })
        .or_else(|| {
            (!rate)
                .then(|| watts(unit).map(|f| (f, Base::Watts)))
                .flatten()
        })?;
    Some((number * factor, base))
}

fn bytes(unit: &str) -> Option<f64> {
    let k = 1000.0_f64;
    let ki = 1024.0_f64;
    Some(match unit {
        "B" => 1.0,
        "KB" | "kB" => k,
        "MB" => k.powi(2),
        "GB" => k.powi(3),
        "TB" => k.powi(4),
        "PB" => k.powi(5),
        "KiB" => ki,
        "MiB" => ki.powi(2),
        "GiB" => ki.powi(3),
        "TiB" => ki.powi(4),
        "PiB" => ki.powi(5),
        _ => return None,
    })
}

fn hertz(unit: &str) -> Option<f64> {
    Some(match unit {
        "Hz" => 1.0,
        "KHz" | "kHz" => 1e3,
        "MHz" => 1e6,
        "GHz" => 1e9,
        "THz" => 1e12,
        _ => return None,
    })
}

fn watts(unit: &str) -> Option<f64> {
    Some(match unit {
        "mW" => 1e-3,
        "W" => 1.0,
        "kW" | "KW" => 1e3,
        "MW" => 1e6,
        "GW" => 1e9,
        _ => return None,
    })
}
