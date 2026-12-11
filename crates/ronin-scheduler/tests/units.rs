//! Quantities with units (public `device` block docs).

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::float_cmp
)] // test-only

use ronin_scheduler::units::{Base, quantity};

// req: SCH-005 (devices: units)
#[test]
fn every_unit_converts_to_its_base() {
    let k = 1000.0_f64;
    let ki = 1024.0_f64;
    for (text, value, base) in [
        ("1 B", 1.0, Base::Bytes),
        ("1 KB", k, Base::Bytes),
        ("1 kB", k, Base::Bytes),
        ("1 MB", k.powi(2), Base::Bytes),
        ("1 GB", k.powi(3), Base::Bytes),
        ("1 TB", k.powi(4), Base::Bytes),
        ("1 PB", k.powi(5), Base::Bytes),
        ("1 KiB", ki, Base::Bytes),
        ("1 MiB", ki.powi(2), Base::Bytes),
        ("1 GiB", ki.powi(3), Base::Bytes),
        ("1 TiB", ki.powi(4), Base::Bytes),
        ("1 PiB", ki.powi(5), Base::Bytes),
        ("2 MiB/s", 2.0 * ki.powi(2), Base::ByteRate),
        ("1 Hz", 1.0, Base::Hertz),
        ("1 KHz", 1e3, Base::Hertz),
        ("1 kHz", 1e3, Base::Hertz),
        ("1 MHz", 1e6, Base::Hertz),
        ("1 GHz", 1e9, Base::Hertz),
        ("1 THz", 1e12, Base::Hertz),
        ("1 mW", 1e-3, Base::Watts),
        ("1 W", 1.0, Base::Watts),
        ("1 kW", 1e3, Base::Watts),
        ("1 KW", 1e3, Base::Watts),
        ("1 MW", 1e6, Base::Watts),
        ("1 GW", 1e9, Base::Watts),
        ("1.5GiB", 1.5 * ki.powi(3), Base::Bytes),
    ] {
        assert_eq!(quantity(text), Some((value, base)), "{text}");
    }
}

// req: SCH-005 (devices: units)
#[test]
fn other_text_is_no_quantity() {
    for text in [
        "", "GiB", "10", "1 parsec", "1 Hz/s", "1 W/s", "1e3", "x 1 GiB", "NaN",
    ] {
        assert_eq!(quantity(text), None, "{text}");
    }
}
