//! The χ² homogeneity test for node choice that depends on randomness
//! (SCH-004: "we compare distributions statistically (χ² over 1k runs)";
//! scheduler plan Q44). The recorded corpus uses 200 runs, provisionally
//! (`fixtures/sched/README.md`).

use std::collections::BTreeMap;

/// Bins whose expected count is below this are merged.
const MIN_EXPECTED: f64 = 5.0;

/// The p-value that histograms `a` and `b` (node name → times chosen)
/// come from the same distribution. Sparse bins are merged first; with one
/// bin left there is nothing to tell apart (1.0). An empty histogram
/// against a non-empty one gives 0.0.
#[allow(clippy::cast_precision_loss)] // run counts are far below 2^52
pub fn homogeneity(a: &BTreeMap<String, u64>, b: &BTreeMap<String, u64>) -> f64 {
    let (na, nb) = (a.values().sum::<u64>(), b.values().sum::<u64>());
    if na == 0 || nb == 0 {
        return if na == nb { 1.0 } else { 0.0 };
    }
    let total = (na + nb) as f64;
    let keys: Vec<&String> = a
        .keys()
        .chain(b.keys())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    let count = |h: &BTreeMap<String, u64>, k: &String| h.get(k).copied().unwrap_or(0);
    // (count in a, count in b) per bin; sparse ones pooled.
    let mut bins: Vec<(u64, u64)> = Vec::new();
    let mut pooled = (0, 0);
    for k in keys {
        let (x, y) = (count(a, k), count(b, k));
        let column = (x + y) as f64;
        let expected = (na.min(nb) as f64) * column / total;
        if expected < MIN_EXPECTED {
            pooled = (pooled.0 + x, pooled.1 + y);
        } else {
            bins.push((x, y));
        }
    }
    if pooled != (0, 0) {
        let expected = (na.min(nb) as f64) * ((pooled.0 + pooled.1) as f64) / total;
        match bins.iter_mut().min_by_key(|(x, y)| x + y) {
            Some(smallest) if expected < MIN_EXPECTED => {
                smallest.0 += pooled.0;
                smallest.1 += pooled.1;
            }
            _ => bins.push(pooled),
        }
    }
    if bins.len() < 2 {
        return 1.0;
    }
    let mut stat = 0.0;
    for (x, y) in &bins {
        let column = (x + y) as f64;
        for (observed, row) in [(*x, na), (*y, nb)] {
            let expected = row as f64 * column / total;
            stat += (observed as f64 - expected).powi(2) / expected;
        }
    }
    chi2_sf(stat, (bins.len() - 1) as u64)
}

/// `P(X > x)` for `X` χ²-distributed with `df` degrees of freedom: the
/// upper regularized incomplete gamma function `Q(df / 2, x / 2)`.
#[allow(clippy::cast_precision_loss)]
pub fn chi2_sf(x: f64, df: u64) -> f64 {
    if x <= 0.0 {
        return 1.0;
    }
    let (s, z) = (df as f64 / 2.0, x / 2.0);
    if z < s + 1.0 {
        1.0 - lower_series(s, z)
    } else {
        upper_fraction(s, z)
    }
}

/// `P(s, z)` by its series, for `z < s + 1`.
fn lower_series(s: f64, z: f64) -> f64 {
    let (mut term, mut sum, mut n) = (1.0 / s, 1.0 / s, s);
    for _ in 0..1000 {
        n += 1.0;
        term *= z / n;
        sum += term;
        if term.abs() < sum.abs() * 1e-15 {
            break;
        }
    }
    sum * (-z + s * z.ln() - ln_gamma(s)).exp()
}

/// `Q(s, z)` by its continued fraction (modified Lentz), for
/// `z >= s + 1`.
#[allow(clippy::cast_precision_loss)]
fn upper_fraction(s: f64, z: f64) -> f64 {
    const TINY: f64 = 1e-300;
    let mut b = z + 1.0 - s;
    let mut c = 1.0 / TINY;
    let mut d = 1.0 / b;
    let mut h = d;
    for i in 1..1000 {
        let i = f64::from(i);
        let an = -i * (i - s);
        b += 2.0;
        d = an * d + b;
        if d.abs() < TINY {
            d = TINY;
        }
        c = b + an / c;
        if c.abs() < TINY {
            c = TINY;
        }
        d = 1.0 / d;
        let delta = d * c;
        h *= delta;
        if (delta - 1.0).abs() < 1e-15 {
            break;
        }
    }
    (-z + s * z.ln() - ln_gamma(s)).exp() * h
}

/// `ln Γ(x)` for `x > 0` (Lanczos approximation, g = 7).
#[allow(clippy::cast_precision_loss)] // i < 9
fn ln_gamma(x: f64) -> f64 {
    const G: [f64; 9] = [
        0.999_999_999_999_809_9,
        676.520_368_121_885_1,
        -1_259.139_216_722_402_8,
        771.323_428_777_653_1,
        -176.615_029_162_140_6,
        12.507_343_278_686_905,
        -0.138_571_095_265_720_12,
        9.984_369_578_019_572e-6,
        1.505_632_735_149_311_6e-7,
    ];
    if x < 0.5 {
        // Reflection: Γ(x) Γ(1 - x) = π / sin(πx).
        return (std::f64::consts::PI / (std::f64::consts::PI * x).sin()).ln() - ln_gamma(1.0 - x);
    }
    let x = x - 1.0;
    let mut a = G[0];
    let t = x + 7.5;
    for (i, g) in G.iter().enumerate().skip(1) {
        a += g / (x + i as f64);
    }
    0.5 * (2.0 * std::f64::consts::PI).ln() + (x + 0.5) * t.ln() - t + a.ln()
}
