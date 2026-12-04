//! `version` and `semver` constraint values (public `constraint` block
//! docs).
//!
//! A requirement is a comma-separated list of clauses, each an optional
//! operator (`=`, `!=`, `>`, `>=`, `<`, `<=`, and for `version` also
//! `~>`) and a version; all clauses must hold.
//!
//! - `version` takes dotted numeric versions of any length (`5.15`,
//!   `v1.2.3`), missing segments read as 0, with an optional
//!   `-prerelease` and ignored `+build`. A prerelease version satisfies
//!   only clauses that name a prerelease themselves (the docs: it is not
//!   "sufficient to match a non-prerelease constraint"). `~> 1.2` means
//!   `>= 1.2, < 2.0`; `~> 1.2.3` means `>= 1.2.3, < 1.3.0`; `~> 1` means
//!   `>= 1, < 2`.
//! - `semver` takes Semantic Versioning 2.0 versions only, without `~>`;
//!   prereleases order before their release and do satisfy
//!   non-prerelease clauses.

use std::cmp::Ordering;

/// A parsed `version` or `semver` requirement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VersionReq {
    semver: bool,
    clauses: Vec<(Op, Ver)>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Op {
    Eq,
    Ne,
    Gt,
    Ge,
    Lt,
    Le,
}

impl Op {
    fn holds(self, o: Ordering) -> bool {
        match self {
            Op::Eq => o.is_eq(),
            Op::Ne => o.is_ne(),
            Op::Gt => o.is_gt(),
            Op::Ge => o.is_ge(),
            Op::Lt => o.is_lt(),
            Op::Le => o.is_le(),
        }
    }
}

/// A version: numeric segments and an optional prerelease.
#[derive(Debug, Clone, PartialEq, Eq)]
struct Ver {
    segments: Vec<u64>,
    pre: Option<semver::Prerelease>,
}

impl Ver {
    /// A `version` version: `v`? digits (`.` digits)* (`-` pre)? (`+` build)?.
    fn loose(text: &str) -> Option<Self> {
        let text = text.strip_prefix('v').unwrap_or(text);
        let text = text.split_once('+').map_or(text, |(v, _)| v);
        let (core, pre) = match text.split_once('-') {
            Some((core, pre)) => (core, Some(semver::Prerelease::new(pre).ok()?)),
            None => (text, None),
        };
        let segments = core
            .split('.')
            .map(|s| s.parse::<u64>().ok())
            .collect::<Option<Vec<_>>>()?;
        Some(Self { segments, pre })
    }

    /// A strict Semantic Versioning 2.0 version.
    fn strict(text: &str) -> Option<Self> {
        let v = semver::Version::parse(text).ok()?;
        let pre = (!v.pre.is_empty()).then_some(v.pre);
        Some(Self {
            segments: vec![v.major, v.minor, v.patch],
            pre,
        })
    }

    fn cmp(&self, other: &Self) -> Ordering {
        let len = self.segments.len().max(other.segments.len());
        let seg = |v: &Self, i: usize| v.segments.get(i).copied().unwrap_or(0);
        (0..len)
            .map(|i| seg(self, i).cmp(&seg(other, i)))
            .find(|o| o.is_ne())
            .unwrap_or_else(|| match (&self.pre, &other.pre) {
                (None, None) => Ordering::Equal,
                (Some(_), None) => Ordering::Less,
                (None, Some(_)) => Ordering::Greater,
                (Some(a), Some(b)) => a.cmp(b),
            })
    }
}

impl VersionReq {
    /// Parses a `version` requirement.
    #[must_use]
    pub fn parse_version(req: &str) -> Option<Self> {
        Self::parse(req, false)
    }

    /// Parses a `semver` requirement.
    #[must_use]
    pub fn parse_semver(req: &str) -> Option<Self> {
        Self::parse(req, true)
    }

    fn parse(req: &str, semver: bool) -> Option<Self> {
        let mut clauses = Vec::new();
        for clause in req.split(',') {
            let clause = clause.trim();
            let (op, rest) = [
                ("~>", None),
                (">=", Some(Op::Ge)),
                ("<=", Some(Op::Le)),
                ("!=", Some(Op::Ne)),
                (">", Some(Op::Gt)),
                ("<", Some(Op::Lt)),
                ("=", Some(Op::Eq)),
            ]
            .into_iter()
            .find_map(|(p, op)| clause.strip_prefix(p).map(|rest| (Some(op), rest)))
            .unwrap_or((Some(Some(Op::Eq)), clause));
            let rest = rest.trim();
            let ver = if semver {
                Ver::strict(rest)?
            } else {
                Ver::loose(rest)?
            };
            match op {
                Some(Some(op)) => clauses.push((op, ver)),
                // `~>`: at least this, below the next release of the
                // second-to-last segment.
                _ if semver => return None,
                _ => {
                    let mut upper = ver.segments.clone();
                    if upper.len() > 1 {
                        upper.pop();
                    }
                    let last = upper.last_mut()?;
                    *last = last.checked_add(1)?;
                    clauses.push((Op::Ge, ver));
                    clauses.push((
                        Op::Lt,
                        Ver {
                            segments: upper,
                            pre: None,
                        },
                    ));
                }
            }
        }
        Some(Self { semver, clauses })
    }

    /// Whether `version` satisfies every clause.
    #[must_use]
    pub fn matches(&self, version: &str) -> bool {
        let parsed = if self.semver {
            Ver::strict(version)
        } else {
            Ver::loose(version)
        };
        let Some(v) = parsed else {
            return false;
        };
        self.clauses.iter().all(|(op, want)| {
            if !self.semver && v.pre.is_some() && want.pre.is_none() {
                return false;
            }
            op.holds(v.cmp(want))
        })
    }
}
