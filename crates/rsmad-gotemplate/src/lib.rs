//! Go `text/template`-compatible templates (spec 06 §7, TPL-001; spec 04 §3, CLI-003).
//!
//! Backed by the [`gotmpl`] crate (MIT), adopted after differential testing
//! against Go's own implementation: `tests/conformance.rs` renders every case
//! in `fixtures/gotemplate/cases` and compares output and error text with
//! goldens produced by Go (`cargo xtask gotemplate-golden`). Known
//! differences are listed with reasons in `fixtures/gotemplate/deviations.toml`.
//!
//! rsmad code uses this crate, not `gotmpl` directly, so the engine stays
//! replaceable and the conformance suite guards any upgrade.

pub use gotmpl::{
    FuncMap, MissingKey, StructValue, Template, TemplateError, ToSerdeValue, ToValue, Value,
    ValueFunc, is_true, to_value,
};
