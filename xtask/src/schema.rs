//! Wire schema checks (`docs/protocol/schema/`).
//!
//! Loads the base schema extracted from MPL Nomad v1.6.5 plus the overlay of
//! later changes, and checks every captured object against it: the msgpack
//! corpus in `fixtures/wire/rpc` (RPC bodies and snapshot records) and the
//! JSON API recordings in `fixtures/api/recorded`. `samples.toml` names the
//! schema type of each sample.
//!
//! Findings, aggregated per type and field:
//! - `unknown-key`: a key the schema does not have (a field added later);
//! - `missing-field`: a field that is not omitempty but absent;
//! - `zero-omitempty`: an omitempty field present with a zero value;
//! - `kind`: a value whose kind does not fit the field's Go type.

use std::collections::{BTreeMap, BTreeSet};
use std::io::Read;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Deserialize;

use rsmad_codec::Value;

/// A field as the schema files describe it.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Field {
    /// Go field name (absent for embedded fields).
    pub name: Option<String>,
    /// Key on the wire.
    pub wire: Option<String>,
    /// Go type expression.
    #[serde(rename = "type")]
    pub ty: String,
    /// Left out when zero.
    #[serde(default)]
    pub omitempty: bool,
    /// Anonymous field whose fields are inlined.
    #[serde(default)]
    pub embedded: bool,
    /// Never on the wire.
    #[serde(default)]
    pub skip: bool,
    /// Present in one format only: `"json"` for fields the HTTP API adds,
    /// `"msgpack"` for fields the HTTP API leaves out.
    pub only: Option<String>,
    /// Why the overlay has this entry.
    pub evidence: Option<String>,
}

/// A change to a base field.
#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    /// New omitempty flag.
    pub omitempty: Option<bool>,
    /// New Go type.
    #[serde(rename = "type")]
    pub ty: Option<String>,
    /// Why.
    pub evidence: String,
}

/// A type in a schema file: a full definition, or (in the overlay) a patch.
#[derive(Debug, Clone, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TypeDef {
    /// Source file of the definition.
    pub file: Option<String>,
    /// Underlying type of a named non-struct type.
    pub underlying: Option<String>,
    /// Struct fields.
    pub fields: Option<Vec<Field>>,
    /// Overlay: fields added to a base type.
    #[serde(default)]
    pub add: Vec<Field>,
    /// Overlay: changes to base fields, by wire name.
    #[serde(default)]
    pub change: BTreeMap<String, Change>,
    /// Overlay: why a new type exists.
    pub evidence: Option<String>,
}

#[derive(Debug, Deserialize)]
struct SchemaFile {
    #[serde(default)]
    types: BTreeMap<String, TypeDef>,
}

/// The merged schema.
#[derive(Debug, Default)]
pub struct Schema {
    /// Types by name.
    pub types: BTreeMap<String, TypeDef>,
}

impl Schema {
    /// Loads the base schema and applies the overlay.
    ///
    /// # Errors
    /// Fails on unreadable files or overlay entries that patch unknown types or fields.
    pub fn load(base: &Path, overlay: Option<&Path>) -> Result<Self> {
        let read = |p: &Path| -> Result<SchemaFile> {
            let text =
                std::fs::read_to_string(p).with_context(|| format!("reading {}", p.display()))?;
            toml::from_str(&text).with_context(|| format!("parsing {}", p.display()))
        };
        let mut schema = Schema {
            types: read(base)?.types,
        };
        let Some(overlay) = overlay else {
            return Ok(schema);
        };
        for (name, patch) in read(overlay)?.types {
            if patch.fields.is_some() || patch.underlying.is_some() {
                schema.types.insert(name, patch);
                continue;
            }
            let Some(base) = schema.types.get_mut(&name) else {
                bail!("overlay patches unknown type {name}");
            };
            let fields = base.fields.get_or_insert_with(Vec::new);
            for (wire, change) in &patch.change {
                let Some(f) = fields
                    .iter_mut()
                    .find(|f| f.wire.as_deref() == Some(wire.as_str()))
                else {
                    bail!("overlay changes unknown field {name}.{wire}");
                };
                if let Some(o) = change.omitempty {
                    f.omitempty = o;
                }
                if let Some(t) = &change.ty {
                    f.ty.clone_from(t);
                }
                f.evidence = Some(change.evidence.clone());
            }
            fields.extend(patch.add.iter().cloned());
        }
        Ok(schema)
    }

    /// The wire fields of a struct type, with embedded structs inlined.
    #[must_use]
    pub fn wire_fields(&self, ty: &str) -> Option<Vec<&Field>> {
        let def = self.types.get(ty)?;
        let fields = def.fields.as_ref()?;
        let mut out = Vec::new();
        for f in fields.iter().filter(|f| !f.skip) {
            if f.embedded && f.wire.as_deref().is_none_or(str::is_empty) {
                let inner = f.ty.trim_start_matches('*');
                if let Some(sub) = self.wire_fields(inner) {
                    out.extend(sub);
                }
                continue;
            }
            out.push(f);
        }
        Some(out)
    }
}

/// Which wire format a sample came from: it changes how some Go types look.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// msgpack, as decoded by rsmad-codec.
    Msgpack,
    /// JSON from the API recordings (normalised).
    Json,
}

/// A value in a format-independent view.
#[derive(Debug, Clone, PartialEq)]
pub enum Node {
    /// nil / null
    Nil,
    /// boolean
    Bool(bool),
    /// any integer
    Int(i128),
    /// any float
    Float,
    /// string or raw bytes (`len` in bytes)
    Str(String, usize),
    /// a recording placeholder such as `<index:3>` (never zero)
    Placeholder,
    /// array
    Array(Vec<Node>),
    /// map with string keys
    Map(Vec<(String, Node)>),
}

impl Node {
    /// From a decoded msgpack value.
    #[must_use]
    pub fn from_msgpack(v: &Value) -> Self {
        match v {
            Value::Nil => Node::Nil,
            Value::Bool(b) => Node::Bool(*b),
            Value::Uint(u) => Node::Int(i128::from(*u)),
            Value::Int(i) => Node::Int(i128::from(*i)),
            Value::F32(_) | Value::F64(_) => Node::Float,
            Value::Raw(b) => Node::Str(String::from_utf8_lossy(b).into_owned(), b.len()),
            Value::Array(items) => Node::Array(items.iter().map(Node::from_msgpack).collect()),
            Value::Map(entries) => Node::Map(
                entries
                    .iter()
                    .map(|(k, v)| {
                        (
                            k.as_str().unwrap_or_default().to_owned(),
                            Node::from_msgpack(v),
                        )
                    })
                    .collect(),
            ),
        }
    }

    /// From a recorded JSON value.
    #[must_use]
    pub fn from_json(v: &serde_json::Value) -> Self {
        match v {
            serde_json::Value::Null => Node::Nil,
            serde_json::Value::Bool(b) => Node::Bool(*b),
            serde_json::Value::Number(n) => n
                .as_i64()
                .map(i128::from)
                .or_else(|| n.as_u64().map(i128::from))
                .map_or(Node::Float, Node::Int),
            serde_json::Value::String(s) if is_placeholder(s) => Node::Placeholder,
            serde_json::Value::String(s) => Node::Str(s.clone(), s.len()),
            serde_json::Value::Array(items) => {
                Node::Array(items.iter().map(Node::from_json).collect())
            }
            serde_json::Value::Object(map) => Node::Map(
                map.iter()
                    .map(|(k, v)| (k.clone(), Node::from_json(v)))
                    .collect(),
            ),
        }
    }

    fn is_zero(&self) -> bool {
        match self {
            Node::Nil | Node::Bool(false) | Node::Int(0) => true,
            Node::Str(s, _) => s.is_empty(),
            Node::Array(a) => a.is_empty(),
            Node::Map(m) => m.is_empty(),
            _ => false,
        }
    }

    fn kind(&self) -> &'static str {
        match self {
            Node::Nil => "nil",
            Node::Bool(_) => "bool",
            Node::Int(_) => "int",
            Node::Float => "float",
            Node::Str(..) => "string",
            Node::Placeholder => "placeholder",
            Node::Array(_) => "array",
            Node::Map(_) => "map",
        }
    }
}

fn is_placeholder(s: &str) -> bool {
    s == "<time>" || s == "<volatile>" || s.starts_with("<index:")
}

/// A Go `time.Time` in Go's binary form is zero when seconds and nanoseconds are.
fn is_zero_time(node: &Node, format: Format) -> bool {
    match (node, format) {
        (Node::Str(s, 15), Format::Msgpack) => s.bytes().skip(1).take(12).all(|b| b == 0),
        (Node::Str(s, _), Format::Json) => s.starts_with("0001-01-01T00:00:00"),
        _ => false,
    }
}

/// One finding.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct Finding {
    /// `unknown-key`, `missing-field`, `zero-omitempty` or `kind`.
    pub category: &'static str,
    /// Type name.
    pub ty: String,
    /// Wire key.
    pub key: String,
    /// Details of the first occurrence.
    pub detail: String,
}

/// Collects findings while walking samples.
#[derive(Debug, Default)]
pub struct Checker<'a> {
    schema: Option<&'a Schema>,
    findings: BTreeMap<(&'static str, String, String), (usize, String)>,
    externals: BTreeSet<String>,
}

impl<'a> Checker<'a> {
    /// A checker for `schema`.
    #[must_use]
    pub fn new(schema: &'a Schema) -> Self {
        Checker {
            schema: Some(schema),
            ..Checker::default()
        }
    }

    fn report(&mut self, category: &'static str, ty: &str, key: &str, detail: String) {
        // Keep the most informative sample: a non-nil one over nil.
        self.findings
            .entry((category, ty.to_owned(), key.to_owned()))
            .and_modify(|e| {
                e.0 += 1;
                if e.1.ends_with(": nil") && !detail.ends_with(": nil") {
                    e.1.clone_from(&detail);
                }
            })
            .or_insert((1, detail));
    }

    /// Checks `node` against the Go type expression `ty`.
    pub fn check(&mut self, ty: &str, node: &Node, format: Format, at: &str) {
        let Some(schema) = self.schema else { return };
        if matches!(node, Node::Placeholder) || ty == "interface{}" {
            return;
        }
        if let Some(inner) = ty.strip_prefix('*') {
            if *node != Node::Nil {
                self.check(inner, node, format, at);
            }
            return;
        }
        if let Some(elem) = ty.strip_prefix("[]") {
            match node {
                Node::Nil => {}
                Node::Array(items) => {
                    for (i, item) in items.iter().enumerate() {
                        self.check(elem, item, format, &format!("{at}[{i}]"));
                    }
                }
                // []byte: raw in msgpack, base64 text in JSON.
                Node::Str(..) if elem == "byte" || elem == "uint8" => {}
                other => self.report(
                    "kind",
                    ty,
                    at,
                    format!("expected {ty}, got {}", other.kind()),
                ),
            }
            return;
        }
        if let Some(rest) = ty.strip_prefix("map[") {
            let value_ty = rest.split_once(']').map_or("interface{}", |(_, v)| v);
            match node {
                Node::Nil => {}
                Node::Map(entries) => {
                    for (k, v) in entries {
                        self.check(value_ty, v, format, &format!("{at}{{{k}}}"));
                    }
                }
                other => self.report(
                    "kind",
                    ty,
                    at,
                    format!("expected {ty}, got {}", other.kind()),
                ),
            }
            return;
        }
        let ok = match ty {
            "string" => matches!(node, Node::Str(..)),
            "bool" => matches!(node, Node::Bool(_)),
            "int" | "int8" | "int16" | "int32" | "int64" | "uint" | "uint8" | "uint16"
            | "uint32" | "uint64" | "byte" | "time.Duration" => matches!(node, Node::Int(_)),
            // net.IP is a byte slice: raw in msgpack, text in JSON.
            "net.IP" => matches!(node, Node::Str(..) | Node::Nil),
            "float32" | "float64" => matches!(node, Node::Float | Node::Int(_)),
            "time.Time" => match format {
                Format::Msgpack => matches!(node, Node::Str(_, 15)),
                // A zero time is null in JSON.
                Format::Json => matches!(node, Node::Str(..) | Node::Nil),
            },
            _ => {
                if let Some(def) = schema.types.get(ty) {
                    if let Some(under) = def.underlying.clone() {
                        self.check(&under, node, format, at);
                    } else {
                        self.check_struct(ty, node, format, at);
                    }
                } else {
                    self.externals.insert(ty.to_owned());
                }
                true
            }
        };
        if !ok {
            self.report(
                "kind",
                ty,
                at,
                format!("expected {ty}, got {}", node.kind()),
            );
        }
    }

    fn check_struct(&mut self, ty: &str, node: &Node, format: Format, at: &str) {
        let Some(schema) = self.schema else { return };
        let Node::Map(entries) = node else {
            self.report(
                "kind",
                ty,
                at,
                format!("expected struct {ty}, got {}", node.kind()),
            );
            return;
        };
        let Some(fields) = schema.wire_fields(ty) else {
            return;
        };
        let present: BTreeMap<&str, &Node> = entries.iter().map(|(k, v)| (k.as_str(), v)).collect();
        let in_format = |f: &&&Field| {
            !matches!(
                (f.only.as_deref(), format),
                (Some("json"), Format::Msgpack) | (Some("msgpack"), Format::Json)
            )
        };
        for f in fields.iter().filter(in_format) {
            let wire = f.wire.as_deref().unwrap_or_default();
            match present.get(wire) {
                None if !f.omitempty => self.report("missing-field", ty, wire, at.to_owned()),
                None => {}
                Some(v) => {
                    let zero = v.is_zero() || (f.ty == "time.Time" && is_zero_time(v, format));
                    if f.omitempty && zero {
                        self.report("zero-omitempty", ty, wire, at.to_owned());
                    }
                    let ty_owned = f.ty.clone();
                    self.check(&ty_owned, v, format, &format!("{at}.{wire}"));
                }
            }
        }
        let known: BTreeSet<&str> = fields
            .iter()
            .filter(in_format)
            .filter_map(|f| f.wire.as_deref())
            .collect();
        for (k, v) in entries {
            if !known.contains(k.as_str()) {
                let sample = match v {
                    Node::Str(s, _) => {
                        format!("string {:?}", s.chars().take(30).collect::<String>())
                    }
                    Node::Int(i) => format!("int {i}"),
                    other => other.kind().to_owned(),
                };
                self.report("unknown-key", ty, k, format!("{at}: {sample}"));
            }
        }
    }

    /// Findings sorted by category, type and key.
    #[must_use]
    pub fn findings(&self) -> Vec<(Finding, usize)> {
        self.findings
            .iter()
            .map(|((category, ty, key), (count, detail))| {
                (
                    Finding {
                        category,
                        ty: ty.clone(),
                        key: key.clone(),
                        detail: detail.clone(),
                    },
                    *count,
                )
            })
            .collect()
    }

    /// Go types the schema does not define (from other packages).
    #[must_use]
    pub fn externals(&self) -> &BTreeSet<String> {
        &self.externals
    }
}

/// Which schema type each sample has.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Samples {
    /// RPC bodies by `"<Method> request"` / `"<Method> response"`.
    #[serde(default)]
    pub rpc: BTreeMap<String, String>,
    /// Snapshot records by record type number.
    #[serde(default)]
    pub snapshot: BTreeMap<String, String>,
    /// API recordings by `"<scenario>/<step>"`; `[]T` for arrays.
    #[serde(default)]
    pub json: BTreeMap<String, String>,
}

/// A captured msgpack message.
#[derive(Debug)]
pub struct Captured {
    /// `"<Method> request"`, `"<Method> response"` or `"snapshot <type>"`.
    pub label: String,
    /// The decoded value.
    pub value: Value,
}

fn yamux(
    mut buf: &[u8],
    c2s: bool,
    streams: &mut BTreeMap<(u32, bool), Vec<u8>>,
    opener: &mut BTreeMap<u32, bool>,
) -> Result<()> {
    while !buf.is_empty() {
        let header: [u8; 12] = buf
            .get(..12)
            .context("truncated yamux header")?
            .try_into()?;
        let [_, kind, f0, f1, i0, i1, i2, i3, l0, l1, l2, l3] = header;
        let id = u32::from_be_bytes([i0, i1, i2, i3]);
        let len = usize::try_from(u32::from_be_bytes([l0, l1, l2, l3]))?;
        if u16::from_be_bytes([f0, f1]) & 1 != 0 && id != 0 {
            opener.entry(id).or_insert(c2s);
        }
        buf = buf.get(12..).unwrap_or_default();
        if kind == 0 {
            let payload = buf.get(..len).context("truncated yamux frame")?;
            streams
                .entry((id, c2s))
                .or_default()
                .extend_from_slice(payload);
            buf = buf.get(len..).unwrap_or_default();
        }
    }
    Ok(())
}

/// Splits a recorded connection into RPC bodies (docs/protocol/rpc.md §1–§2).
///
/// # Errors
/// Fails on malformed framing or msgpack.
pub fn split_connection(c2s: &[u8], s2c: &[u8]) -> Result<Vec<Captured>> {
    let mut streams = BTreeMap::new();
    let mut opener = BTreeMap::new();
    yamux(
        c2s.get(1..).unwrap_or_default(),
        true,
        &mut streams,
        &mut opener,
    )?;
    yamux(s2c, false, &mut streams, &mut opener)?;
    let mut out = Vec::new();
    for ((id, c2s), data) in &streams {
        let is_request = opener.get(id) == Some(c2s);
        let mut body = if is_request {
            data.get(1..).unwrap_or_default()
        } else {
            data.as_slice()
        };
        let mut method = String::new();
        while !body.is_empty() {
            let (value, used) = rsmad_codec::from_slice_partial::<Value>(body)?;
            body = body.get(used..).unwrap_or_default();
            if let Some(m) = value.get("ServiceMethod").and_then(Value::as_str) {
                m.clone_into(&mut method);
                continue;
            }
            let side = if is_request { "request" } else { "response" };
            out.push(Captured {
                label: format!("{method} {side}"),
                value,
            });
        }
    }
    Ok(out)
}

/// Reads the records of a snapshot archive (docs/protocol/snapshot.md).
///
/// # Errors
/// Fails on unreadable archives or malformed msgpack.
pub fn snapshot_records(archive: &[u8]) -> Result<Vec<Captured>> {
    let mut tar = tar::Archive::new(flate2::read::GzDecoder::new(archive));
    let mut state = Vec::new();
    for entry in tar.entries()? {
        let mut entry = entry?;
        if entry.path()?.to_str() == Some("state.bin") {
            entry.read_to_end(&mut state)?;
        }
    }
    let (_, used) = rsmad_codec::from_slice_partial::<Value>(&state)?;
    let mut rest = state.get(used..).unwrap_or_default();
    let mut out = Vec::new();
    while let Some((&kind, record)) = rest.split_first() {
        let (value, used) = rsmad_codec::from_slice_partial::<Value>(record)?;
        out.push(Captured {
            label: format!("snapshot {kind}"),
            value,
        });
        rest = record.get(used..).unwrap_or_default();
    }
    Ok(out)
}

/// Runs all checks; returns the report lines and whether it is clean.
///
/// # Errors
/// Fails on unreadable inputs.
pub fn run(root: &Path) -> Result<(Vec<String>, bool)> {
    let dir = root.join("docs/protocol/schema");
    let schema = Schema::load(
        &dir.join("nomad-1.6.5.toml"),
        Some(&dir.join("nomad-2.0.7.toml")),
    )?;
    let samples: Samples = toml::from_str(&std::fs::read_to_string(dir.join("samples.toml"))?)?;
    let mut checker = Checker::new(&schema);
    let mut unmapped = BTreeSet::new();

    let wire = root.join("fixtures/wire/rpc");
    for version in sorted_dirs(&wire)? {
        let conns = version.join("conns");
        for path in sorted_dirs(&conns)? {
            if path.extension().is_none_or(|e| e != "c2s") {
                continue;
            }
            let captured = split_connection(
                &std::fs::read(&path)?,
                &std::fs::read(path.with_extension("s2c"))?,
            )?;
            check_captured(
                &mut checker,
                &samples.rpc,
                &captured,
                ToOwned::to_owned,
                &mut unmapped,
            );
        }
        let records = snapshot_records(&std::fs::read(version.join("snapshot.snap"))?)?;
        check_captured(
            &mut checker,
            &samples.snapshot,
            &records,
            |l| l.trim_start_matches("snapshot ").to_owned(),
            &mut unmapped,
        );
    }
    for path in sorted_dirs(&root.join("fixtures/api/recorded"))? {
        let recording: serde_json::Value = serde_json::from_str(&std::fs::read_to_string(&path)?)?;
        let text = |v: &serde_json::Value, p: &str| {
            v.pointer(p)
                .and_then(serde_json::Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        let scenario = text(&recording, "/scenario");
        let steps = recording
            .pointer("/steps")
            .and_then(serde_json::Value::as_array);
        for step in steps.into_iter().flatten() {
            let key = format!("{scenario}/{}", text(step, "/name"));
            let body = step
                .pointer("/response/body")
                .unwrap_or(&serde_json::Value::Null);
            let status = step
                .pointer("/response/status")
                .and_then(serde_json::Value::as_u64);
            if status != Some(200) || body.is_string() {
                continue;
            }
            match samples.json.get(&key) {
                Some(ty) => checker.check(ty, &Node::from_json(body), Format::Json, &key),
                None => {
                    unmapped.insert(key);
                }
            }
        }
    }
    let mut lines: Vec<String> = checker
        .findings()
        .into_iter()
        .map(|(f, n)| format!("{} {}.{} ×{n}: {}", f.category, f.ty, f.key, f.detail))
        .collect();
    let clean = lines.is_empty() && unmapped.is_empty();
    lines.extend(unmapped.iter().map(|u| format!("unmapped sample {u}")));
    if !checker.externals().is_empty() {
        lines.push(format!(
            "external types (not checked): {:?}",
            checker.externals()
        ));
    }
    Ok((lines, clean))
}

fn check_captured(
    checker: &mut Checker<'_>,
    map: &BTreeMap<String, String>,
    captured: &[Captured],
    key: impl Fn(&str) -> String,
    unmapped: &mut BTreeSet<String>,
) {
    for c in captured {
        let k = key(&c.label);
        match map.get(&k) {
            Some(ty) if ty == "-" => {}
            Some(ty) => checker.check(ty, &Node::from_msgpack(&c.value), Format::Msgpack, &c.label),
            None => {
                unmapped.insert(c.label.clone());
            }
        }
    }
}

fn sorted_dirs(dir: &Path) -> Result<Vec<std::path::PathBuf>> {
    let mut paths: Vec<_> = std::fs::read_dir(dir)
        .with_context(|| format!("reading {}", dir.display()))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .collect();
    paths.sort();
    Ok(paths)
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = r#"
[types.Outer]
[[types.Outer.fields]]
name = "Name"
wire = "Name"
type = "string"
[[types.Outer.fields]]
name = "Count"
wire = "Count"
type = "uint64"
omitempty = true
[[types.Outer.fields]]
embedded = true
type = "*Meta"
[[types.Outer.fields]]
name = "Hidden"
wire = "Hidden"
type = "string"
skip = true
[[types.Outer.fields]]
name = "Items"
wire = "Items"
type = "[]*Inner"
[[types.Outer.fields]]
name = "ByKey"
wire = "ByKey"
type = "map[string]Inner"
[[types.Outer.fields]]
name = "When"
wire = "When"
type = "time.Time"
omitempty = true

[types.Meta]
[[types.Meta.fields]]
name = "Index"
wire = "Index"
type = "uint64"

[types.Inner]
[[types.Inner.fields]]
name = "Ok"
wire = "Ok"
type = "bool"

[types.Names]
underlying = "[]string"
"#;

    const OVERLAY: &str = r#"
[types.Outer.change]
Name = { omitempty = true, evidence = "absent" }
[types.Outer]
add = [{ name = "Extra", wire = "Extra", type = "float64", only = "json", evidence = "x" }]
[types.New]
evidence = "new"
fields = [{ name = "Ratio", wire = "Ratio", type = "float64" }]
"#;

    fn schema(dir: &tempfile::TempDir, overlay: &str) -> Result<Schema> {
        std::fs::write(dir.path().join("base.toml"), BASE)?;
        std::fs::write(dir.path().join("overlay.toml"), overlay)?;
        Schema::load(
            &dir.path().join("base.toml"),
            Some(&dir.path().join("overlay.toml")),
        )
    }

    fn json(text: &str) -> Node {
        Node::from_json(&serde_json::from_str(text).unwrap())
    }

    fn findings(schema: &Schema, ty: &str, node: &Node, format: Format) -> Vec<String> {
        let mut c = Checker::new(schema);
        c.check(ty, node, format, "s");
        c.findings()
            .into_iter()
            .map(|(f, n)| format!("{} {}.{} x{n}", f.category, f.ty, f.key))
            .collect()
    }

    #[test]
    fn overlay_patches_adds_and_defines() {
        let dir = tempfile::tempdir().unwrap();
        let s = schema(&dir, OVERLAY).unwrap();
        let wires: Vec<&str> = s
            .wire_fields("Outer")
            .unwrap()
            .iter()
            .filter_map(|f| f.wire.as_deref())
            .collect();
        // Embedded Meta inlined, skipped Hidden dropped, Extra added.
        assert_eq!(
            wires,
            ["Name", "Count", "Index", "Items", "ByKey", "When", "Extra"]
        );
        assert!(s.wire_fields("Outer").unwrap()[0].omitempty);
        assert!(s.types.contains_key("New"));
        assert!(s.wire_fields("Names").is_none());
        assert!(s.wire_fields("Nope").is_none());

        assert!(
            schema(&dir, "[types.Ghost]\nadd = []")
                .unwrap_err()
                .to_string()
                .contains("unknown type Ghost")
        );
        let bad = "[types.Outer.change]\nGhost = { omitempty = true, evidence = \"x\" }";
        assert!(
            schema(&dir, bad)
                .unwrap_err()
                .to_string()
                .contains("unknown field Outer.Ghost")
        );
        let ty = "[types.Outer.change]\nCount = { type = \"int64\", evidence = \"signed\" }";
        assert_eq!(
            schema(&dir, ty).unwrap().wire_fields("Outer").unwrap()[1].ty,
            "int64"
        );
        std::fs::write(dir.path().join("broken.toml"), "[[[").unwrap();
        assert!(Schema::load(&dir.path().join("broken.toml"), None).is_err());
    }

    #[test]
    fn checker_reports_each_category() {
        let dir = tempfile::tempdir().unwrap();
        let s = schema(&dir, OVERLAY).unwrap();
        // Clean JSON object (Extra is JSON-only, placeholders count as set).
        let ok = json(
            r#"{"Name":"a","Index":"<index:1>","Items":[{"Ok":true},null],"ByKey":{"k":{"Ok":false}},"Extra":1.5}"#,
        );
        assert_eq!(
            findings(&s, "Outer", &ok, Format::Json),
            Vec::<String>::new()
        );
        // Missing non-omitempty, zero omitempty, unknown key, wrong kinds.
        let bad = json(
            r#"{"Count":0,"Index":"x","Items":{},"ByKey":[],"Zzz":1,"When":"0001-01-01T00:00:00Z"}"#,
        );
        assert_eq!(
            findings(&s, "Outer", &bad, Format::Json),
            [
                "kind []*Inner.s.Items x1",
                "kind map[string]Inner.s.ByKey x1",
                "kind uint64.s.Index x1",
                "missing-field Outer.Extra x1",
                "unknown-key Outer.Zzz x1",
                "zero-omitempty Outer.Count x1",
                "zero-omitempty Outer.When x1",
            ]
        );
        // msgpack: Extra is JSON-only and so unknown there; time is 15 raw bytes.
        let mut zero_time = vec![1u8];
        zero_time.extend([0; 12]);
        zero_time.extend([0xff, 0xff]);
        let mp = Value::Map(vec![
            (Value::str("Name"), Value::str("a")),
            (Value::str("Index"), Value::Uint(3)),
            (Value::str("Items"), Value::Nil),
            (Value::str("ByKey"), Value::Nil),
            (Value::str("When"), Value::Raw(zero_time)),
            (Value::str("Extra"), Value::F64(1.0)),
        ]);
        assert_eq!(
            findings(&s, "Outer", &Node::from_msgpack(&mp), Format::Msgpack),
            ["unknown-key Outer.Extra x1", "zero-omitempty Outer.When x1"]
        );
        // Scalars, pointers, aliases, externals and non-maps.
        assert_eq!(
            findings(&s, "Names", &json(r#"["a"]"#), Format::Json),
            Vec::<String>::new()
        );
        assert_eq!(
            findings(&s, "*New", &json(r#"{"Ratio":2}"#), Format::Json),
            Vec::<String>::new()
        );
        assert_eq!(
            findings(&s, "Inner", &json("3"), Format::Json),
            ["kind Inner.s x1"]
        );
        assert_eq!(
            findings(&s, "[]byte", &json(r#""YWJj""#), Format::Json),
            Vec::<String>::new()
        );
        assert_eq!(
            findings(&s, "net.IP", &json(r#""10.0.0.1""#), Format::Json),
            Vec::<String>::new()
        );
        assert_eq!(
            findings(&s, "interface{}", &json("[1]"), Format::Json),
            Vec::<String>::new()
        );
        assert_eq!(
            findings(
                &s,
                "time.Time",
                &json(r#""2026-01-01T00:00:00Z""#),
                Format::Json
            ),
            Vec::<String>::new()
        );
        assert_eq!(
            findings(&s, "string", &json("1"), Format::Json),
            ["kind string.s x1"]
        );
        let mut c = Checker::new(&s);
        c.check("pkg.Other", &json("1"), Format::Json, "s");
        assert!(c.externals().contains("pkg.Other"));
    }

    #[test]
    fn findings_keep_a_non_nil_sample() {
        let dir = tempfile::tempdir().unwrap();
        let s = schema(&dir, OVERLAY).unwrap();
        let mut c = Checker::new(&s);
        c.check(
            "Inner",
            &json(r#"{"Ok":true,"New":null}"#),
            Format::Json,
            "a",
        );
        c.check(
            "Inner",
            &json(r#"{"Ok":true,"New":"x"}"#),
            Format::Json,
            "b",
        );
        c.check("Inner", &json(r#"{"Ok":true,"New":7}"#), Format::Json, "c");
        let f = c.findings();
        assert_eq!(f.len(), 1);
        assert_eq!(f[0].1, 3);
        assert_eq!(f[0].0.detail, r#"b: string "x""#);
    }

    #[test]
    fn node_views_of_both_formats() {
        assert_eq!(Node::from_json(&serde_json::json!(1.5)), Node::Float);
        assert_eq!(
            Node::from_json(&serde_json::json!(u64::MAX)),
            Node::Int(i128::from(u64::MAX))
        );
        assert_eq!(
            Node::from_json(&serde_json::json!("<time>")),
            Node::Placeholder
        );
        assert_eq!(Node::from_msgpack(&Value::F32(1.0)), Node::Float);
        assert_eq!(Node::from_msgpack(&Value::Int(-1)), Node::Int(-1));
        assert_eq!(Node::from_msgpack(&Value::Bool(true)), Node::Bool(true));
        assert_eq!(
            Node::from_msgpack(&Value::Array(vec![Value::Nil])),
            Node::Array(vec![Node::Nil])
        );
        assert!(!is_zero_time(&Node::Int(0), Format::Json));
    }

    fn frame(kind: u8, flags: u16, id: u32, payload: &[u8]) -> Vec<u8> {
        let mut f = vec![0, kind];
        f.extend(flags.to_be_bytes());
        f.extend(id.to_be_bytes());
        f.extend(u32::try_from(payload.len()).unwrap().to_be_bytes());
        f.extend(payload);
        f
    }

    #[test]
    fn splits_yamux_rpc_streams() {
        let header = rsmad_codec::to_vec(&BTreeMap::from([
            ("Seq", Value::Uint(1)),
            ("ServiceMethod", Value::str("Status.Ping")),
        ]))
        .unwrap();
        let body = rsmad_codec::to_vec(&BTreeMap::from([("Region", "global")])).unwrap();
        let mut request = vec![1u8];
        request.extend(&header);
        request.extend(&body);
        let mut c2s = vec![6u8];
        c2s.extend(frame(1, 1, 1, &[]));
        c2s.extend(frame(0, 0, 1, &request));
        c2s.extend(frame(2, 0, 0, &[]));
        let s2c = frame(
            0,
            2,
            1,
            &rsmad_codec::to_vec(&BTreeMap::<String, u8>::new()).unwrap(),
        );
        let captured = split_connection(&c2s, &s2c).unwrap();
        let labels: Vec<&str> = captured.iter().map(|c| c.label.as_str()).collect();
        // The response stream carried no header: its method is unknown.
        assert_eq!(labels, [" response", "Status.Ping request"]);
        assert!(split_connection(&[6, 0, 0], &[]).is_err());
        assert!(split_connection(&[6], &frame(0, 0, 1, &[1])[..13]).is_ok());
        let mut truncated = frame(0, 0, 1, &[1, 2]);
        truncated.pop();
        assert!(split_connection(&[6], &truncated).is_err());
    }

    #[test]
    fn reads_snapshot_records() {
        let mut state = rsmad_codec::to_vec(&BTreeMap::<String, u8>::new()).unwrap();
        state.push(2);
        state.extend(rsmad_codec::to_vec(&BTreeMap::from([("Key", "jobs")])).unwrap());
        let mut tar = tar::Builder::new(Vec::new());
        let mut header = tar::Header::new_gnu();
        header.set_size(state.len() as u64);
        header.set_cksum();
        tar.append_data(&mut header, "state.bin", state.as_slice())
            .unwrap();
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        std::io::Write::write_all(&mut gz, &tar.into_inner().unwrap()).unwrap();
        let records = snapshot_records(&gz.finish().unwrap()).unwrap();
        assert_eq!(records.len(), 1);
        assert_eq!(records[0].label, "snapshot 2");
        assert_eq!(
            records[0].value.get("Key").and_then(Value::as_str),
            Some("jobs")
        );
    }
}
