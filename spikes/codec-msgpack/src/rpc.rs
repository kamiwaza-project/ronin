//! Splits a recorded Nomad RPC connection into msgpack messages
//! (docs/protocol/rpc.md §1–§2): connection preamble byte, yamux frames,
//! per-stream RPC type byte, then a sequence of msgpack values.

use std::collections::BTreeMap;

use crate::msgpack::{Error, Value};

/// yamux frame types.
const DATA: u8 = 0;
const WINDOW_UPDATE: u8 = 1;
const PING: u8 = 2;
const GO_AWAY: u8 = 3;
/// yamux flags.
const SYN: u16 = 1;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum Dir {
    ClientToServer,
    ServerToClient,
}

#[derive(Debug)]
pub struct Message {
    pub dir: Dir,
    pub stream: u32,
    /// The RPC type byte the stream's opener sent first.
    pub stream_type: u8,
    pub index: usize,
    pub bytes: Vec<u8>,
}

#[derive(Debug, Default)]
pub struct Split {
    pub preamble: Option<u8>,
    pub frames: usize,
    pub streams: usize,
    pub messages: Vec<Message>,
    /// Streams whose bytes did not end on a message boundary (e.g. the
    /// capture stopped mid-message): stream id, direction, leftover bytes.
    pub incomplete: Vec<(u32, Dir, usize)>,
}

/// Payload bytes per (stream, direction) in arrival order, and who opened
/// each stream.
#[derive(Default)]
struct Streams {
    data: BTreeMap<(u32, Dir), Vec<u8>>,
    opener: BTreeMap<u32, Dir>,
}

fn read_frames(buf: &[u8], dir: Dir, streams: &mut Streams) -> Result<usize, Error> {
    let mut pos = 0;
    let mut frames = 0;
    while pos < buf.len() {
        let header = buf.get(pos..pos + 12).ok_or(Error::Truncated)?;
        if header[0] != 0 {
            return Err(Error::Invalid(format!(
                "yamux version {} at {pos}",
                header[0]
            )));
        }
        let kind = header[1];
        let flags = u16::from_be_bytes([header[2], header[3]]);
        let id = u32::from_be_bytes([header[4], header[5], header[6], header[7]]);
        let len = u32::from_be_bytes([header[8], header[9], header[10], header[11]]) as usize;
        pos += 12;
        frames += 1;
        if flags & SYN != 0 && id != 0 {
            streams.opener.entry(id).or_insert(dir);
        }
        match kind {
            DATA => {
                let payload = buf.get(pos..pos + len).ok_or(Error::Truncated)?;
                streams
                    .data
                    .entry((id, dir))
                    .or_default()
                    .extend_from_slice(payload);
                pos += len;
            }
            WINDOW_UPDATE | PING | GO_AWAY => {}
            other => return Err(Error::Invalid(format!("yamux type {other} at {pos}"))),
        }
    }
    Ok(frames)
}

/// Splits one connection. `c2s` starts with the connection preamble byte.
pub fn split(c2s: &[u8], s2c: &[u8]) -> Result<Split, Error> {
    let (&preamble, frames_c2s) = c2s.split_first().ok_or(Error::Truncated)?;
    let mut streams = Streams::default();
    let mut out = Split {
        preamble: Some(preamble),
        ..Split::default()
    };
    out.frames += read_frames(frames_c2s, Dir::ClientToServer, &mut streams)?;
    out.frames += read_frames(s2c, Dir::ServerToClient, &mut streams)?;
    out.streams = streams.opener.len();

    let mut stream_types = BTreeMap::new();
    for ((id, dir), data) in &streams.data {
        let opener = streams.opener.get(id).copied();
        let mut body = data.as_slice();
        if opener == Some(*dir) {
            let (&t, rest) = body.split_first().ok_or(Error::Truncated)?;
            stream_types.insert(*id, t);
            body = rest;
        }
        let stream_type = *stream_types.get(id).unwrap_or(&0);
        let mut index = 0;
        while !body.is_empty() {
            match Value::decode(body) {
                Ok((_, used)) => {
                    out.messages.push(Message {
                        dir: *dir,
                        stream: *id,
                        stream_type,
                        index,
                        bytes: body[..used].to_vec(),
                    });
                    body = &body[used..];
                    index += 1;
                }
                Err(Error::Truncated) => {
                    out.incomplete.push((*id, *dir, body.len()));
                    break;
                }
                Err(e) => {
                    return Err(Error::Invalid(format!(
                        "stream {id} {dir:?} message {index}: {e}"
                    )));
                }
            }
        }
    }
    // Responder streams were visited before their opener's type byte may
    // have been seen (BTreeMap order puts c2s first, so only s2c-opened
    // streams are affected); fix up their recorded type.
    for m in &mut out.messages {
        if m.stream_type == 0 {
            m.stream_type = *stream_types.get(&m.stream).unwrap_or(&0);
        }
    }
    Ok(out)
}

/// For RPC streams (type 0x01), names the method of each request/response
/// header; returns (method, is_header) per message.
pub fn label(messages: &[Message]) -> Vec<Option<String>> {
    messages
        .iter()
        .map(|m| {
            let (v, _) = Value::decode(&m.bytes).ok()?;
            v.get("ServiceMethod")
                .and_then(Value::as_str)
                .map(str::to_string)
        })
        .collect()
}
