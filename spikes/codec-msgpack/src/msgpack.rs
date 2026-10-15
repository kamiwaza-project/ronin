//! Generic msgpack values with go-msgpack v2's encoding rules.
//!
//! [`Value::encode_go`] re-encodes from the value alone, with no record of the
//! original bytes, so a byte-identical round trip proves the rules are
//! complete. The rules (docs/protocol/rpc.md §3):
//! - strings and byte slices: old-spec raw (fixraw, raw16, raw32; no str8);
//! - `bin` types only when the input used them;
//! - unsigned integers: smallest unsigned form;
//! - signed integers: positive fixint up to 127, otherwise the smallest
//!   *signed* form (a Go `int` of 300 is `d1 01 2c`, not `cd 01 2c`);
//! - float32 and float64 keep their width;
//! - maps keep their wire order (Go writes struct fields alphabetically).

use std::fmt;

#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Nil,
    Bool(bool),
    Uint(u64),
    Int(i64),
    F32(f32),
    F64(f64),
    /// fixraw/raw16/raw32, or str8 from new-spec writers.
    Raw(Vec<u8>),
    Bin(Vec<u8>),
    Ext(i8, Vec<u8>),
    Array(Vec<Value>),
    Map(Vec<(Value, Value)>),
}

#[derive(Debug, PartialEq)]
pub enum Error {
    /// More input is needed.
    Truncated,
    Invalid(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Error::Truncated => f.write_str("truncated"),
            Error::Invalid(s) => f.write_str(s),
        }
    }
}

impl std::error::Error for Error {}

impl Value {
    pub fn get(&self, key: &str) -> Option<&Value> {
        match self {
            Value::Map(entries) => entries
                .iter()
                .find(|(k, _)| matches!(k, Value::Raw(b) if b == key.as_bytes()))
                .map(|(_, v)| v),
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Raw(b) => std::str::from_utf8(b).ok(),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Value::Uint(u) => Some(*u),
            Value::Int(i) => u64::try_from(*i).ok(),
            _ => None,
        }
    }

    pub fn encode_go(&self, out: &mut Vec<u8>) {
        match self {
            Value::Nil => out.push(0xc0),
            Value::Bool(b) => out.push(if *b { 0xc3 } else { 0xc2 }),
            Value::Uint(u) => encode_uint(*u, out),
            Value::Int(i) => encode_int(*i, out),
            Value::F32(f) => {
                out.push(0xca);
                out.extend_from_slice(&f.to_bits().to_be_bytes());
            }
            Value::F64(f) => {
                out.push(0xcb);
                out.extend_from_slice(&f.to_bits().to_be_bytes());
            }
            Value::Raw(b) => {
                let n = b.len();
                if n < 32 {
                    out.push(0xa0 | n as u8);
                } else if n <= 0xffff {
                    out.push(0xda);
                    out.extend_from_slice(&(n as u16).to_be_bytes());
                } else {
                    out.push(0xdb);
                    out.extend_from_slice(&(n as u32).to_be_bytes());
                }
                out.extend_from_slice(b);
            }
            Value::Bin(b) => {
                let n = b.len();
                if n <= 0xff {
                    out.extend_from_slice(&[0xc4, n as u8]);
                } else if n <= 0xffff {
                    out.push(0xc5);
                    out.extend_from_slice(&(n as u16).to_be_bytes());
                } else {
                    out.push(0xc6);
                    out.extend_from_slice(&(n as u32).to_be_bytes());
                }
                out.extend_from_slice(b);
            }
            Value::Ext(t, data) => {
                match data.len() {
                    1 => out.push(0xd4),
                    2 => out.push(0xd5),
                    4 => out.push(0xd6),
                    8 => out.push(0xd7),
                    16 => out.push(0xd8),
                    n if n <= 0xff => out.extend_from_slice(&[0xc7, n as u8]),
                    n if n <= 0xffff => {
                        out.push(0xc8);
                        out.extend_from_slice(&(n as u16).to_be_bytes());
                    }
                    n => {
                        out.push(0xc9);
                        out.extend_from_slice(&(n as u32).to_be_bytes());
                    }
                }
                out.push(*t as u8);
                out.extend_from_slice(data);
            }
            Value::Array(items) => {
                encode_len(items.len(), 0x90, 0xdc, 0xdd, out);
                for item in items {
                    item.encode_go(out);
                }
            }
            Value::Map(entries) => {
                encode_len(entries.len(), 0x80, 0xde, 0xdf, out);
                for (k, v) in entries {
                    k.encode_go(out);
                    v.encode_go(out);
                }
            }
        }
    }

    pub fn to_go_bytes(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.encode_go(&mut out);
        out
    }

    /// Decodes one value from the front of `buf`: the value and bytes used.
    pub fn decode(buf: &[u8]) -> Result<(Value, usize), Error> {
        let mut r = Reader { buf, pos: 0 };
        let v = r.value(0)?;
        Ok((v, r.pos))
    }

    /// Visits every value in the tree.
    pub fn walk(&self, f: &mut impl FnMut(&Value)) {
        f(self);
        match self {
            Value::Array(items) => items.iter().for_each(|v| v.walk(f)),
            Value::Map(entries) => entries.iter().for_each(|(k, v)| {
                k.walk(f);
                v.walk(f);
            }),
            _ => {}
        }
    }
}

fn encode_uint(u: u64, out: &mut Vec<u8>) {
    if u < 0x80 {
        out.push(u as u8);
    } else if u <= 0xff {
        out.extend_from_slice(&[0xcc, u as u8]);
    } else if u <= 0xffff {
        out.push(0xcd);
        out.extend_from_slice(&(u as u16).to_be_bytes());
    } else if u <= 0xffff_ffff {
        out.push(0xce);
        out.extend_from_slice(&(u as u32).to_be_bytes());
    } else {
        out.push(0xcf);
        out.extend_from_slice(&u.to_be_bytes());
    }
}

fn encode_int(i: i64, out: &mut Vec<u8>) {
    if (-32..=127).contains(&i) {
        out.push(i as i8 as u8);
    } else if i >= i64::from(i8::MIN) && i < 0 {
        out.extend_from_slice(&[0xd0, i as i8 as u8]);
    } else if i >= i64::from(i16::MIN) && i <= i64::from(i16::MAX) {
        out.push(0xd1);
        out.extend_from_slice(&(i as i16).to_be_bytes());
    } else if i >= i64::from(i32::MIN) && i <= i64::from(i32::MAX) {
        out.push(0xd2);
        out.extend_from_slice(&(i as i32).to_be_bytes());
    } else {
        out.push(0xd3);
        out.extend_from_slice(&i.to_be_bytes());
    }
}

fn encode_len(n: usize, fix: u8, m16: u8, m32: u8, out: &mut Vec<u8>) {
    if n < 16 {
        out.push(fix | n as u8);
    } else if n <= 0xffff {
        out.push(m16);
        out.extend_from_slice(&(n as u16).to_be_bytes());
    } else {
        out.push(m32);
        out.extend_from_slice(&(n as u32).to_be_bytes());
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

const MAX_DEPTH: usize = 128;

impl Reader<'_> {
    fn take(&mut self, n: usize) -> Result<&[u8], Error> {
        let end = self.pos.checked_add(n).ok_or(Error::Truncated)?;
        let s = self.buf.get(self.pos..end).ok_or(Error::Truncated)?;
        self.pos = end;
        Ok(s)
    }

    fn be(&mut self, n: usize) -> Result<u64, Error> {
        Ok(self
            .take(n)?
            .iter()
            .fold(0u64, |acc, b| (acc << 8) | u64::from(*b)))
    }

    fn raw(&mut self, n: usize) -> Result<Vec<u8>, Error> {
        Ok(self.take(n)?.to_vec())
    }

    fn value(&mut self, depth: usize) -> Result<Value, Error> {
        if depth > MAX_DEPTH {
            return Err(Error::Invalid("nesting too deep".into()));
        }
        let tag = self.take(1)?[0];
        Ok(match tag {
            0x00..=0x7f => Value::Uint(u64::from(tag)),
            0x80..=0x8f => self.map(usize::from(tag & 0x0f), depth)?,
            0x90..=0x9f => self.array(usize::from(tag & 0x0f), depth)?,
            0xa0..=0xbf => Value::Raw(self.raw(usize::from(tag & 0x1f))?),
            0xc0 => Value::Nil,
            0xc1 => return Err(Error::Invalid("reserved tag 0xc1".into())),
            0xc2 => Value::Bool(false),
            0xc3 => Value::Bool(true),
            0xc4 => {
                let n = self.be(1)? as usize;
                Value::Bin(self.raw(n)?)
            }
            0xc5 => {
                let n = self.be(2)? as usize;
                Value::Bin(self.raw(n)?)
            }
            0xc6 => {
                let n = self.be(4)? as usize;
                Value::Bin(self.raw(n)?)
            }
            0xc7..=0xc9 => {
                let n = self.be(1 << (tag - 0xc7))? as usize;
                let t = self.take(1)?[0] as i8;
                Value::Ext(t, self.raw(n)?)
            }
            0xca => Value::F32(f32::from_bits(self.be(4)? as u32)),
            0xcb => Value::F64(f64::from_bits(self.be(8)?)),
            0xcc => Value::Uint(self.be(1)?),
            0xcd => Value::Uint(self.be(2)?),
            0xce => Value::Uint(self.be(4)?),
            0xcf => Value::Uint(self.be(8)?),
            0xd0 => Value::Int(i64::from(self.be(1)? as u8 as i8)),
            0xd1 => Value::Int(i64::from(self.be(2)? as u16 as i16)),
            0xd2 => Value::Int(i64::from(self.be(4)? as u32 as i32)),
            0xd3 => Value::Int(self.be(8)? as i64),
            0xd4..=0xd8 => {
                let t = self.take(1)?[0] as i8;
                Value::Ext(t, self.raw(1 << (tag - 0xd4))?)
            }
            0xd9 => {
                let n = self.be(1)? as usize;
                Value::Raw(self.raw(n)?)
            }
            0xda => {
                let n = self.be(2)? as usize;
                Value::Raw(self.raw(n)?)
            }
            0xdb => {
                let n = self.be(4)? as usize;
                Value::Raw(self.raw(n)?)
            }
            0xdc => {
                let n = self.be(2)? as usize;
                self.array(n, depth)?
            }
            0xdd => {
                let n = self.be(4)? as usize;
                self.array(n, depth)?
            }
            0xde => {
                let n = self.be(2)? as usize;
                self.map(n, depth)?
            }
            0xdf => {
                let n = self.be(4)? as usize;
                self.map(n, depth)?
            }
            0xe0..=0xff => Value::Int(i64::from(tag as i8)),
        })
    }

    fn array(&mut self, n: usize, depth: usize) -> Result<Value, Error> {
        let mut items = Vec::with_capacity(n.min(self.buf.len().saturating_sub(self.pos)));
        for _ in 0..n {
            items.push(self.value(depth + 1)?);
        }
        Ok(Value::Array(items))
    }

    fn map(&mut self, n: usize, depth: usize) -> Result<Value, Error> {
        let mut entries = Vec::with_capacity(n.min(self.buf.len().saturating_sub(self.pos)));
        for _ in 0..n {
            let k = self.value(depth + 1)?;
            let v = self.value(depth + 1)?;
            entries.push((k, v));
        }
        Ok(Value::Map(entries))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn go_integer_rules() {
        assert_eq!(Value::Int(300).to_go_bytes(), [0xd1, 0x01, 0x2c]);
        assert_eq!(Value::Uint(300).to_go_bytes(), [0xcd, 0x01, 0x2c]);
        assert_eq!(Value::Int(-1).to_go_bytes(), [0xff]);
        assert_eq!(Value::Int(-100).to_go_bytes(), [0xd0, 0x9c]);
        assert_eq!(Value::Int(100).to_go_bytes(), [0x64]);
    }

    #[test]
    fn strings_are_old_spec_raw() {
        let s = Value::Raw(vec![b'x'; 36]);
        assert_eq!(&s.to_go_bytes()[..3], [0xda, 0x00, 36]);
        // str8 input decodes as Raw and re-encodes as raw16.
        let (v, _) = Value::decode(&[0xd9, 1, b'a']).unwrap();
        assert_eq!(v.to_go_bytes(), [0xa1, b'a']);
    }

    #[test]
    fn truncation_is_distinguished() {
        assert_eq!(Value::decode(&[0xda, 0]), Err(Error::Truncated));
        assert!(matches!(Value::decode(&[0xc1]), Err(Error::Invalid(_))));
    }
}
