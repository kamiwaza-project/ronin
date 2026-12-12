//! Filter expressions for the list routes (API-005; go-bexpr README and the
//! Nomad "Filtering" docs; jobs HTTP API plan Q32, Q33).
//!
//! [`parse`] reads an expression: matches combined with `and`, `or`, `not`
//! and parentheses (`not` binds tightest, then `and`, then `or`). A match
//! is one of `S == V`, `S != V`, `S is empty`, `S is not empty`, `V in S`,
//! `V not in S`, `S contains V`, `S not contains V`, `S matches V` and
//! `S not matches V`, with a selector `S` (identifiers joined by `.` or
//! followed by `["key"]`) and a value `V` (a double-quoted string with `\"`
//! and `\\` escapes, a backtick raw string, or a bare word). Keywords are
//! lowercase. A `matches` value is a regular expression, compiled here.

use std::collections::HashMap;
use std::fmt;

use regex::Regex;

/// A parsed filter expression.
#[derive(Debug, Clone)]
pub struct Filter {
    expr: Expr,
    #[allow(dead_code, reason = "read by the evaluation (plan Task 27)")]
    regexes: HashMap<String, Regex>,
}

/// The expression tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expr {
    /// Both sides hold.
    And(Box<Expr>, Box<Expr>),
    /// Either side holds.
    Or(Box<Expr>, Box<Expr>),
    /// The inner expression does not hold.
    Not(Box<Expr>),
    /// One match: the selector, the operator and the value (none for the
    /// emptiness tests). `V in S` keeps `S` as the selector.
    Match {
        /// The selector's path.
        selector: Vec<String>,
        /// The operator.
        op: Op,
        /// The value.
        value: Option<String>,
    },
}

/// A match operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[allow(missing_docs, reason = "each variant names its operator")]
pub enum Op {
    Equal,
    NotEqual,
    IsEmpty,
    IsNotEmpty,
    In,
    NotIn,
    Contains,
    NotContains,
    Matches,
    NotMatches,
}

/// Why a filter does not parse or cannot be evaluated.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FilterError {
    /// The expression does not parse; `at` is the byte offset.
    Parse {
        /// Where, as a byte offset into the expression.
        at: usize,
        /// What is wrong.
        message: String,
    },
    /// A match cannot be evaluated on an item.
    Eval {
        /// The selector, as written with dots.
        selector: String,
        /// What is wrong.
        message: String,
    },
}

impl fmt::Display for FilterError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Parse { at, message } => write!(f, "{message} at {at}"),
            Self::Eval { selector, message } => write!(f, "{selector}: {message}"),
        }
    }
}

impl std::error::Error for FilterError {}

impl Filter {
    /// The expression tree.
    #[must_use]
    pub fn expr(&self) -> &Expr {
        &self.expr
    }
}

/// Parses `src` (module docs).
///
/// # Errors
/// [`FilterError::Parse`] when it is not an expression, or a `matches`
/// value is not a regular expression.
pub fn parse(src: &str) -> Result<Filter, FilterError> {
    let tokens = tokenize(src)?;
    let mut p = Parser {
        tokens,
        pos: 0,
        end: src.len(),
        regexes: HashMap::new(),
    };
    let expr = p.or()?;
    if let Some(t) = p.tokens.get(p.pos) {
        return Err(parse_error(t.at, "unexpected token"));
    }
    Ok(Filter {
        expr,
        regexes: p.regexes,
    })
}

fn parse_error(at: usize, message: &str) -> FilterError {
    FilterError::Parse {
        at,
        message: message.to_owned(),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Kind {
    Open,
    Close,
    Equal,
    NotEqual,
    /// A quoted or raw string.
    Str(String),
    /// A bare word, with its selector path when it is a selector.
    Word(String, Option<Vec<String>>),
}

#[derive(Debug, Clone)]
struct Token {
    kind: Kind,
    at: usize,
}

fn tokenize(src: &str) -> Result<Vec<Token>, FilterError> {
    let mut tokens = Vec::new();
    let mut chars = src.char_indices().peekable();
    while let Some(&(at, c)) = chars.peek() {
        let kind = match c {
            c if c.is_whitespace() => {
                chars.next();
                continue;
            }
            '(' => {
                chars.next();
                Kind::Open
            }
            ')' => {
                chars.next();
                Kind::Close
            }
            '=' | '!' => {
                chars.next();
                match chars.next() {
                    Some((_, '=')) if c == '=' => Kind::Equal,
                    Some((_, '=')) => Kind::NotEqual,
                    _ => return Err(parse_error(at, "expected == or !=")),
                }
            }
            '"' | '`' => {
                chars.next();
                Kind::Str(string(&mut chars, at, c)?)
            }
            _ => word(&mut chars)?,
        };
        tokens.push(Token { kind, at });
    }
    Ok(tokens)
}

type Chars<'a> = std::iter::Peekable<std::str::CharIndices<'a>>;

/// A quoted (`"…"`, with `\"` and `\\`) or raw (`` `…` ``) string whose
/// opening `quote` at `at` was just read.
fn string(chars: &mut Chars<'_>, at: usize, quote: char) -> Result<String, FilterError> {
    let mut out = String::new();
    loop {
        match chars.next() {
            None => return Err(parse_error(at, "unterminated string")),
            Some((_, c)) if c == quote => return Ok(out),
            Some((i, '\\')) if quote == '"' => match chars.next() {
                Some((_, c @ ('"' | '\\'))) => out.push(c),
                _ => return Err(parse_error(i, "invalid escape")),
            },
            Some((_, c)) => out.push(c),
        }
    }
}

/// A bare word, up to whitespace, a parenthesis, a quote, `=` or `!`. It
/// is also a selector when its dotted segments are identifiers and each
/// `["key"]` closes a segment.
fn word(chars: &mut Chars<'_>) -> Result<Kind, FilterError> {
    let mut text = String::new();
    let mut segments: Vec<String> = Vec::new();
    let mut current = String::new();
    let mut after_key = false;
    let mut valid = true;
    while let Some(&(at, c)) = chars.peek() {
        if c.is_whitespace() || matches!(c, '(' | ')' | '"' | '`' | '=' | '!') {
            break;
        }
        chars.next();
        text.push(c);
        match c {
            '.' | '[' => {
                if !after_key {
                    valid &= is_ident(&current);
                    segments.push(std::mem::take(&mut current));
                }
                after_key = false;
                if c == '[' {
                    let Some((quote_at, '"')) = chars.next() else {
                        return Err(parse_error(at, "expected a quoted key"));
                    };
                    let key = string(chars, quote_at, '"')?;
                    if chars.next().map(|(_, c)| c) != Some(']') {
                        return Err(parse_error(at, "expected ]"));
                    }
                    text.push('"');
                    text.push_str(&key);
                    text.push_str("\"]");
                    segments.push(key);
                    after_key = true;
                }
            }
            c => {
                // Nothing may follow a key but `.` or `[`.
                valid &= !after_key;
                current.push(c);
            }
        }
    }
    if !after_key {
        valid &= is_ident(&current);
        segments.push(current);
    }
    Ok(Kind::Word(text, valid.then_some(segments)))
}

fn is_ident(s: &str) -> bool {
    let mut chars = s.chars();
    chars
        .next()
        .is_some_and(|c| c.is_ascii_alphabetic() || c == '_')
        && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

struct Parser {
    tokens: Vec<Token>,
    pos: usize,
    end: usize,
    regexes: HashMap<String, Regex>,
}

impl Parser {
    fn peek(&self) -> Option<&Kind> {
        self.tokens.get(self.pos).map(|t| &t.kind)
    }

    fn peek_at(&self, ahead: usize) -> Option<&Kind> {
        self.tokens.get(self.pos + ahead).map(|t| &t.kind)
    }

    fn at(&self) -> usize {
        self.tokens.get(self.pos).map_or(self.end, |t| t.at)
    }

    fn next(&mut self) -> Option<Kind> {
        let t = self.tokens.get(self.pos).map(|t| t.kind.clone());
        self.pos += 1;
        t
    }

    fn keyword(&self, ahead: usize, word: &str) -> bool {
        matches!(self.peek_at(ahead), Some(Kind::Word(w, _)) if w == word)
    }

    fn or(&mut self) -> Result<Expr, FilterError> {
        let mut left = self.and()?;
        while self.keyword(0, "or") {
            self.pos += 1;
            left = Expr::Or(Box::new(left), Box::new(self.and()?));
        }
        Ok(left)
    }

    fn and(&mut self) -> Result<Expr, FilterError> {
        let mut left = self.unary()?;
        while self.keyword(0, "and") {
            self.pos += 1;
            left = Expr::And(Box::new(left), Box::new(self.unary()?));
        }
        Ok(left)
    }

    fn unary(&mut self) -> Result<Expr, FilterError> {
        if self.keyword(0, "not") {
            self.pos += 1;
            return Ok(Expr::Not(Box::new(self.unary()?)));
        }
        if self.peek() == Some(&Kind::Open) {
            self.pos += 1;
            let inner = self.or()?;
            if self.peek() != Some(&Kind::Close) {
                return Err(parse_error(self.at(), "expected )"));
            }
            self.pos += 1;
            return Ok(inner);
        }
        self.matching()
    }

    fn matching(&mut self) -> Result<Expr, FilterError> {
        // `V in S` / `V not in S`.
        let value_first =
            self.keyword(1, "in") || (self.keyword(1, "not") && self.keyword(2, "in"));
        if value_first {
            let value = self.value()?;
            let op = if self.keyword(0, "not") {
                self.pos += 2;
                Op::NotIn
            } else {
                self.pos += 1;
                Op::In
            };
            let selector = self.selector()?;
            return Ok(Expr::Match {
                selector,
                op,
                value: Some(value),
            });
        }
        let selector = self.selector()?;
        let at = self.at();
        let op = match self.next() {
            Some(Kind::Equal) => Op::Equal,
            Some(Kind::NotEqual) => Op::NotEqual,
            Some(Kind::Word(w, _)) => match w.as_str() {
                "contains" => Op::Contains,
                "matches" => Op::Matches,
                "is" => {
                    let negated = self.keyword(0, "not");
                    if negated {
                        self.pos += 1;
                    }
                    if !self.keyword(0, "empty") {
                        return Err(parse_error(self.at(), "expected empty"));
                    }
                    self.pos += 1;
                    let op = if negated { Op::IsNotEmpty } else { Op::IsEmpty };
                    return Ok(Expr::Match {
                        selector,
                        op,
                        value: None,
                    });
                }
                "not" if self.keyword(0, "contains") => {
                    self.pos += 1;
                    Op::NotContains
                }
                "not" if self.keyword(0, "matches") => {
                    self.pos += 1;
                    Op::NotMatches
                }
                _ => return Err(parse_error(at, "expected an operator")),
            },
            _ => return Err(parse_error(at, "expected an operator")),
        };
        let value = self.value()?;
        if matches!(op, Op::Matches | Op::NotMatches) && !self.regexes.contains_key(&value) {
            let re = Regex::new(&value).map_err(|e| parse_error(at, &e.to_string()))?;
            self.regexes.insert(value.clone(), re);
        }
        Ok(Expr::Match {
            selector,
            op,
            value: Some(value),
        })
    }

    fn selector(&mut self) -> Result<Vec<String>, FilterError> {
        let at = self.at();
        match self.next() {
            Some(Kind::Word(_, Some(path))) => Ok(path),
            _ => Err(parse_error(at, "expected a selector")),
        }
    }

    fn value(&mut self) -> Result<String, FilterError> {
        let at = self.at();
        match self.next() {
            Some(Kind::Str(s) | Kind::Word(s, _)) => Ok(s),
            _ => Err(parse_error(at, "expected a value")),
        }
    }
}
