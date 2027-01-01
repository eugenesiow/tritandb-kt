//! TritanDB's query and ingest languages, shared by `tritan-server` and the language bindings
//! so they speak one dialect: SQL and InfluxQL compiled to a [`Query`] (this module), InfluxDB
//! line protocol ([`lp`]), time helpers ([`timefmt`]) and the bindings' write path ([`ingest`]).
//!
//! A time-series SQL subset, compiled to a [`Query`]:
//!
//! ```text
//! SELECT item [, item ...] FROM table
//!   [WHERE pred [AND pred ...]]
//!   [GROUP BY time_bucket(...) | tag [, ...]]
//!   [FILL(none | null | previous | linear)]
//!   [ORDER BY time [ASC | DESC]]
//!   [LIMIT n [OFFSET m]]
//!
//! item: *  |  time  |  field  |  tag  |  agg(field) [AS name]
//!       |  time_bucket(INTERVAL '1 hour', time) [AS name]       (also date_bin)
//!       |  sma(field, INTERVAL '5 minutes')  |  ema(field, INTERVAL '5 minutes')
//! agg:  count sum avg (mean) min max first last time_weighted_avg m4 increase rate
//! pred: time (= | < | <= | > | >=) t  |  time BETWEEN t AND t
//!       |  tag = 'v'  |  tag (!= | <>) 'v'  |  tag [NOT] IN ('v', ...)
//! t:    integer (database units) | 'RFC 3339' | now() ; each optionally ± INTERVAL '...'
//! ```
//!
//! Identifiers may be double-quoted; keywords are case-insensitive. A query with aggregates
//! returns one row per bucket and group: grouped by the listed tags (by series when they are
//! every tag key), or overall.

pub mod handle;
pub mod ingest;
pub mod json;
pub mod lp;
pub mod timefmt;

use crate::timefmt::{ns_to_units, parse_duration, parse_rfc3339};
use regex_lite::Regex;
use std::collections::{BTreeMap, BTreeSet};
use std::time::Duration;
use tritan::{
    Agg, AggKind, CmpOp, ColumnType, FieldDef, FieldFilter, Fill, GroupBy, Num, Query, Select,
    TagFilter, Value, Window,
};

/// What a statement needs to know about its table.
#[derive(Debug, Clone, Default)]
pub struct TableInfo {
    /// Fields, in order.
    pub fields: Vec<FieldDef>,
    /// Tag key -> the values its series have.
    pub tags: BTreeMap<String, BTreeSet<String>>,
}

/// Looks up a table.
pub type TableOf<'a> = dyn Fn(&str) -> Result<TableInfo, String> + 'a;

/// The query language.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Dialect {
    /// The SQL subset above.
    Sql,
    /// InfluxQL (InfluxDB 1.x): `GROUP BY time(1m)`, `GROUP BY *`, `fill(...)` defaulting to
    /// null, nanosecond integer times, duration literals (`now() - 1h`), `/regex/` matchers,
    /// raw queries grouped by tags, and LIMIT/OFFSET per series.
    InfluxQl,
}

/// A compiled statement: the query plus how its batches become output rows.
#[derive(Debug, Clone, PartialEq)]
pub struct Plan {
    /// The engine query.
    pub query: Query,
    /// Output columns, in order.
    pub columns: Vec<OutCol>,
    /// `ORDER BY time`: `Some(desc)`.
    pub order: Option<bool>,
    /// `LIMIT`.
    pub limit: Option<usize>,
    /// `OFFSET`.
    pub offset: usize,
    /// The table.
    pub table: String,
    /// InfluxQL: tags that split the output into series (`GROUP BY` tags).
    pub group_tags: Vec<String>,
    /// InfluxQL: the time to report for aggregates without `GROUP BY time` (the range start).
    pub fixed_time: Option<i64>,
}

/// An InfluxQL statement.
#[derive(Debug, Clone, PartialEq)]
pub enum Statement {
    /// A query.
    Select(Box<Plan>),
    /// `SHOW DATABASES`.
    ShowDatabases,
    /// `SHOW MEASUREMENTS`, with an optional `LIMIT`.
    ShowMeasurements(Option<usize>),
    /// `SHOW TAG KEYS [FROM m]`.
    ShowTagKeys(Option<String>),
    /// `SHOW TAG VALUES [FROM m] WITH KEY ...`: the keys selected by `=`, `IN` or a regex.
    ShowTagValues(Option<String>, KeySel),
    /// `SHOW FIELD KEYS [FROM m]`.
    ShowFieldKeys(Option<String>),
    /// `SHOW RETENTION POLICIES`.
    ShowRetentionPolicies,
}

/// The tag keys of `SHOW TAG VALUES ... WITH KEY`.
#[derive(Debug, Clone)]
pub enum KeySel {
    /// `= "k"` or `IN ("a", "b")`.
    Keys(Vec<String>),
    /// `=~ /re/`.
    Regex(Regex),
}

impl PartialEq for KeySel {
    fn eq(&self, o: &KeySel) -> bool {
        match (self, o) {
            (KeySel::Keys(a), KeySel::Keys(b)) => a == b,
            (KeySel::Regex(a), KeySel::Regex(b)) => a.as_str() == b.as_str(),
            _ => false,
        }
    }
}

impl KeySel {
    /// True if the key is selected.
    pub fn matches(&self, k: &str) -> bool {
        match self {
            KeySel::Keys(v) => v.iter().any(|x| x == k),
            KeySel::Regex(r) => r.is_match(k),
        }
    }
}

/// An output column.
#[derive(Debug, Clone, PartialEq)]
pub enum OutCol {
    /// The row timestamp (bucket start for aggregates).
    Time(String),
    /// A tag of the row's series or group.
    Tag {
        /// Column name.
        name: String,
        /// Tag key.
        key: String,
    },
    /// A column of the engine's batches.
    Value {
        /// Column name.
        name: String,
        /// Index into the batch columns.
        index: usize,
        /// Type.
        ty: ColumnType,
    },
}

impl OutCol {
    /// The column's name.
    pub fn name(&self) -> &str {
        match self {
            OutCol::Time(n) | OutCol::Tag { name: n, .. } | OutCol::Value { name: n, .. } => n,
        }
    }
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String, bool), // name, quoted
    Str(String),
    Num(String),
    /// A number directly followed by letters: an InfluxQL duration (`5m`, `100ms`).
    Dur(String),
    /// An InfluxQL `/regex/` (after `=~` or `!~`).
    Regex(String),
    Sym(&'static str),
    /// A placeholder: `$1` (positional, from 1) or `$name`.
    Param(String),
    /// A bound parameter's value: a constant, never a name or keyword.
    Lit(Value),
}

/// Values for the placeholders of a query: `$1`, `$2`, ... in order, and `$name` by name.
/// A value stands where a constant may: compared with a field, as a tag value, or as a time
/// (an integer in database units, or an RFC 3339 string). It is never parsed as query text, so
/// it cannot change the query's structure. Values a query does not use are ignored (an InfluxQL
/// request applies one set to all its statements).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Params {
    positional: Vec<Value>,
    named: BTreeMap<String, Value>,
}

impl Params {
    /// No values.
    pub fn new() -> Params {
        Params::default()
    }

    /// Adds the next positional value (`$1` first).
    pub fn push(mut self, v: impl Into<Value>) -> Params {
        self.positional.push(v.into());
        self
    }

    /// Sets the value of `$name` (a name of digits, such as `"1"`, sets `$1`).
    pub fn set(mut self, name: impl Into<String>, v: impl Into<Value>) -> Params {
        self.named.insert(name.into(), v.into());
        self
    }

    /// True if no value is set.
    pub fn is_empty(&self) -> bool {
        self.positional.is_empty() && self.named.is_empty()
    }

    fn get(&self, name: &str) -> Option<&Value> {
        self.named.get(name).or_else(|| {
            let i = name.parse::<usize>().ok()?.checked_sub(1)?;
            self.positional.get(i)
        })
    }
}

/// Replaces placeholders with their values.
fn bind(toks: Vec<Tok>, params: &Params) -> Result<Vec<Tok>, String> {
    toks.into_iter()
        .map(|t| match t {
            Tok::Param(name) => match params.get(&name) {
                Some(Value::F64(x)) if !x.is_finite() => {
                    Err(format!("parameter ${name}: {x} is not a finite number"))
                }
                Some(v) => Ok(Tok::Lit(v.clone())),
                None => Err(format!("no value for parameter ${name}")),
            },
            t => Ok(t),
        })
        .collect()
}

fn lex(s: &str) -> Result<Vec<Tok>, String> {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        match c {
            b' ' | b'\t' | b'\n' | b'\r' => i += 1,
            b'-' if b.get(i + 1) == Some(&b'-') => {
                while i < b.len() && b[i] != b'\n' {
                    i += 1;
                }
            }
            b'\'' | b'"' => {
                let mut v = String::new();
                let mut j = i + 1;
                loop {
                    let k = s[j..].find(c as char).ok_or("unterminated quote")? + j;
                    v.push_str(&s[j..k]);
                    if b.get(k + 1) == Some(&c) {
                        v.push(c as char); // doubled quote
                        j = k + 2;
                    } else {
                        i = k + 1;
                        break;
                    }
                }
                out.push(if c == b'"' {
                    Tok::Ident(v, true)
                } else {
                    Tok::Str(v)
                });
            }
            b'/' if matches!(out.last(), Some(Tok::Sym("=~" | "!~"))) => {
                let mut v = String::new();
                let mut j = i + 1;
                loop {
                    let c = *b.get(j).ok_or("unterminated regex")?;
                    if c == b'\\' && b.get(j + 1) == Some(&b'/') {
                        v.push('/');
                        j += 2;
                    } else if c == b'/' {
                        break;
                    } else {
                        let ch = s[j..].chars().next().ok_or("unterminated regex")?;
                        v.push(ch);
                        j += ch.len_utf8();
                    }
                }
                out.push(Tok::Regex(v));
                i = j + 1;
            }
            b'0'..=b'9' => {
                let n = b[i..]
                    .iter()
                    .take_while(|b| b.is_ascii_digit() || **b == b'.')
                    .count();
                let letters = b[i + n..]
                    .iter()
                    .take_while(|b| b.is_ascii_alphabetic() || **b == 0xC2 || **b == 0xB5)
                    .count();
                if letters > 0 {
                    out.push(Tok::Dur(s[i..i + n + letters].to_owned()));
                } else {
                    out.push(Tok::Num(s[i..i + n].to_owned()));
                }
                i += n + letters;
            }
            b'$' => {
                let n = b[i + 1..]
                    .iter()
                    .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_')
                    .count();
                if n == 0 {
                    return Err("expected a parameter name or number after $".into());
                }
                out.push(Tok::Param(s[i + 1..i + 1 + n].to_owned()));
                i += 1 + n;
            }
            c if c.is_ascii_alphabetic() || c == b'_' => {
                let n = b[i..]
                    .iter()
                    .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_')
                    .count();
                out.push(Tok::Ident(s[i..i + n].to_owned(), false));
                i += n;
            }
            _ => {
                let two = s.get(i..i + 2).unwrap_or("");
                let sym = match two {
                    "<=" => "<=",
                    ">=" => ">=",
                    "!=" => "!=",
                    "<>" => "!=",
                    "::" => "::",
                    "=~" => "=~",
                    "!~" => "!~",
                    _ => match c {
                        b'(' => "(",
                        b')' => ")",
                        b',' => ",",
                        b'*' => "*",
                        b'=' => "=",
                        b'<' => "<",
                        b'>' => ">",
                        b'+' => "+",
                        b'-' => "-",
                        b';' => ";",
                        b'.' => ".",
                        _ => return Err(format!("unexpected character {:?}", c as char)),
                    },
                };
                i += sym.len().max(if two == "<>" { 2 } else { 1 });
                out.push(Tok::Sym(sym));
            }
        }
    }
    Ok(out)
}

struct P<'a> {
    toks: Vec<Tok>,
    at: usize,
    fields: &'a [FieldDef],
    tag_keys: &'a [String],
    tags: &'a BTreeMap<String, BTreeSet<String>>,
    per_second: i64,
    now: i64,
    dialect: Dialect,
}

/// A WHERE condition.
enum Cond {
    /// `t0 <= time <= t1`.
    Time(i64, i64),
    /// The tag has one of these values.
    In(String, Vec<String>),
    /// Filters that must all hold.
    Tags(Vec<TagFilter>),
    /// A comparison of a field with a constant.
    Field(FieldFilter),
    And(Vec<Cond>),
    Or(Vec<Cond>),
}

/// Adds a condition's filters and narrows the time range. An OR must be of equalities (or
/// IN lists) on one tag, which becomes one IN filter.
fn apply(
    c: Cond,
    filters: &mut Vec<TagFilter>,
    fields: &mut Vec<FieldFilter>,
    t0: &mut i64,
    t1: &mut i64,
) -> Result<(), String> {
    match c {
        Cond::Time(a, b) => {
            *t0 = (*t0).max(a);
            *t1 = (*t1).min(b);
        }
        Cond::In(k, mut vs) => {
            if vs.len() == 1 {
                filters.push(TagFilter::Eq(k, vs.remove(0)));
            } else {
                filters.push(TagFilter::In(k, vs));
            }
        }
        Cond::Tags(f) => filters.extend(f),
        Cond::Field(f) => fields.push(f),
        Cond::And(v) => {
            for c in v {
                apply(c, filters, fields, t0, t1)?;
            }
        }
        Cond::Or(v) => {
            let mut key: Option<String> = None;
            let mut values = Vec::new();
            let mut stack = v;
            while let Some(c) = stack.pop() {
                match c {
                    Cond::Or(more) => stack.extend(more),
                    Cond::In(k, vs) if key.as_ref().is_none_or(|x| *x == k) => {
                        key = Some(k);
                        values.extend(vs);
                    }
                    _ => {
                        return Err(
                            "OR is supported between equalities on the same tag only".into()
                        );
                    }
                }
            }
            values.sort();
            values.dedup();
            filters.push(TagFilter::In(key.unwrap_or_default(), values));
        }
    }
    Ok(())
}

/// A SELECT item before planning.
enum Item {
    Star,
    Time,
    Name(String),
    Agg(AggKind, String),
    Bucket(Duration),
    Win(Window),
}

impl P<'_> {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at)
    }

    fn next(&mut self) -> Option<Tok> {
        let t = self.toks.get(self.at).cloned();
        self.at += 1;
        t
    }

    fn kw(&mut self, k: &str) -> bool {
        match self.peek() {
            Some(Tok::Ident(s, false)) if s.eq_ignore_ascii_case(k) => {
                self.at += 1;
                true
            }
            _ => false,
        }
    }

    fn expect_kw(&mut self, k: &str) -> Result<(), String> {
        if self.kw(k) {
            Ok(())
        } else {
            Err(format!("expected {k}, found {}", self.here()))
        }
    }

    fn sym(&mut self, s: &str) -> bool {
        if self.peek()
            == Some(&Tok::Sym(match s {
                "(" => "(",
                ")" => ")",
                "," => ",",
                "*" => "*",
                "=" => "=",
                "+" => "+",
                "-" => "-",
                "::" => "::",
                ";" => ";",
                "." => ".",
                _ => return false,
            }))
        {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, s: &str) -> Result<(), String> {
        if self.sym(s) {
            Ok(())
        } else {
            Err(format!("expected {s:?}, found {}", self.here()))
        }
    }

    fn here(&self) -> String {
        match self.peek() {
            None => "end of query".into(),
            Some(Tok::Ident(s, _)) => format!("{s:?}"),
            Some(Tok::Str(s)) => format!("'{s}'"),
            Some(Tok::Num(s)) | Some(Tok::Dur(s)) => s.clone(),
            Some(Tok::Regex(s)) => format!("/{s}/"),
            Some(Tok::Sym(s)) => format!("{s:?}"),
            Some(Tok::Param(s)) => format!("${s}"),
            Some(Tok::Lit(v)) => format!("a bound {v:?}"),
        }
    }

    fn ident(&mut self) -> Result<String, String> {
        match self.next() {
            Some(Tok::Ident(s, _)) => Ok(s),
            _ => {
                self.at -= 1;
                Err(format!("expected a name, found {}", self.here()))
            }
        }
    }

    /// A numeric constant, as a float.
    fn number(&mut self) -> Result<f64, String> {
        match self.literal()? {
            Value::F64(x) => Ok(x),
            Value::I64(x) => Ok(x as f64),
            v => Err(format!("expected a number, found {v:?}")),
        }
    }

    /// A constant: a number (integer or decimal, optionally negative), a string, or a boolean.
    fn literal(&mut self) -> Result<Value, String> {
        let neg = self.sym("-");
        match self.next() {
            Some(Tok::Num(n)) => {
                let n = if neg { format!("-{n}") } else { n };
                if n.contains('.') {
                    n.parse()
                        .map(Value::F64)
                        .map_err(|_| format!("bad number {n}"))
                } else {
                    n.parse()
                        .map(Value::I64)
                        .map_err(|_| format!("bad number {n}"))
                }
            }
            Some(Tok::Str(s)) if !neg => Ok(Value::Str(s)),
            Some(Tok::Lit(v)) if !neg => Ok(v),
            Some(Tok::Ident(b, false)) if !neg && b.eq_ignore_ascii_case("true") => {
                Ok(Value::Bool(true))
            }
            Some(Tok::Ident(b, false)) if !neg && b.eq_ignore_ascii_case("false") => {
                Ok(Value::Bool(false))
            }
            _ => {
                self.at -= 1;
                Err(format!("expected a constant, found {}", self.here()))
            }
        }
    }

    fn string(&mut self) -> Result<String, String> {
        match self.next() {
            Some(Tok::Str(s)) | Some(Tok::Lit(Value::Str(s))) => Ok(s),
            _ => {
                self.at -= 1;
                Err(format!("expected a 'string', found {}", self.here()))
            }
        }
    }

    /// `INTERVAL '1 hour'`, `'1 hour'` or `'1 hour'::interval`.
    fn interval(&mut self) -> Result<i128, String> {
        self.kw("interval");
        let s = self.string()?;
        if self.sym("::") {
            self.expect_kw("interval")?;
        }
        parse_duration(&s).ok_or_else(|| format!("bad interval '{s}'"))
    }

    fn duration(&mut self) -> Result<Duration, String> {
        let ns = self.interval()?;
        if ns <= 0 {
            return Err("an interval must be positive".into());
        }
        Ok(Duration::from_nanos(
            u64::try_from(ns).map_err(|_| "interval too long")?,
        ))
    }

    /// A time expression, in database units.
    fn time_expr(&mut self) -> Result<i64, String> {
        let influx = self.dialect == Dialect::InfluxQl;
        // InfluxQL integers are nanoseconds; a duration literal is an absolute time too.
        let int = |n: &str, neg: bool, ps: i64| -> Result<i64, String> {
            let v = n.parse::<i64>().map_err(|_| format!("bad time {n}"))?;
            let v = if neg { -v } else { v };
            Ok(if influx {
                ns_to_units(i128::from(v), ps)
            } else {
                v
            })
        };
        let mut t = match self.next() {
            Some(Tok::Num(n)) => int(&n, false, self.per_second)?,
            Some(Tok::Dur(d)) if influx => ns_to_units(
                parse_duration(&d).ok_or_else(|| format!("bad time {d}"))?,
                self.per_second,
            ),
            Some(Tok::Sym("-")) => match self.next() {
                Some(Tok::Num(n)) => int(&n, true, self.per_second)?,
                _ => return Err("bad time".into()),
            },
            // A bound integer is a time in database units, in either dialect.
            Some(Tok::Lit(Value::I64(v))) => v,
            Some(Tok::Str(s)) | Some(Tok::Lit(Value::Str(s))) => {
                let t = parse_rfc3339(&s, self.per_second)
                    .ok_or_else(|| format!("bad timestamp '{s}'"))?;
                if self.sym("::") {
                    self.ident()?; // ::timestamp, ::timestamptz
                }
                t
            }
            Some(Tok::Ident(f, false)) if f.eq_ignore_ascii_case("now") => {
                self.expect("(")?;
                self.expect(")")?;
                self.now
            }
            Some(Tok::Ident(f, false))
                if f.eq_ignore_ascii_case("timestamp")
                    && matches!(self.peek(), Some(Tok::Str(_))) =>
            {
                let s = self.string()?;
                parse_rfc3339(&s, self.per_second).ok_or_else(|| format!("bad timestamp '{s}'"))?
            }
            _ => {
                self.at -= 1;
                return Err(format!("expected a time, found {}", self.here()));
            }
        };
        loop {
            let sign = if self.sym("+") {
                1
            } else if self.sym("-") {
                -1
            } else {
                break;
            };
            let ns = match self.peek() {
                Some(Tok::Dur(d)) if influx => {
                    let ns = parse_duration(d).ok_or_else(|| format!("bad duration {d}"))?;
                    self.at += 1;
                    ns
                }
                _ => self.interval()?,
            };
            let d = ns_to_units(ns, self.per_second);
            t = t.saturating_add(sign * d);
        }
        Ok(t)
    }

    fn or_expr(&mut self) -> Result<Cond, String> {
        let mut alts = vec![self.and_expr()?];
        while self.kw("or") {
            alts.push(self.and_expr()?);
        }
        Ok(if alts.len() == 1 {
            alts.remove(0)
        } else {
            Cond::Or(alts)
        })
    }

    fn and_expr(&mut self) -> Result<Cond, String> {
        let mut all = vec![self.unary_cond()?];
        while self.kw("and") {
            all.push(self.unary_cond()?);
        }
        Ok(if all.len() == 1 {
            all.remove(0)
        } else {
            Cond::And(all)
        })
    }

    fn unary_cond(&mut self) -> Result<Cond, String> {
        if self.sym("(") {
            let c = self.or_expr()?;
            self.expect(")")?;
            return Ok(c);
        }
        self.atom()
    }

    /// One predicate on time or a tag.
    fn atom(&mut self) -> Result<Cond, String> {
        let col = self.ident()?;
        if col.eq_ignore_ascii_case("time") && self.is_field(&col).is_none() {
            if self.kw("between") {
                let a = self.time_expr()?;
                self.expect_kw("and")?;
                let b = self.time_expr()?;
                return Ok(Cond::Time(a, b));
            }
            let op = match self.next() {
                Some(Tok::Sym(s)) if matches!(s, "=" | "<" | "<=" | ">" | ">=") => s,
                _ => return Err("expected a comparison after time".into()),
            };
            let t = self.time_expr()?;
            return Ok(match op {
                "=" => Cond::Time(t, t),
                "<" => Cond::Time(i64::MIN, t.saturating_sub(1)),
                "<=" => Cond::Time(i64::MIN, t),
                ">" => Cond::Time(t.saturating_add(1), i64::MAX),
                _ => Cond::Time(t, i64::MAX),
            });
        }
        if let Some(ty) = self.is_field(&col) {
            let op = match self.next() {
                Some(Tok::Sym("=")) => CmpOp::Eq,
                Some(Tok::Sym("!=")) => CmpOp::Ne,
                Some(Tok::Sym("<")) => CmpOp::Lt,
                Some(Tok::Sym("<=")) => CmpOp::Le,
                Some(Tok::Sym(">")) => CmpOp::Gt,
                Some(Tok::Sym(">=")) => CmpOp::Ge,
                _ => return Err(format!("expected a comparison after the field {col:?}")),
            };
            let value = self.literal()?;
            let ok = match (&value, ty) {
                (Value::F64(_) | Value::I64(_), ColumnType::F64 | ColumnType::I64) => true,
                (Value::Str(_), ColumnType::Str) => true,
                (Value::Bool(_), ColumnType::Bool) => matches!(op, CmpOp::Eq | CmpOp::Ne),
                _ => false,
            };
            if !ok {
                return Err(format!("cannot compare the field {col:?} with {value:?}"));
            }
            return Ok(Cond::Field(FieldFilter {
                field: col,
                op,
                value,
            }));
        }
        let not = self.kw("not");
        if self.kw("in") {
            self.expect("(")?;
            let mut vs = Vec::new();
            loop {
                vs.push(self.string()?);
                if !self.sym(",") {
                    break;
                }
            }
            self.expect(")")?;
            return Ok(if not {
                Cond::Tags(
                    vs.into_iter()
                        .map(|v| TagFilter::Ne(col.clone(), v))
                        .collect(),
                )
            } else {
                Cond::In(col, vs)
            });
        }
        if not {
            return Err("expected IN after NOT".into());
        }
        match self.next() {
            Some(Tok::Sym("=")) => Ok(Cond::In(col, vec![self.string()?])),
            Some(Tok::Sym("!=")) => Ok(Cond::Tags(vec![TagFilter::Ne(col, self.string()?)])),
            Some(Tok::Sym(op @ ("=~" | "!~"))) => {
                let src = match self.next() {
                    Some(Tok::Regex(r)) => r,
                    _ => return Err(format!("expected /regex/ after {op}")),
                };
                // InfluxQL regexes are unanchored.
                let re = Regex::new(&src).map_err(|e| format!("bad regex /{src}/: {e}"))?;
                let values = self.tags.get(&col).cloned().unwrap_or_default();
                let (hit, miss): (Vec<String>, Vec<String>) =
                    values.into_iter().partition(|v| re.is_match(v));
                // A series without the tag has the value "": keep the filter exact for it.
                let empty_hits = re.is_match("") == (op == "=~");
                let (keep, drop) = if op == "=~" { (hit, miss) } else { (miss, hit) };
                Ok(if empty_hits {
                    Cond::Tags(
                        drop.into_iter()
                            .map(|v| TagFilter::Ne(col.clone(), v))
                            .collect(),
                    )
                } else {
                    Cond::In(col, keep)
                })
            }
            _ => Err(format!("expected = or != after {col:?}")),
        }
    }

    fn agg_kind(name: &str) -> Option<AggKind> {
        Some(match name.to_ascii_lowercase().as_str() {
            "count" => AggKind::Count,
            "sum" => AggKind::Sum,
            "avg" | "mean" => AggKind::Avg,
            "min" => AggKind::Min,
            "max" => AggKind::Max,
            "first" => AggKind::First,
            "last" => AggKind::Last,
            "time_weighted_avg" => AggKind::TimeWeightedAvg,
            "m4" => AggKind::M4,
            "increase" => AggKind::Increase,
            "rate" => AggKind::Rate,
            "histogram_count" => AggKind::HistogramCount,
            "histogram_sum" => AggKind::HistogramSum,
            "histogram_avg" => AggKind::HistogramAvg,
            _ => return None,
        })
    }

    fn item(&mut self) -> Result<Item, String> {
        if self.sym("*") {
            return Ok(Item::Star);
        }
        let (name, quoted) = match self.next() {
            Some(Tok::Ident(s, q)) => (s, q),
            _ => {
                self.at -= 1;
                return Err(format!("expected a column, found {}", self.here()));
            }
        };
        if !quoted && self.sym("(") {
            let lower = name.to_ascii_lowercase();
            if lower == "time_bucket" || lower == "date_bin" {
                let d = self.duration()?;
                self.expect(",")?;
                let col = self.ident()?;
                if !col.eq_ignore_ascii_case("time") {
                    return Err(format!("{lower} buckets time, not {col:?}"));
                }
                self.expect(")")?;
                return Ok(Item::Bucket(d));
            }
            if lower == "sma" || lower == "ema" {
                let field = self.ident()?;
                self.expect(",")?;
                let d = self.duration()?;
                self.expect(")")?;
                return Ok(Item::Win(if lower == "sma" {
                    Window::Sma { field, window: d }
                } else {
                    Window::Ema { field, tau: d }
                }));
            }
            if lower == "histogram_quantile" || lower == "histogram_fraction" {
                let mut args = vec![self.number()?];
                self.expect(",")?;
                if lower == "histogram_fraction" {
                    args.push(self.number()?);
                    self.expect(",")?;
                }
                let field = self.ident()?;
                self.expect(")")?;
                let kind = match args[..] {
                    [q] => AggKind::HistogramQuantile(Num(q)),
                    [lo, hi] => AggKind::HistogramFraction(Num(lo), Num(hi)),
                    _ => unreachable!(),
                };
                return Ok(Item::Agg(kind, field));
            }
            let kind = P::agg_kind(&name).ok_or_else(|| format!("unknown function {name}"))?;
            let field = if self.sym("*") {
                // count(*): the table's first field.
                if kind != AggKind::Count {
                    return Err(format!("{lower}(*) is not supported"));
                }
                self.fields
                    .first()
                    .map(|f| f.name.clone())
                    .ok_or("the table has no fields")?
            } else {
                self.ident()?
            };
            self.expect(")")?;
            return Ok(Item::Agg(kind, field));
        }
        if !quoted && name.eq_ignore_ascii_case("time") {
            return Ok(Item::Time);
        }
        Ok(Item::Name(name))
    }

    fn alias(&mut self) -> Result<Option<String>, String> {
        if self.kw("as") {
            return self.ident().map(Some);
        }
        Ok(None)
    }

    fn is_field(&self, n: &str) -> Option<ColumnType> {
        self.fields
            .iter()
            .find(|f| f.name == n)
            .map(|f| f.column_type)
    }

    fn is_tag(&self, n: &str) -> bool {
        self.tag_keys.iter().any(|k| k == n)
    }
}

/// Compiles a SQL query with its parameters; `table_of` looks up the table it names.
pub fn compile(
    sql: &str,
    params: &Params,
    table_of: &TableOf<'_>,
    per_second: i64,
    now: i64,
) -> Result<Plan, String> {
    compile_select(
        bind(lex(sql)?, params)?,
        table_of,
        per_second,
        now,
        Dialect::Sql,
    )
}

/// Splits InfluxQL text into statements at top-level `;`.
pub fn split_statements(q: &str) -> Vec<&str> {
    let (mut out, mut start, mut quote) = (Vec::new(), 0, None::<u8>);
    let b = q.as_bytes();
    let mut i = 0;
    while i < b.len() {
        match (quote, b[i]) {
            (Some(c), x) if x == c => quote = None,
            (Some(_), b'\\') => i += 1,
            (None, c @ (b'\'' | b'"')) => quote = Some(c),
            (None, b';') => {
                out.push(&q[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    out.push(&q[start..]);
    out.into_iter().filter(|s| !s.trim().is_empty()).collect()
}

/// A histogram as a JSON object: `{"count", "sum", "min", "max", "scale", "zero_threshold",
/// "zero_count", "positive": {"offset", "counts"}, "negative": {…}}`, unknown numbers as null.
/// Buckets follow the OpenTelemetry layout (see `tritan_format::histogram`). `None` for a
/// staleness marker, which prints as null, as a stale float does.
pub fn histogram_json(h: &tritan::Histogram) -> Option<String> {
    if h.is_stale() {
        return None;
    }
    let num = |x: f64| {
        if x.is_finite() {
            format!("{x:?}")
        } else {
            "null".to_owned()
        }
    };
    let side = |b: &tritan::Buckets| {
        let counts: Vec<String> = b.counts.iter().map(u64::to_string).collect();
        format!(
            r#"{{"offset":{},"counts":[{}]}}"#,
            b.offset,
            counts.join(",")
        )
    };
    Some(format!(
        r#"{{"count":{},"sum":{},"min":{},"max":{},"scale":{},"zero_threshold":{},"zero_count":{},"positive":{},"negative":{}}}"#,
        h.count,
        num(h.sum),
        num(h.min),
        num(h.max),
        h.scale,
        num(h.zero_threshold),
        h.zero_count,
        side(&h.positive),
        side(&h.negative)
    ))
}

/// Reads a histogram from the JSON [`histogram_json`] prints, so values read back can be
/// written again. `count` and `scale` are required; a missing or null `sum`, `min` or `max` is
/// unknown, and missing zero-bucket fields and sides are empty. Unknown members are errors.
/// The result is validated as a write would.
pub fn histogram_from_json(s: &str) -> Result<tritan::Histogram, String> {
    let j = json::parse(s).ok_or("a histogram must be a JSON object")?;
    histogram_of(&j)
}

/// A whole number from JSON, in `T`'s range.
fn json_int<T: TryFrom<i64>>(j: &json::Json, what: &str) -> Result<T, String> {
    let bad = || format!("histogram {what}: expected a whole number in range, got {j:?}");
    match *j {
        json::Json::Int(i) => T::try_from(i).map_err(|_| bad()),
        _ => Err(bad()),
    }
}

/// [`histogram_from_json`] on a parsed value.
pub fn histogram_of(j: &json::Json) -> Result<tritan::Histogram, String> {
    use json::Json;
    let Json::Obj(members) = j else {
        return Err("a histogram must be a JSON object".into());
    };
    let num = |k: &str| -> Result<f64, String> {
        match j.get(k) {
            None | Some(Json::Null) => Ok(f64::NAN),
            Some(v) => v
                .as_f64()
                .ok_or_else(|| format!("histogram {k}: expected a number or null, got {v:?}")),
        }
    };
    let side = |k: &str| -> Result<tritan::Buckets, String> {
        let Some(v) = j.get(k) else {
            return Ok(tritan::Buckets::default());
        };
        let Json::Obj(m) = v else {
            return Err(format!(
                "histogram {k}: expected {{\"offset\", \"counts\"}}"
            ));
        };
        if let Some((n, _)) = m.iter().find(|(n, _)| n != "offset" && n != "counts") {
            return Err(format!("histogram {k}: unknown member {n:?}"));
        }
        let counts = match v.get("counts") {
            None => Vec::new(),
            Some(Json::Arr(xs)) => xs
                .iter()
                .map(|x| json_int::<u64>(x, &format!("{k} count")))
                .collect::<Result<_, _>>()?,
            Some(x) => {
                return Err(format!(
                    "histogram {k}.counts: expected an array, got {x:?}"
                ));
            }
        };
        Ok(tritan::Buckets {
            offset: v
                .get("offset")
                .map_or(Ok(0), |x| json_int(x, &format!("{k} offset")))?,
            counts,
        })
    };
    const KNOWN: [&str; 9] = [
        "count",
        "sum",
        "min",
        "max",
        "scale",
        "zero_threshold",
        "zero_count",
        "positive",
        "negative",
    ];
    if let Some((n, _)) = members.iter().find(|(n, _)| !KNOWN.contains(&n.as_str())) {
        return Err(format!("histogram: unknown member {n:?}"));
    }
    let req = |k: &str| j.get(k).ok_or_else(|| format!("histogram: missing {k:?}"));
    let zero_threshold = num("zero_threshold")?;
    let h = tritan::Histogram {
        scale: json_int(req("scale")?, "scale")?,
        count: json_int(req("count")?, "count")?,
        sum: num("sum")?,
        min: num("min")?,
        max: num("max")?,
        zero_threshold: if zero_threshold.is_nan() {
            0.0
        } else {
            zero_threshold
        },
        zero_count: j
            .get("zero_count")
            .map_or(Ok(0), |x| json_int(x, "zero_count"))?,
        positive: side("positive")?,
        negative: side("negative")?,
    };
    h.validate()?;
    Ok(h)
}

/// The rows to output, as (batch, row) in output order, after ORDER BY, OFFSET and LIMIT.
pub fn row_order(plan: &Plan, batches: &[tritan::RecordBatch]) -> Vec<(usize, usize)> {
    let mut rows: Vec<(usize, usize)> = batches
        .iter()
        .enumerate()
        .flat_map(|(b, batch)| (0..batch.len()).map(move |r| (b, r)))
        .collect();
    match plan.order {
        // Stable: equal times keep group order.
        Some(false) => rows.sort_by_key(|&(b, r)| batches[b].ts[r]),
        Some(true) => rows.sort_by_key(|&(b, r)| std::cmp::Reverse(batches[b].ts[r])),
        None => {}
    }
    let start = plan.offset.min(rows.len());
    let end = plan
        .limit
        .map_or(rows.len(), |l| start.saturating_add(l).min(rows.len()));
    rows.truncate(end);
    rows.drain(..start);
    rows
}

/// A table's fields and its series' tag keys and values, for [`compile`]'s `table_of`.
pub fn table_info(db: &tritan::Db, name: &str) -> Result<TableInfo, String> {
    let def = db
        .table(name)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("no table {name:?}"))?;
    let mut tags: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for (_, t) in db.series_list(name, &[]).map_err(|e| e.to_string())? {
        for (k, v) in t {
            tags.entry(k).or_default().insert(v);
        }
    }
    Ok(TableInfo {
        fields: def.fields,
        tags,
    })
}

/// The output layout of a builder [`Query`], as the language bindings return it: `time`
/// (except for an aggregate over the whole range, whose only time would be the range start),
/// then the group's tag keys (every tag key of the matching series for raw and per-series
/// queries, the grouping tags, or none), then the query's columns. Rows come in engine order.
pub fn query_plan(db: &tritan::Db, q: Query) -> tritan::Result<Plan> {
    let keys: Vec<String> = match &q.select {
        Select::Aggregate {
            group_by: GroupBy::Tags(keys),
            ..
        } => keys.clone(),
        Select::Aggregate {
            group_by: GroupBy::All,
            ..
        } => Vec::new(),
        _ => db
            .series_list(&q.table, &q.filters)?
            .into_iter()
            .flat_map(|(_, tags)| tags.into_iter().map(|(k, _)| k))
            .collect::<BTreeSet<String>>()
            .into_iter()
            .collect(),
    };
    let timed = !matches!(&q.select, Select::Aggregate { bucket: None, .. });
    let mut columns = Vec::new();
    if timed {
        columns.push(OutCol::Time("time".into()));
    }
    columns.extend(keys.into_iter().map(|k| OutCol::Tag {
        name: k.clone(),
        key: k,
    }));
    columns.extend(
        db.schema(&q)?
            .into_iter()
            .enumerate()
            .map(|(index, (name, ty))| OutCol::Value { name, index, ty }),
    );
    Ok(Plan {
        table: q.table.clone(),
        query: q,
        columns,
        order: None,
        limit: None,
        offset: 0,
        group_tags: Vec::new(),
        fixed_time: None,
    })
}

/// Compiles one InfluxQL statement with its parameters (`$name`, as InfluxDB's `params`).
pub fn compile_influxql(
    stmt: &str,
    params: &Params,
    table_of: &TableOf<'_>,
    per_second: i64,
    now: i64,
) -> Result<Statement, String> {
    let toks = bind(lex(stmt)?, params)?;
    let word = |i: usize| match toks.get(i) {
        Some(Tok::Ident(s, false)) => s.to_ascii_lowercase(),
        _ => String::new(),
    };
    if word(0) != "show" {
        return compile_select(toks, table_of, per_second, now, Dialect::InfluxQl)
            .map(|p| Statement::Select(Box::new(p)));
    }
    let empty = BTreeMap::new();
    let mut p = P {
        toks: toks.clone(),
        at: 1,
        fields: &[],
        tag_keys: &[],
        tags: &empty,
        per_second,
        now,
        dialect: Dialect::InfluxQl,
    };
    let from = |p: &mut P<'_>| -> Result<Option<String>, String> {
        if p.kw("from") {
            p.ident().map(Some)
        } else {
            Ok(None)
        }
    };
    let stmt = match (word(1).as_str(), word(2).as_str()) {
        ("databases", _) => {
            p.at = 2;
            Statement::ShowDatabases
        }
        ("retention", "policies") => {
            p.at = 3;
            if p.kw("on") {
                p.ident()?;
            }
            Statement::ShowRetentionPolicies
        }
        ("measurements", _) => {
            p.at = 2;
            let limit = if p.kw("limit") {
                match p.next() {
                    Some(Tok::Num(n)) => Some(n.parse().map_err(|_| "bad LIMIT")?),
                    _ => return Err("bad LIMIT".into()),
                }
            } else {
                None
            };
            Statement::ShowMeasurements(limit)
        }
        ("tag", "keys") => {
            p.at = 3;
            Statement::ShowTagKeys(from(&mut p)?)
        }
        ("field", "keys") => {
            p.at = 3;
            Statement::ShowFieldKeys(from(&mut p)?)
        }
        ("tag", "values") => {
            p.at = 3;
            let m = from(&mut p)?;
            p.expect_kw("with")?;
            p.expect_kw("key")?;
            let sel = match p.next() {
                Some(Tok::Sym("=")) => KeySel::Keys(vec![p.ident()?]),
                Some(Tok::Ident(k, false)) if k.eq_ignore_ascii_case("in") => {
                    p.expect("(")?;
                    let mut v = vec![p.ident()?];
                    while p.sym(",") {
                        v.push(p.ident()?);
                    }
                    p.expect(")")?;
                    KeySel::Keys(v)
                }
                Some(Tok::Sym("=~")) => match p.next() {
                    Some(Tok::Regex(r)) => {
                        KeySel::Regex(Regex::new(&r).map_err(|e| format!("bad regex: {e}"))?)
                    }
                    _ => return Err("expected /regex/".into()),
                },
                _ => return Err("expected = \"key\", IN (...) or =~ /regex/ after WITH KEY".into()),
            };
            Statement::ShowTagValues(m, sel)
        }
        _ => return Err(format!("unsupported statement {:?}", stmt.trim())),
    };
    // A trailing WHERE or LIMIT on SHOW is ignored only if absent: refuse the rest.
    if p.at < p.toks.len() {
        return Err(format!("unsupported clause {}", p.here()));
    }
    Ok(stmt)
}

fn compile_select(
    toks: Vec<Tok>,
    table_of: &TableOf<'_>,
    per_second: i64,
    now: i64,
    dialect: Dialect,
) -> Result<Plan, String> {
    let influx = dialect == Dialect::InfluxQl;
    // The table name first: the items need the schema.
    let from = toks
        .iter()
        .position(|t| matches!(t, Tok::Ident(s, false) if s.eq_ignore_ascii_case("from")))
        .ok_or("expected FROM")?;
    // InfluxQL may qualify the measurement: "db"."rp"."m" or "rp"."m".
    let mut k = from + 1;
    while matches!(toks.get(k + 1), Some(Tok::Sym("."))) {
        k += 2;
    }
    let table = match toks.get(k) {
        Some(Tok::Ident(s, _)) => s.clone(),
        _ => return Err("expected a table after FROM".into()),
    };
    let info = table_of(&table)?;
    let fields = info.fields;
    let tag_keys: Vec<String> = info.tags.keys().cloned().collect();
    let mut p = P {
        toks,
        at: 0,
        fields: &fields,
        tag_keys: &tag_keys,
        tags: &info.tags,
        per_second,
        now,
        dialect,
    };
    p.expect_kw("select")?;
    let mut items = Vec::new();
    loop {
        let item = p.item()?;
        let alias = p.alias()?;
        items.push((item, alias));
        if !p.sym(",") {
            break;
        }
    }
    p.expect_kw("from")?;
    p.ident()?;
    while p.sym(".") {
        p.ident()?;
    }
    let mut q = Query::table(&table);
    let (mut t0, mut t1) = (i64::MIN, i64::MAX);
    if p.kw("where") {
        let cond = p.or_expr()?;
        let (mut filters, mut fields) = (Vec::new(), Vec::new());
        apply(cond, &mut filters, &mut fields, &mut t0, &mut t1)?;
        for f in filters {
            q = q.filter(f);
        }
        q.field_filters = fields;
    }
    q = q.time(t0..=t1);
    // GROUP BY: bucket (by expression, alias or the item) and tags.
    let mut group_tags: Vec<String> = Vec::new();
    let mut group_bucket: Option<Duration> = None;
    if p.kw("group") {
        p.expect_kw("by")?;
        loop {
            let start = p.at;
            if influx
                && matches!(p.peek(), Some(Tok::Ident(t, false)) if t.eq_ignore_ascii_case("time"))
                && matches!(p.toks.get(p.at + 1), Some(Tok::Sym("(")))
            {
                p.at += 2;
                let d = match p.next() {
                    Some(Tok::Dur(d)) => {
                        parse_duration(&d).ok_or_else(|| format!("bad duration {d}"))?
                    }
                    _ => return Err("expected a duration in time(...)".into()),
                };
                if p.sym(",") {
                    return Err("GROUP BY time offsets are not supported".into());
                }
                p.expect(")")?;
                let ns = u64::try_from(d)
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or("bad GROUP BY time interval")?;
                group_bucket = Some(Duration::from_nanos(ns));
                if !p.sym(",") {
                    break;
                }
                continue;
            }
            if influx && p.sym("*") {
                group_tags.extend(tag_keys.iter().cloned());
                if !p.sym(",") {
                    break;
                }
                continue;
            }
            match p.item()? {
                Item::Bucket(d) => group_bucket = Some(d),
                Item::Name(n) if p.at == start + 1 => {
                    // An alias of the bucket item, or a tag.
                    let bucket = items.iter().find_map(|(it, a)| match it {
                        Item::Bucket(d) if a.as_deref() == Some(n.as_str()) => Some(*d),
                        _ => None,
                    });
                    match bucket {
                        Some(d) => group_bucket = Some(d),
                        None => group_tags.push(n),
                    }
                }
                Item::Time => return Err("GROUP BY time needs time_bucket(...)".into()),
                _ => return Err("GROUP BY takes time_bucket(...) and tags".into()),
            }
            if !p.sym(",") {
                break;
            }
        }
    }
    let mut fill = Fill::None;
    let mut fill_given = false;
    if p.kw("fill") {
        fill_given = true;
        p.expect("(")?;
        if matches!(p.peek(), Some(Tok::Num(_)) | Some(Tok::Sym("-"))) {
            return Err("fill with a number is not supported".into());
        }
        let f = p.ident()?;
        fill = match f.to_ascii_lowercase().as_str() {
            "none" => Fill::None,
            "null" => Fill::Null,
            "previous" | "locf" => Fill::Locf,
            "linear" => Fill::Linear,
            _ => return Err(format!("bad FILL({f})")),
        };
        p.expect(")")?;
    }
    let mut order = None;
    if p.kw("order") {
        p.expect_kw("by")?;
        let c = p.ident()?;
        let is_time = c.eq_ignore_ascii_case("time")
            || items
                .iter()
                .any(|(it, a)| matches!(it, Item::Bucket(_)) && a.as_deref() == Some(c.as_str()));
        if !is_time {
            return Err("ORDER BY time only".into());
        }
        let desc = if p.kw("desc") {
            true
        } else {
            p.kw("asc");
            false
        };
        order = Some(desc);
    }
    let (mut limit, mut offset) = (None, 0);
    if p.kw("limit") {
        limit = Some(match p.next() {
            Some(Tok::Num(n)) => n.parse::<usize>().map_err(|_| "bad LIMIT")?,
            _ => return Err("bad LIMIT".into()),
        });
        if p.kw("offset") {
            offset = match p.next() {
                Some(Tok::Num(n)) => n.parse::<usize>().map_err(|_| "bad OFFSET")?,
                _ => return Err("bad OFFSET".into()),
            };
        }
    }
    if influx && p.kw("slimit") {
        return Err("SLIMIT is not supported".into());
    }
    p.sym(";");
    if p.peek().is_some() {
        return Err(format!("unexpected {}", p.here()));
    }
    let mut fixed_time = None;
    if influx && group_bucket.is_some() {
        // InfluxQL: GROUP BY time ends at now without an upper bound, and fills with null.
        if t1 == i64::MAX {
            t1 = now;
            q = q.time(t0..=t1);
        }
        if !fill_given && t0 != i64::MIN {
            fill = Fill::Null;
        }
    }

    let aggregate = items.iter().any(|(it, _)| matches!(it, Item::Agg(..)));
    if influx && aggregate && group_bucket.is_none() {
        fixed_time = Some(if t0 == i64::MIN { 0 } else { t0 });
    }
    let mut columns = Vec::new();
    if aggregate {
        let bucket = group_bucket.or_else(|| {
            items.iter().find_map(|(it, _)| match it {
                Item::Bucket(d) => Some(*d),
                _ => None,
            })
        });
        if let (Some(a), Some(b)) = (
            group_bucket,
            items.iter().find_map(|(it, _)| match it {
                Item::Bucket(d) => Some(*d),
                _ => None,
            }),
        ) && a != b
        {
            return Err("the selected time_bucket differs from the grouped one".into());
        }
        let mut aggs = Vec::new();
        let mut index = 0;
        for (it, alias) in &items {
            match it {
                Item::Agg(kind, field) => {
                    let ty = p
                        .is_field(field)
                        .ok_or_else(|| format!("no field {field:?} in {table:?}"))?;
                    let agg = Agg {
                        kind: *kind,
                        field: field.clone(),
                    };
                    let names = agg_columns(&agg, ty);
                    let multi = names.len() > 1;
                    for (n, t) in names {
                        let n = if influx {
                            // InfluxQL names a column after its function.
                            let f = n.split('(').next().unwrap_or("").to_owned();
                            if f == "avg" { "mean".to_owned() } else { f }
                        } else {
                            n
                        };
                        let name = match alias {
                            Some(a) if multi => {
                                format!("{a}_{}", n.split('(').next().unwrap_or(""))
                            }
                            Some(a) => a.clone(),
                            None => n,
                        };
                        columns.push(OutCol::Value { name, index, ty: t });
                        index += 1;
                    }
                    aggs.push(agg);
                }
                Item::Bucket(_) => {
                    columns.push(OutCol::Time(alias.clone().unwrap_or_else(|| "time".into())))
                }
                Item::Name(n) => {
                    if !group_tags.contains(n) {
                        return Err(format!("{n:?} must be aggregated or appear in GROUP BY"));
                    }
                    columns.push(OutCol::Tag {
                        name: alias.clone().unwrap_or_else(|| n.clone()),
                        key: n.clone(),
                    });
                }
                Item::Star => return Err("* cannot be mixed with aggregates".into()),
                Item::Time if influx => {}
                Item::Time => return Err("time must be aggregated: use time_bucket(...)".into()),
                Item::Win(_) => return Err("sma/ema cannot be mixed with aggregates".into()),
            }
        }
        for t in &group_tags {
            if p.is_field(t).is_some() {
                return Err(format!("GROUP BY the field {t:?}: only tags"));
            }
        }
        let group_by = if group_tags.is_empty() {
            GroupBy::All
        } else {
            let mut keys = group_tags.clone();
            keys.sort();
            keys.dedup();
            let mut all = tag_keys.clone();
            all.sort();
            if keys == all {
                GroupBy::Series
            } else {
                GroupBy::Tags(group_tags.clone())
            }
        };
        if fill != Fill::None && bucket.is_none() {
            return Err("FILL needs time_bucket(...)".into());
        }
        q = match bucket {
            Some(d) => q.bucket(d, aggs),
            None => q.aggregate(aggs),
        }
        .group_by(group_by)
        .fill(fill);
    } else {
        if (!influx && !group_tags.is_empty()) || group_bucket.is_some() || fill_given {
            return Err("GROUP BY time and FILL need aggregates".into());
        }
        let mut selected: Vec<String> = Vec::new();
        let mut windows = Vec::new();
        let mut pending: Vec<(OutCol, Option<usize>)> = Vec::new(); // (column, selected field idx)
        for (it, alias) in &items {
            match it {
                Item::Star if influx => {
                    // InfluxQL: fields and tags, by name.
                    let mut names: Vec<(&str, bool)> = fields
                        .iter()
                        .map(|f| (f.name.as_str(), true))
                        .chain(
                            tag_keys
                                .iter()
                                .filter(|k| !group_tags.contains(k))
                                .map(|k| (k.as_str(), false)),
                        )
                        .collect();
                    names.sort();
                    for (n, is_field) in names {
                        if is_field {
                            let f = fields
                                .iter()
                                .find(|f| f.name == n)
                                .ok_or("schema out of step")?;
                            selected.push(f.name.clone());
                            let i = selected.len() - 1;
                            pending.push((
                                OutCol::Value {
                                    name: f.name.clone(),
                                    index: i,
                                    ty: f.column_type,
                                },
                                Some(i),
                            ));
                        } else {
                            pending.push((
                                OutCol::Tag {
                                    name: n.to_owned(),
                                    key: n.to_owned(),
                                },
                                None,
                            ));
                        }
                    }
                }
                Item::Star => {
                    pending.push((OutCol::Time("time".into()), None));
                    for k in tag_keys.iter() {
                        pending.push((
                            OutCol::Tag {
                                name: k.clone(),
                                key: k.clone(),
                            },
                            None,
                        ));
                    }
                    for f in fields.iter() {
                        selected.push(f.name.clone());
                        let i = selected.len() - 1;
                        pending.push((
                            OutCol::Value {
                                name: f.name.clone(),
                                index: i,
                                ty: f.column_type,
                            },
                            Some(i),
                        ));
                    }
                }
                Item::Time if influx => {}
                Item::Time => pending.push((
                    OutCol::Time(alias.clone().unwrap_or_else(|| "time".into())),
                    None,
                )),
                Item::Name(n) => {
                    let name = alias.clone().unwrap_or_else(|| n.clone());
                    if let Some(ty) = p.is_field(n) {
                        selected.push(n.clone());
                        let i = selected.len() - 1;
                        pending.push((OutCol::Value { name, index: i, ty }, Some(i)));
                    } else if p.is_tag(n) {
                        pending.push((
                            OutCol::Tag {
                                name,
                                key: n.clone(),
                            },
                            None,
                        ));
                    } else {
                        return Err(format!("no column {n:?} in {table:?}"));
                    }
                }
                Item::Win(w) => {
                    let (label, f) = match w {
                        Window::Sma { field, .. } => ("sma", field),
                        Window::Ema { field, .. } => ("ema", field),
                    };
                    if p.is_field(f).is_none() {
                        return Err(format!("no field {f:?} in {table:?}"));
                    }
                    windows.push(w.clone());
                    let name = alias.clone().unwrap_or_else(|| format!("{label}({f})"));
                    // Window columns follow the selected fields: index fixed below.
                    pending.push((
                        OutCol::Value {
                            name,
                            index: usize::MAX - (windows.len() - 1),
                            ty: ColumnType::F64,
                        },
                        None,
                    ));
                }
                Item::Bucket(_) => return Err("time_bucket needs aggregates".into()),
                Item::Agg(..) => unreachable!("not an aggregate query"),
            }
        }
        let n_sel = selected.len();
        for (c, _) in pending {
            columns.push(match c {
                OutCol::Value { name, index, ty } if index > usize::MAX / 2 => OutCol::Value {
                    name,
                    index: n_sel + (usize::MAX - index),
                    ty,
                },
                c => c,
            });
        }
        q = q.fields(selected);
        for w in windows {
            q = q.window(w);
        }
    }
    if influx {
        // InfluxQL always reports time first; duplicate names get _1, _2, ...
        columns.retain(|c| !matches!(c, OutCol::Time(_)));
        columns.insert(0, OutCol::Time("time".into()));
        let mut seen: BTreeMap<String, usize> = BTreeMap::new();
        for c in &mut columns {
            let n = c.name().to_owned();
            let k = seen.entry(n.clone()).or_insert(0);
            if *k > 0 {
                let new = format!("{n}_{k}");
                match c {
                    OutCol::Time(x)
                    | OutCol::Tag { name: x, .. }
                    | OutCol::Value { name: x, .. } => *x = new,
                }
            }
            *k += 1;
        }
    }
    Ok(Plan {
        query: q,
        columns,
        order,
        limit,
        offset,
        table,
        group_tags: if influx { group_tags } else { Vec::new() },
        fixed_time,
    })
}

/// The columns an aggregate produces (names as the engine gives them).
fn agg_columns(a: &Agg, ty: ColumnType) -> Vec<(String, ColumnType)> {
    let table = tritan::TableDef {
        name: String::new(),
        fields: vec![FieldDef {
            name: a.field.clone(),
            column_type: ty,
        }],
    };
    let sel = tritan::Select::Aggregate {
        bucket: None,
        aggs: vec![a.clone()],
        group_by: GroupBy::Series,
        fill: Fill::None,
    };
    tritan::schema(&table, &sel).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;

    fn schema(_: &str) -> Result<TableInfo, String> {
        let mut tags = BTreeMap::new();
        tags.insert(
            "host".to_owned(),
            ["a", "b", "c"].iter().map(|s| (*s).to_owned()).collect(),
        );
        tags.insert(
            "region".to_owned(),
            ["eu", "us"].iter().map(|s| (*s).to_owned()).collect(),
        );
        Ok(TableInfo {
            fields: vec![
                FieldDef {
                    name: "usage".into(),
                    column_type: ColumnType::F64,
                },
                FieldDef {
                    name: "n".into(),
                    column_type: ColumnType::I64,
                },
            ],
            tags,
        })
    }

    fn c(sql: &str) -> Result<Plan, String> {
        compile(sql, &Params::new(), &schema, 1000, 1_000_000)
    }

    #[test]
    fn histograms_print_as_json_objects() {
        let h = tritan::Histogram {
            scale: -1,
            count: 7,
            sum: 2.5,
            max: 4.0,
            zero_count: 1,
            positive: tritan::Buckets {
                offset: -2,
                counts: vec![2, 4],
            },
            ..tritan::Histogram::default()
        };
        assert_eq!(
            histogram_json(&h).unwrap(),
            r#"{"count":7,"sum":2.5,"min":null,"max":4.0,"scale":-1,"zero_threshold":0.0,"zero_count":1,"positive":{"offset":-2,"counts":[2,4]},"negative":{"offset":0,"counts":[]}}"#
        );
        assert_eq!(histogram_json(&tritan::Histogram::stale()), None);
    }

    #[test]
    fn histograms_read_back_from_json() {
        let h = tritan::Histogram {
            scale: -1,
            count: 7,
            sum: 2.5,
            max: 4.0,
            zero_count: 1,
            positive: tritan::Buckets {
                offset: -2,
                counts: vec![2, 4],
            },
            ..tritan::Histogram::default()
        };
        let text = histogram_json(&h).unwrap();
        let back = histogram_from_json(&text).unwrap();
        assert_eq!(histogram_json(&back).unwrap(), text);
        // The least a histogram needs.
        let h = histogram_from_json(r#"{"count": 0, "scale": 3}"#).unwrap();
        assert!(h.sum.is_nan() && h.positive.counts.is_empty());
        for bad in [
            "[]",
            r#"{"scale": 3}"#,
            r#"{"count": 1.5, "scale": 3}"#,
            r#"{"count": -1, "scale": 3}"#,
            r#"{"count": 1, "scale": 3, "positve": {}}"#,
            r#"{"count": 1, "scale": 3, "positive": {"counts": [1, "2"]}}"#,
            r#"{"count": 1, "scale": 21}"#,
        ] {
            assert!(histogram_from_json(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn histogram_functions() {
        let schema = |_: &str| {
            Ok(TableInfo {
                fields: vec![FieldDef {
                    name: "lat".into(),
                    column_type: ColumnType::Histogram,
                }],
                tags: BTreeMap::new(),
            })
        };
        let c = |sql: &str| compile(sql, &Params::new(), &schema, 1000, 1_000_000);
        let p = c(
            "SELECT histogram_quantile(0.9, lat), histogram_fraction(-1, 2.5, lat) AS f, \
                   HISTOGRAM_COUNT(lat), histogram_sum(lat), histogram_avg(lat) FROM t",
        )
        .unwrap();
        let Select::Aggregate { aggs, .. } = &p.query.select else {
            panic!("{:?}", p.query.select)
        };
        assert_eq!(
            aggs,
            &[
                Agg::histogram_quantile(0.9, "lat"),
                Agg::histogram_fraction(-1.0, 2.5, "lat"),
                Agg::histogram_count("lat"),
                Agg::histogram_sum("lat"),
                Agg::histogram_avg("lat"),
            ]
        );
        let names: Vec<&str> = p.columns.iter().map(OutCol::name).collect();
        assert_eq!(
            names,
            [
                "histogram_quantile(0.9, lat)",
                "f",
                "histogram_count(lat)",
                "histogram_sum(lat)",
                "histogram_avg(lat)"
            ]
        );
        assert!(c("SELECT histogram_quantile('x', lat) FROM t").is_err());
        assert!(c("SELECT histogram_fraction(1, lat) FROM t").is_err());
    }

    #[test]
    fn raw_select() {
        let p = c(
            "SELECT * FROM cpu WHERE host = 'a' AND time >= '1970-01-01T00:00:01Z' AND time < 5000",
        )
        .unwrap();
        assert_eq!(p.query.t0, 1000);
        assert_eq!(p.query.t1, 4999);
        assert_eq!(p.query.filters, [TagFilter::Eq("host".into(), "a".into())]);
        let names: Vec<&str> = p.columns.iter().map(OutCol::name).collect();
        assert_eq!(names, ["time", "host", "region", "usage", "n"]);
        let p = c(r#"select time, "usage" as u, host, sma(usage, interval '5 minutes') from cpu where time > now() - interval '1s' order by time desc limit 10 offset 2;"#).unwrap();
        assert_eq!(p.query.t0, 1_000_000 - 1000 + 1);
        assert_eq!(p.order, Some(true));
        assert_eq!((p.limit, p.offset), (Some(10), 2));
        assert_eq!(
            p.columns,
            [
                OutCol::Time("time".into()),
                OutCol::Value {
                    name: "u".into(),
                    index: 0,
                    ty: ColumnType::F64
                },
                OutCol::Tag {
                    name: "host".into(),
                    key: "host".into()
                },
                OutCol::Value {
                    name: "sma(usage)".into(),
                    index: 1,
                    ty: ColumnType::F64
                },
            ]
        );
    }

    #[test]
    fn aggregates() {
        let p = c("SELECT time_bucket(INTERVAL '1 hour', time) AS hour, host, avg(usage), max(n) AS top FROM cpu WHERE host IN ('a', 'b') AND region != 'eu' GROUP BY hour, host FILL(previous)").unwrap();
        match &p.query.select {
            tritan::Select::Aggregate {
                bucket,
                aggs,
                group_by,
                fill,
            } => {
                assert_eq!(*bucket, Some(Duration::from_secs(3600)));
                assert_eq!(aggs, &[Agg::avg("usage"), Agg::max("n")]);
                assert_eq!(group_by, &GroupBy::Tags(vec!["host".into()]));
                assert_eq!(*fill, Fill::Locf);
            }
            s => panic!("{s:?}"),
        }
        let names: Vec<&str> = p.columns.iter().map(OutCol::name).collect();
        assert_eq!(names, ["hour", "host", "avg(usage)", "top"]);
        // Every tag key: one group per series.
        let p = c("SELECT host, region, count(*) FROM cpu GROUP BY host, region").unwrap();
        assert!(matches!(
            p.query.select,
            tritan::Select::Aggregate {
                group_by: GroupBy::Series,
                ..
            }
        ));
        // No GROUP BY: overall.
        let p = c("SELECT m4(usage) AS u FROM cpu").unwrap();
        assert!(matches!(
            p.query.select,
            tritan::Select::Aggregate {
                group_by: GroupBy::All,
                ..
            }
        ));
        let names: Vec<&str> = p.columns.iter().map(OutCol::name).collect();
        assert_eq!(
            names,
            [
                "u_first",
                "u_last",
                "u_min",
                "u_max",
                "u_time_first",
                "u_time_last",
                "u_time_min",
                "u_time_max"
            ]
        );
    }

    #[test]
    fn field_filters() {
        let p = c("SELECT * FROM cpu WHERE usage > 90.0 AND host = 'a' AND n <= -3 AND time > 0")
            .unwrap();
        assert_eq!(p.query.filters, [TagFilter::Eq("host".into(), "a".into())]);
        assert_eq!(
            p.query.field_filters,
            [
                FieldFilter {
                    field: "usage".into(),
                    op: CmpOp::Gt,
                    value: Value::F64(90.0)
                },
                FieldFilter {
                    field: "n".into(),
                    op: CmpOp::Le,
                    value: Value::I64(-3)
                },
            ]
        );
        assert_eq!(p.query.t0, 1);
        let p =
            iq("SELECT max(usage) FROM cpu WHERE (usage != 5 AND usage >= 1) GROUP BY time(1m)")
                .unwrap();
        assert_eq!(p.query.field_filters.len(), 2);
    }

    #[test]
    fn bound_parameters() {
        let with = |q: &str, ps: Params| compile(q, &ps, &schema, 1000, 1_000_000);
        // Positional and named, in every constant position: tag, field, time.
        let p = with(
            "SELECT * FROM cpu WHERE host = $1 AND usage > $min AND time >= $since AND time < $2",
            Params::new()
                .push("a")
                .push(5000)
                .set("min", 90.5)
                .set("since", "1970-01-01T00:00:01Z"),
        )
        .unwrap();
        let literal = c("SELECT * FROM cpu WHERE host = 'a' AND usage > 90.5 AND time >= '1970-01-01T00:00:01Z' AND time < 5000").unwrap();
        assert_eq!(p.query.filters, literal.query.filters);
        assert_eq!(p.query.field_filters, literal.query.field_filters);
        assert_eq!((p.query.t0, p.query.t1), (1000, 4999));
        // A float stays a float, a name of digits sets a positional value, tag lists work.
        let p = with(
            "SELECT * FROM cpu WHERE usage = $1 AND host IN ($2, 'b')",
            Params::new().set("1", 2.0).set("2", "a"),
        )
        .unwrap();
        assert_eq!(p.query.field_filters[0].value, Value::F64(2.0));
        assert_eq!(
            p.query.filters,
            [TagFilter::In("host".into(), vec!["a".into(), "b".into()])]
        );
        // A value is never query text: quotes and keywords inside it stay a string.
        let p = with(
            "SELECT * FROM cpu WHERE host = $1",
            Params::new().push("a' OR '1'='1"),
        )
        .unwrap();
        assert_eq!(
            p.query.filters,
            [TagFilter::Eq("host".into(), "a' OR '1'='1".into())]
        );
        // ... and never a name: a bound value cannot select a column or table.
        assert!(with("SELECT $1 FROM cpu", Params::new().push("usage")).is_err());
        assert!(with("SELECT * FROM $1", Params::new().push("cpu")).is_err());
        assert!(
            with(
                "SELECT * FROM cpu WHERE $1 = 'a'",
                Params::new().push("host")
            )
            .is_err()
        );
        // Missing, non-finite and malformed placeholders.
        let e = with("SELECT * FROM cpu WHERE host = $host", Params::new()).unwrap_err();
        assert!(e.contains("no value for parameter $host"), "{e}");
        let e = with(
            "SELECT * FROM cpu WHERE usage > $1",
            Params::new().push(f64::NAN),
        )
        .unwrap_err();
        assert!(e.contains("not a finite number"), "{e}");
        assert!(with("SELECT * FROM cpu WHERE host = $", Params::new()).is_err());
        assert!(with("SELECT * FROM cpu WHERE host = $0", Params::new().push("a")).is_err());
        // Unused values are ignored; `$` inside a string literal is text.
        let p = with(
            "SELECT * FROM cpu WHERE host = '$1'",
            Params::new().push("a").set("x", 1),
        )
        .unwrap();
        assert_eq!(p.query.filters, [TagFilter::Eq("host".into(), "$1".into())]);
        // InfluxQL: `$name`, as InfluxDB's params; a bound integer time is in database units.
        let s = compile_influxql(
            "SELECT max(usage) FROM cpu WHERE host = $h AND time >= $t GROUP BY time(1m)",
            &Params::new().set("h", "a").set("t", 2000),
            &schema,
            1000,
            0,
        )
        .unwrap();
        let Statement::Select(p) = s else {
            panic!("not a select")
        };
        assert_eq!(p.query.filters, [TagFilter::Eq("host".into(), "a".into())]);
        assert_eq!(p.query.t0, 2000);
    }

    #[test]
    fn errors() {
        for bad in [
            "SELECT usage, avg(n) FROM cpu",
            "SELECT nope FROM cpu",
            "SELECT * FROM cpu WHERE usage > 'x'",
            "SELECT * FROM cpu WHERE usage > true",
            "SELECT * FROM cpu WHERE usage > 1 OR usage < 0",
            "SELECT * FROM cpu WHERE usage > 1 OR host = 'a'",
            "SELECT * FROM cpu WHERE usage >",
            "SELECT * FROM cpu WHERE usage =~ /1/",
            "SELECT avg(usage) FROM cpu GROUP BY time",
            "SELECT avg(usage) FROM cpu FILL(null)",
            "SELECT * FROM cpu ORDER BY host",
            "SELECT * FROM cpu LIMIT x",
            "SELECT * FROM cpu extra",
            "SELECT * FROM cpu WHERE time > 'yesterday'",
            "SELECT time_bucket('1 hour', time) FROM cpu",
            "SELECT * FROM",
            "SELECT 'x FROM cpu",
        ] {
            assert!(c(bad).is_err(), "accepted {bad:?}");
        }
    }

    fn iq(q: &str) -> Result<Plan, String> {
        match compile_influxql(q, &Params::new(), &schema, 1000, 1_000_000)? {
            Statement::Select(p) => Ok(*p),
            other => panic!("not a select: {other:?}"),
        }
    }

    #[test]
    fn influxql_filters() {
        // OR of one tag's equalities is IN.
        let p = iq("SELECT max(usage) FROM cpu WHERE (host = 'a' OR host = 'b') AND time > now() - 1m GROUP BY time(10s)").unwrap();
        assert_eq!(
            p.query.filters,
            [TagFilter::In("host".into(), vec!["a".into(), "b".into()])]
        );
        assert_eq!(p.query.t0, 1_000_000 - 60_000 + 1);
        // No upper bound with GROUP BY time: up to now.
        assert_eq!(p.query.t1, 1_000_000);
        assert_eq!(p.fixed_time, None);
        // A regex resolves against the tag's values: IN, or NOT IN when "" matches.
        let p = iq("SELECT usage FROM cpu WHERE host =~ /^[ab]/").unwrap();
        assert_eq!(
            p.query.filters,
            [TagFilter::In("host".into(), vec!["a".into(), "b".into()])]
        );
        assert_eq!(p.fixed_time, None);
        let p = iq("SELECT mean(usage) FROM cpu WHERE host !~ /c/ GROUP BY host").unwrap();
        assert_eq!(p.group_tags, ["host"]);
        assert_eq!(p.fixed_time, Some(0));
        let names: Vec<&str> = p.columns.iter().map(OutCol::name).collect();
        assert_eq!(names, ["time", "mean"]);
        for bad in [
            "SELECT usage FROM cpu WHERE host = 'a' OR region = 'eu'",
            "SELECT usage FROM cpu WHERE host = 'a' OR time > 0",
            "SELECT mean(usage) FROM cpu GROUP BY time(1m, 10s)",
            "SELECT mean(usage) FROM cpu GROUP BY time(1m) fill(5)",
            "SELECT usage FROM cpu SLIMIT 1",
            "SELECT usage FROM cpu WHERE host =~ /(/",
        ] {
            assert!(
                compile_influxql(bad, &Params::new(), &schema, 1000, 1_000_000).is_err(),
                "accepted {bad:?}"
            );
        }
    }

    #[test]
    fn influxql_show() {
        let s = |q: &str| compile_influxql(q, &Params::new(), &schema, 1000, 0).unwrap();
        assert_eq!(s("SHOW DATABASES"), Statement::ShowDatabases);
        assert_eq!(
            s("show measurements limit 3"),
            Statement::ShowMeasurements(Some(3))
        );
        assert_eq!(
            s("SHOW TAG KEYS FROM cpu"),
            Statement::ShowTagKeys(Some("cpu".into()))
        );
        match s(r#"SHOW TAG VALUES FROM "cpu" WITH KEY =~ /^h/"#) {
            Statement::ShowTagValues(Some(m), sel) => {
                assert_eq!(m, "cpu");
                assert!(sel.matches("host") && !sel.matches("region"));
            }
            other => panic!("{other:?}"),
        }
        assert_eq!(
            split_statements("SHOW DATABASES; SELECT ';' FROM x;").len(),
            2
        );
    }
}
