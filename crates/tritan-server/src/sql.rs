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
//! agg:  count sum avg (mean) min max first last time_weighted_avg m4
//! pred: time (= | < | <= | > | >=) t  |  time BETWEEN t AND t
//!       |  tag = 'v'  |  tag (!= | <>) 'v'  |  tag [NOT] IN ('v', ...)
//! t:    integer (database units) | 'RFC 3339' | now() ; each optionally ± INTERVAL '...'
//! ```
//!
//! Identifiers may be double-quoted; keywords are case-insensitive. A query with aggregates
//! returns one row per bucket and group: grouped by the listed tags (by series when they are
//! every tag key), or overall.

use crate::timefmt::{ns_to_units, parse_duration, parse_rfc3339};
use std::time::Duration;
use tritan::{Agg, AggKind, ColumnType, FieldDef, Fill, GroupBy, Query, TagFilter, Window};

/// Looks up a table: its fields and the tag keys of its series.
pub type TableOf<'a> = dyn Fn(&str) -> Result<(Vec<FieldDef>, Vec<String>), String> + 'a;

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
    Sym(&'static str),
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
            b'0'..=b'9' => {
                let n = b[i..]
                    .iter()
                    .take_while(|b| b.is_ascii_digit() || **b == b'.')
                    .count();
                out.push(Tok::Num(s[i..i + n].to_owned()));
                i += n;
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
    per_second: i64,
    now: i64,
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
            Some(Tok::Num(s)) => s.clone(),
            Some(Tok::Sym(s)) => format!("{s:?}"),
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

    fn string(&mut self) -> Result<String, String> {
        match self.next() {
            Some(Tok::Str(s)) => Ok(s),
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
        let mut t = match self.next() {
            Some(Tok::Num(n)) => n.parse::<i64>().map_err(|_| format!("bad time {n}"))?,
            Some(Tok::Sym("-")) => match self.next() {
                Some(Tok::Num(n)) => -n.parse::<i64>().map_err(|_| format!("bad time -{n}"))?,
                _ => return Err("bad time".into()),
            },
            Some(Tok::Str(s)) => {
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
            let d = ns_to_units(self.interval()?, self.per_second);
            t = t.saturating_add(sign * d);
        }
        Ok(t)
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

/// Compiles `sql` for a table with `fields` whose series have `tag_keys`. `table_of` is called
/// first with the table name to look those up.
pub fn compile(
    sql: &str,
    table_of: &TableOf<'_>,
    per_second: i64,
    now: i64,
) -> Result<Plan, String> {
    let toks = lex(sql)?;
    // The table name first: the items need the schema.
    let from = toks
        .iter()
        .position(|t| matches!(t, Tok::Ident(s, false) if s.eq_ignore_ascii_case("from")))
        .ok_or("expected FROM")?;
    let table = match toks.get(from + 1) {
        Some(Tok::Ident(s, _)) => s.clone(),
        _ => return Err("expected a table after FROM".into()),
    };
    let (fields, tag_keys) = table_of(&table)?;
    let mut p = P {
        toks,
        at: 0,
        fields: &fields,
        tag_keys: &tag_keys,
        per_second,
        now,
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
    let mut q = Query::table(&table);
    let (mut t0, mut t1) = (i64::MIN, i64::MAX);
    if p.kw("where") {
        loop {
            let col = p.ident()?;
            if col.eq_ignore_ascii_case("time") && p.is_field(&col).is_none() {
                if p.kw("between") {
                    let a = p.time_expr()?;
                    p.expect_kw("and")?;
                    let b = p.time_expr()?;
                    t0 = t0.max(a);
                    t1 = t1.min(b);
                } else {
                    let op = match p.next() {
                        Some(Tok::Sym(s)) if matches!(s, "=" | "<" | "<=" | ">" | ">=") => s,
                        _ => return Err("expected a comparison after time".into()),
                    };
                    let t = p.time_expr()?;
                    match op {
                        "=" => {
                            t0 = t0.max(t);
                            t1 = t1.min(t);
                        }
                        "<" => t1 = t1.min(t.saturating_sub(1)),
                        "<=" => t1 = t1.min(t),
                        ">" => t0 = t0.max(t.saturating_add(1)),
                        _ => t0 = t0.max(t),
                    }
                }
            } else {
                if p.is_field(&col).is_some() {
                    return Err(format!(
                        "WHERE on the field {col:?}: only time and tag predicates are supported"
                    ));
                }
                let not = p.kw("not");
                if p.kw("in") {
                    p.expect("(")?;
                    let mut vs = Vec::new();
                    loop {
                        vs.push(p.string()?);
                        if !p.sym(",") {
                            break;
                        }
                    }
                    p.expect(")")?;
                    if not {
                        for v in vs {
                            q = q.filter(TagFilter::Ne(col.clone(), v));
                        }
                    } else {
                        q = q.filter(TagFilter::In(col, vs));
                    }
                } else {
                    if not {
                        return Err("expected IN after NOT".into());
                    }
                    let ne = match p.next() {
                        Some(Tok::Sym("=")) => false,
                        Some(Tok::Sym("!=")) => true,
                        _ => return Err(format!("expected = or != after {col:?}")),
                    };
                    let v = p.string()?;
                    q = q.filter(if ne {
                        TagFilter::Ne(col, v)
                    } else {
                        TagFilter::Eq(col, v)
                    });
                }
            }
            if !p.kw("and") {
                break;
            }
        }
    }
    q = q.time(t0..=t1);
    // GROUP BY: bucket (by expression, alias or the item) and tags.
    let mut group_tags: Vec<String> = Vec::new();
    let mut group_bucket: Option<Duration> = None;
    if p.kw("group") {
        p.expect_kw("by")?;
        loop {
            let start = p.at;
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
    if p.kw("fill") {
        p.expect("(")?;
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
    p.sym(";");
    if p.peek().is_some() {
        return Err(format!("unexpected {}", p.here()));
    }

    let aggregate = items.iter().any(|(it, _)| matches!(it, Item::Agg(..)));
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
        ) {
            if a != b {
                return Err("the selected time_bucket differs from the grouped one".into());
            }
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
        if !group_tags.is_empty() || group_bucket.is_some() || fill != Fill::None {
            return Err("GROUP BY and FILL need aggregates".into());
        }
        let mut selected: Vec<String> = Vec::new();
        let mut windows = Vec::new();
        let mut pending: Vec<(OutCol, Option<usize>)> = Vec::new(); // (column, selected field idx)
        for (it, alias) in &items {
            match it {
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
    Ok(Plan {
        query: q,
        columns,
        order,
        limit,
        offset,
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

    fn schema(_: &str) -> Result<(Vec<FieldDef>, Vec<String>), String> {
        Ok((
            vec![
                FieldDef {
                    name: "usage".into(),
                    column_type: ColumnType::F64,
                },
                FieldDef {
                    name: "n".into(),
                    column_type: ColumnType::I64,
                },
            ],
            vec!["host".into(), "region".into()],
        ))
    }

    fn c(sql: &str) -> Result<Plan, String> {
        compile(sql, &schema, 1000, 1_000_000)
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
    fn errors() {
        for bad in [
            "SELECT usage, avg(n) FROM cpu",
            "SELECT nope FROM cpu",
            "SELECT * FROM cpu WHERE usage > 1",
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
}
