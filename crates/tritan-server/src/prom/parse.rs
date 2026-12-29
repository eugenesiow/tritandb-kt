//! A PromQL parser for the subset the evaluator supports: vector and range selectors with
//! `=`, `!=`, `=~`, `!~` matchers and `offset`, number and string literals, unary minus,
//! function calls, aggregations with `by`/`without` (parameters for `topk`, `bottomk`,
//! `quantile`), and binary operators with `bool`, `on`/`ignoring` and
//! `group_left`/`group_right`. Subqueries and `@` are not supported.

use crate::timefmt::parse_duration;
use regex_lite::Regex;

/// A label matcher.
#[derive(Debug, Clone)]
pub struct Matcher {
    /// Label name.
    pub label: String,
    /// Operator.
    pub op: MatchOp,
    /// Value (a regex source for `=~` and `!~`).
    pub value: String,
    /// The anchored regex, for `=~` and `!~`.
    pub re: Option<Regex>,
}

impl Matcher {
    /// True if a label value (`""` when absent) matches.
    pub fn matches(&self, v: &str) -> bool {
        match self.op {
            MatchOp::Eq => v == self.value,
            MatchOp::Ne => v != self.value,
            MatchOp::Re => self.re.as_ref().is_some_and(|r| r.is_match(v)),
            MatchOp::Nre => !self.re.as_ref().is_some_and(|r| r.is_match(v)),
        }
    }
}

/// A matcher operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MatchOp {
    /// `=`
    Eq,
    /// `!=`
    Ne,
    /// `=~`
    Re,
    /// `!~`
    Nre,
}

/// A series selector.
#[derive(Debug, Clone)]
pub struct Selector {
    /// Matchers, including any `__name__` matcher (a bare metric name is `__name__="..."`).
    pub matchers: Vec<Matcher>,
    /// `offset`, in milliseconds.
    pub offset_ms: i64,
}

/// Aggregation grouping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Grouping {
    /// No clause: one group.
    None,
    /// `by (...)`.
    By(Vec<String>),
    /// `without (...)`.
    Without(Vec<String>),
}

/// Vector matching of a binary operation.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Matching {
    /// `on` (true) or `ignoring` (false) these labels; `None`: neither (match on all labels).
    pub on: Option<(bool, Vec<String>)>,
    /// `group_left` (true) or `group_right` (false), with extra labels to copy.
    pub group: Option<(bool, Vec<String>)>,
}

/// A binary operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BinOp {
    /// `+`
    Add,
    /// `-`
    Sub,
    /// `*`
    Mul,
    /// `/`
    Div,
    /// `%`
    Mod,
    /// `^`
    Pow,
    /// `==`
    Eq,
    /// `!=`
    Ne,
    /// `>`
    Gt,
    /// `<`
    Lt,
    /// `>=`
    Ge,
    /// `<=`
    Le,
    /// `and`
    And,
    /// `or`
    Or,
    /// `unless`
    Unless,
}

impl BinOp {
    /// Comparison operators filter (or, with `bool`, give 0/1).
    pub fn is_comparison(self) -> bool {
        matches!(
            self,
            BinOp::Eq | BinOp::Ne | BinOp::Gt | BinOp::Lt | BinOp::Ge | BinOp::Le
        )
    }

    /// Set operators.
    pub fn is_set(self) -> bool {
        matches!(self, BinOp::And | BinOp::Or | BinOp::Unless)
    }

    fn precedence(self) -> u8 {
        match self {
            BinOp::Or => 1,
            BinOp::And | BinOp::Unless => 2,
            BinOp::Eq | BinOp::Ne | BinOp::Gt | BinOp::Lt | BinOp::Ge | BinOp::Le => 3,
            BinOp::Add | BinOp::Sub => 4,
            BinOp::Mul | BinOp::Div | BinOp::Mod => 5,
            BinOp::Pow => 6,
        }
    }
}

/// An aggregation operator.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AggOp {
    /// `sum`
    Sum,
    /// `avg`
    Avg,
    /// `min`
    Min,
    /// `max`
    Max,
    /// `count`
    Count,
    /// `group`
    Group,
    /// `stddev`
    Stddev,
    /// `stdvar`
    Stdvar,
    /// `topk`
    Topk,
    /// `bottomk`
    Bottomk,
    /// `quantile`
    Quantile,
}

impl AggOp {
    fn from_name(s: &str) -> Option<AggOp> {
        Some(match s {
            "sum" => AggOp::Sum,
            "avg" => AggOp::Avg,
            "min" => AggOp::Min,
            "max" => AggOp::Max,
            "count" => AggOp::Count,
            "group" => AggOp::Group,
            "stddev" => AggOp::Stddev,
            "stdvar" => AggOp::Stdvar,
            "topk" => AggOp::Topk,
            "bottomk" => AggOp::Bottomk,
            "quantile" => AggOp::Quantile,
            _ => return None,
        })
    }

    fn takes_param(self) -> bool {
        matches!(self, AggOp::Topk | AggOp::Bottomk | AggOp::Quantile)
    }
}

/// An expression.
#[derive(Debug, Clone)]
pub enum Expr {
    /// A number.
    Num(f64),
    /// A string.
    Str(String),
    /// An instant vector selector.
    Vector(Selector),
    /// A range vector selector: selector and range in milliseconds.
    Range(Selector, i64),
    /// A function call.
    Call(String, Vec<Expr>),
    /// An aggregation.
    Agg {
        /// Operator.
        op: AggOp,
        /// Parameter (topk, bottomk, quantile).
        param: Option<Box<Expr>>,
        /// The aggregated expression.
        expr: Box<Expr>,
        /// Grouping.
        grouping: Grouping,
    },
    /// A binary operation.
    Binary {
        /// Operator.
        op: BinOp,
        /// Left side.
        lhs: Box<Expr>,
        /// Right side.
        rhs: Box<Expr>,
        /// `bool` modifier.
        return_bool: bool,
        /// Vector matching.
        matching: Matching,
    },
    /// Unary minus.
    Neg(Box<Expr>),
}

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Ident(String),
    Num(f64),
    Dur(i64), // milliseconds
    Str(String),
    Sym(&'static str),
}

const SYMS: [&str; 22] = [
    "==", "!=", "=~", "!~", ">=", "<=", "(", ")", "{", "}", "[", "]", ",", "=", "+", "-", "*", "/",
    "%", "^", ">", "<",
];

fn lex(s: &str) -> Result<Vec<Tok>, String> {
    let b = s.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < b.len() {
        let c = b[i];
        if c.is_ascii_whitespace() {
            i += 1;
        } else if c == b'#' {
            while i < b.len() && b[i] != b'\n' {
                i += 1;
            }
        } else if c == b'"' || c == b'\'' || c == b'`' {
            let mut v = String::new();
            let mut j = i + 1;
            loop {
                let ch = s[j..].chars().next().ok_or("unterminated string")?;
                j += ch.len_utf8();
                if ch as u32 == u32::from(c) {
                    break;
                }
                if ch == '\\' && c != b'`' {
                    let e = s[j..].chars().next().ok_or("unterminated string")?;
                    j += e.len_utf8();
                    let ch = match e {
                        'n' => '\n',
                        't' => '\t',
                        'r' => '\r',
                        '\\' => '\\',
                        '"' => '"',
                        '\'' => '\'',
                        // Other escapes pass through for regexes: "\." means a literal dot.
                        e => {
                            v.push('\\');
                            e
                        }
                    };
                    v.push(ch);
                } else {
                    v.push(ch);
                }
            }
            out.push(Tok::Str(v));
            i = j;
        } else if c.is_ascii_digit() || (c == b'.' && b.get(i + 1).is_some_and(u8::is_ascii_digit))
        {
            // A number, or a duration such as 5m, 1h30m, 500ms.
            let mut j = i;
            while j < b.len() && (b[j].is_ascii_alphanumeric() || b[j] == b'.') {
                // An exponent sign: 1e-3.
                j += 1;
                if j < b.len()
                    && (b[j] == b'-' || b[j] == b'+')
                    && matches!(b[j - 1], b'e' | b'E')
                    && !s[i..j - 1].contains(|c: char| c.is_ascii_alphabetic())
                {
                    j += 1;
                }
            }
            let t = &s[i..j];
            if let Ok(v) = t.parse::<f64>() {
                out.push(Tok::Num(v));
            } else if let Some(v) = t
                .strip_prefix("0x")
                .and_then(|h| i64::from_str_radix(h, 16).ok())
            {
                out.push(Tok::Num(v as f64));
            } else {
                let ns =
                    parse_duration(t).ok_or_else(|| format!("bad number or duration {t:?}"))?;
                out.push(Tok::Dur(
                    i64::try_from(ns / 1_000_000).map_err(|_| "duration too long")?,
                ));
            }
            i = j;
        } else if c.is_ascii_alphabetic() || c == b'_' || c == b':' {
            let n = b[i..]
                .iter()
                .take_while(|b| b.is_ascii_alphanumeric() || **b == b'_' || **b == b':')
                .count();
            out.push(Tok::Ident(s[i..i + n].to_owned()));
            i += n;
        } else {
            let sym = SYMS
                .iter()
                .find(|sym| s[i..].starts_with(**sym))
                .ok_or_else(|| format!("unexpected character {:?}", c as char))?;
            out.push(Tok::Sym(sym));
            i += sym.len();
        }
    }
    Ok(out)
}

struct P {
    toks: Vec<Tok>,
    at: usize,
}

fn binop(t: &Tok) -> Option<BinOp> {
    Some(match t {
        Tok::Sym("+") => BinOp::Add,
        Tok::Sym("-") => BinOp::Sub,
        Tok::Sym("*") => BinOp::Mul,
        Tok::Sym("/") => BinOp::Div,
        Tok::Sym("%") => BinOp::Mod,
        Tok::Sym("^") => BinOp::Pow,
        Tok::Sym("==") => BinOp::Eq,
        Tok::Sym("!=") => BinOp::Ne,
        Tok::Sym(">") => BinOp::Gt,
        Tok::Sym("<") => BinOp::Lt,
        Tok::Sym(">=") => BinOp::Ge,
        Tok::Sym("<=") => BinOp::Le,
        Tok::Ident(s) if s.eq_ignore_ascii_case("and") => BinOp::And,
        Tok::Ident(s) if s.eq_ignore_ascii_case("or") => BinOp::Or,
        Tok::Ident(s) if s.eq_ignore_ascii_case("unless") => BinOp::Unless,
        _ => return None,
    })
}

impl P {
    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.at)
    }

    fn sym(&mut self, s: &str) -> bool {
        if matches!(self.peek(), Some(Tok::Sym(x)) if *x == s) {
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

    fn kw(&mut self, k: &str) -> bool {
        if matches!(self.peek(), Some(Tok::Ident(x)) if x.eq_ignore_ascii_case(k)) {
            self.at += 1;
            true
        } else {
            false
        }
    }

    fn here(&self) -> String {
        match self.peek() {
            None => "end of input".into(),
            Some(t) => format!("{t:?}"),
        }
    }

    fn labels(&mut self) -> Result<Vec<String>, String> {
        self.expect("(")?;
        let mut v = Vec::new();
        if self.sym(")") {
            return Ok(v);
        }
        loop {
            match self.toks.get(self.at).cloned() {
                Some(Tok::Ident(s)) => {
                    v.push(s);
                    self.at += 1;
                }
                _ => return Err(format!("expected a label name, found {}", self.here())),
            }
            if self.sym(")") {
                return Ok(v);
            }
            self.expect(",")?;
            if self.sym(")") {
                return Ok(v);
            }
        }
    }

    fn expr(&mut self, min_prec: u8) -> Result<Expr, String> {
        let mut lhs = self.unary()?;
        while let Some(op) = self.peek().and_then(binop) {
            let prec = op.precedence();
            if prec < min_prec {
                break;
            }
            self.at += 1;
            let return_bool = self.kw("bool");
            if return_bool && !op.is_comparison() {
                return Err("bool is only for comparison operators".into());
            }
            let mut matching = Matching::default();
            if self.kw("on") {
                matching.on = Some((true, self.labels()?));
            } else if self.kw("ignoring") {
                matching.on = Some((false, self.labels()?));
            }
            if self.kw("group_left") {
                let extra = if matches!(self.peek(), Some(Tok::Sym("("))) {
                    self.labels()?
                } else {
                    Vec::new()
                };
                matching.group = Some((true, extra));
            } else if self.kw("group_right") {
                let extra = if matches!(self.peek(), Some(Tok::Sym("("))) {
                    self.labels()?
                } else {
                    Vec::new()
                };
                matching.group = Some((false, extra));
            }
            if matching.group.is_some() && op.is_set() {
                return Err("group modifiers are not allowed with set operators".into());
            }
            // ^ is right-associative.
            let next = if op == BinOp::Pow { prec } else { prec + 1 };
            let rhs = self.expr(next)?;
            lhs = Expr::Binary {
                op,
                lhs: Box::new(lhs),
                rhs: Box::new(rhs),
                return_bool,
                matching,
            };
        }
        Ok(lhs)
    }

    fn unary(&mut self) -> Result<Expr, String> {
        if self.sym("-") {
            // Unary minus binds looser than ^: -2^2 = -4.
            let e = self.expr(BinOp::Pow.precedence())?;
            return Ok(match e {
                Expr::Num(v) => Expr::Num(-v),
                e => Expr::Neg(Box::new(e)),
            });
        }
        if self.sym("+") {
            return self.expr(BinOp::Pow.precedence());
        }
        let e = self.primary()?;
        self.postfix(e)
    }

    /// `[range]` and `offset` after a selector.
    fn postfix(&mut self, e: Expr) -> Result<Expr, String> {
        let mut e = e;
        if self.sym("[") {
            let Expr::Vector(sel) = e else {
                return Err(
                    "a range needs a vector selector (subqueries are not supported)".into(),
                );
            };
            let range = match self.toks.get(self.at).cloned() {
                Some(Tok::Dur(ms)) if ms > 0 => ms,
                Some(Tok::Num(v)) if v > 0.0 => (v * 1000.0) as i64, // seconds
                _ => return Err(format!("expected a duration, found {}", self.here())),
            };
            self.at += 1;
            if matches!(self.peek(), Some(Tok::Sym(_)))
                && !matches!(self.peek(), Some(Tok::Sym("]")))
            {
                return Err("subqueries are not supported".into());
            }
            self.expect("]")?;
            e = Expr::Range(sel, range);
        }
        if self.kw("offset") {
            let neg = self.sym("-");
            let ms = match self.toks.get(self.at).cloned() {
                Some(Tok::Dur(ms)) => ms,
                Some(Tok::Num(v)) => (v * 1000.0) as i64,
                _ => {
                    return Err(format!(
                        "expected a duration after offset, found {}",
                        self.here()
                    ));
                }
            };
            self.at += 1;
            let ms = if neg { -ms } else { ms };
            match &mut e {
                Expr::Vector(s) | Expr::Range(s, _) => s.offset_ms = ms,
                _ => return Err("offset needs a selector".into()),
            }
        }
        if matches!(self.peek(), Some(Tok::Ident(s)) if s == "@") {
            return Err("the @ modifier is not supported".into());
        }
        Ok(e)
    }

    fn matchers(&mut self, sel: &mut Selector) -> Result<(), String> {
        // After "{".
        if self.sym("}") {
            return Ok(());
        }
        loop {
            let label = match self.toks.get(self.at).cloned() {
                Some(Tok::Ident(s)) | Some(Tok::Str(s)) => s,
                _ => return Err(format!("expected a label name, found {}", self.here())),
            };
            self.at += 1;
            let op = match self.toks.get(self.at) {
                Some(Tok::Sym("=")) => MatchOp::Eq,
                Some(Tok::Sym("!=")) => MatchOp::Ne,
                Some(Tok::Sym("=~")) => MatchOp::Re,
                Some(Tok::Sym("!~")) => MatchOp::Nre,
                // A quoted metric name alone: {"metric.name"}.
                Some(Tok::Sym(",")) | Some(Tok::Sym("}")) => {
                    sel.matchers
                        .push(matcher("__name__".into(), MatchOp::Eq, label)?);
                    if self.sym("}") {
                        return Ok(());
                    }
                    self.expect(",")?;
                    continue;
                }
                _ => {
                    return Err(format!(
                        "expected a matcher operator, found {}",
                        self.here()
                    ));
                }
            };
            self.at += 1;
            let value = match self.toks.get(self.at).cloned() {
                Some(Tok::Str(s)) => s,
                _ => return Err(format!("expected a string, found {}", self.here())),
            };
            self.at += 1;
            sel.matchers.push(matcher(label, op, value)?);
            if self.sym("}") {
                return Ok(());
            }
            self.expect(",")?;
            if self.sym("}") {
                return Ok(());
            }
        }
    }

    fn primary(&mut self) -> Result<Expr, String> {
        let t = self
            .toks
            .get(self.at)
            .cloned()
            .ok_or("unexpected end of input")?;
        self.at += 1;
        match t {
            Tok::Num(v) => Ok(Expr::Num(v)),
            Tok::Dur(ms) => Ok(Expr::Num(ms as f64 / 1000.0)),
            Tok::Str(s) => Ok(Expr::Str(s)),
            Tok::Sym("(") => {
                let e = self.expr(0)?;
                self.expect(")")?;
                Ok(e)
            }
            Tok::Sym("{") => {
                let mut sel = Selector {
                    matchers: Vec::new(),
                    offset_ms: 0,
                };
                self.matchers(&mut sel)?;
                if !sel.matchers.iter().any(|m| !m.matches("")) {
                    return Err("a selector needs at least one matcher that does not match the empty string".into());
                }
                Ok(Expr::Vector(sel))
            }
            Tok::Ident(name) => {
                let lower = name.to_ascii_lowercase();
                if lower == "inf" {
                    return Ok(Expr::Num(f64::INFINITY));
                }
                if lower == "nan" {
                    return Ok(Expr::Num(f64::NAN));
                }
                if let Some(op) = AggOp::from_name(&lower) {
                    if matches!(self.peek(), Some(Tok::Sym("(")))
                        || matches!(self.peek(), Some(Tok::Ident(k)) if k == "by" || k == "without")
                    {
                        return self.aggregation(op);
                    }
                }
                if matches!(self.peek(), Some(Tok::Sym("("))) {
                    self.at += 1;
                    let mut args = Vec::new();
                    if !self.sym(")") {
                        loop {
                            args.push(self.expr(0)?);
                            if self.sym(")") {
                                break;
                            }
                            self.expect(",")?;
                        }
                    }
                    return Ok(Expr::Call(lower, args));
                }
                let mut sel = Selector {
                    matchers: vec![matcher("__name__".into(), MatchOp::Eq, name)?],
                    offset_ms: 0,
                };
                if self.sym("{") {
                    self.matchers(&mut sel)?;
                }
                Ok(Expr::Vector(sel))
            }
            t => Err(format!("unexpected {t:?}")),
        }
    }

    fn grouping(&mut self) -> Result<Option<Grouping>, String> {
        if self.kw("by") {
            Ok(Some(Grouping::By(self.labels()?)))
        } else if self.kw("without") {
            Ok(Some(Grouping::Without(self.labels()?)))
        } else {
            Ok(None)
        }
    }

    fn aggregation(&mut self, op: AggOp) -> Result<Expr, String> {
        let before = self.grouping()?;
        self.expect("(")?;
        let param = if op.takes_param() {
            let p = self.expr(0)?;
            self.expect(",")?;
            Some(Box::new(p))
        } else {
            None
        };
        let expr = self.expr(0)?;
        self.expect(")")?;
        let after = self.grouping()?;
        if before.is_some() && after.is_some() {
            return Err("two grouping clauses".into());
        }
        Ok(Expr::Agg {
            op,
            param,
            expr: Box::new(expr),
            grouping: before.or(after).unwrap_or(Grouping::None),
        })
    }
}

/// A matcher (compiles the anchored regex for `=~` and `!~`).
pub fn matcher(label: String, op: MatchOp, value: String) -> Result<Matcher, String> {
    let re = match op {
        MatchOp::Re | MatchOp::Nre => Some(
            Regex::new(&format!("^(?:{value})$"))
                .map_err(|e| format!("bad regex {value:?}: {e}"))?,
        ),
        _ => None,
    };
    Ok(Matcher {
        label,
        op,
        value,
        re,
    })
}

/// Parses an expression.
pub fn parse(s: &str) -> Result<Expr, String> {
    let mut p = P {
        toks: lex(s)?,
        at: 0,
    };
    let e = p.expr(0)?;
    if p.at != p.toks.len() {
        return Err(format!("unexpected {}", p.here()));
    }
    Ok(e)
}

/// Parses a selector for `match[]`.
pub fn parse_selector(s: &str) -> Result<Selector, String> {
    match parse(s)? {
        Expr::Vector(sel) => Ok(sel),
        _ => Err(format!("{s:?} is not a series selector")),
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;

    #[test]
    fn selectors_and_ranges() {
        match parse(r#"http_requests_total{job="api", code=~"5..", path!~"/health|/ready", env!=""}[5m] offset 1h"#).unwrap() {
            Expr::Range(sel, range) => {
                assert_eq!(range, 300_000);
                assert_eq!(sel.offset_ms, 3_600_000);
                assert_eq!(sel.matchers.len(), 5);
                assert!(sel.matchers[2].matches("503") && !sel.matchers[2].matches("5000"));
                assert!(sel.matchers[3].matches("/api") && !sel.matchers[3].matches("/ready"));
                assert!(!sel.matchers[4].matches(""));
            }
            e => panic!("{e:?}"),
        }
        assert!(matches!(
            parse(r#"{__name__=~"cpu_.*"}"#).unwrap(),
            Expr::Vector(_)
        ));
        assert!(parse(r#"{job=~".*"}"#).is_err(), "matches everything");
        assert!(parse("foo[5m:1m]").is_err(), "subquery");
        assert!(parse("foo @ 100").is_err());
    }

    #[test]
    fn precedence() {
        // 1 + 2 * 3 ^ 2 ^ 1 = 1 + (2 * (3 ^ (2 ^ 1)))
        match parse("1 + 2 * 3 ^ 2 ^ 1").unwrap() {
            Expr::Binary {
                op: BinOp::Add,
                rhs,
                ..
            } => match *rhs {
                Expr::Binary {
                    op: BinOp::Mul,
                    rhs,
                    ..
                } => match *rhs {
                    Expr::Binary {
                        op: BinOp::Pow,
                        rhs,
                        ..
                    } => {
                        assert!(matches!(*rhs, Expr::Binary { op: BinOp::Pow, .. }))
                    }
                    e => panic!("{e:?}"),
                },
                e => panic!("{e:?}"),
            },
            e => panic!("{e:?}"),
        }
        // -2 ^ 2 = -(2 ^ 2)
        assert!(matches!(parse("-2 ^ 2").unwrap(), Expr::Neg(_)));
        assert!(matches!(
            parse("a or b and c").unwrap(),
            Expr::Binary { op: BinOp::Or, .. }
        ));
    }

    #[test]
    fn aggregations_and_modifiers() {
        match parse("sum by (job) (rate(x[1m])) > bool on(job) group_left(team) y").unwrap() {
            Expr::Binary {
                op: BinOp::Gt,
                lhs,
                return_bool,
                matching,
                ..
            } => {
                assert!(return_bool);
                assert_eq!(matching.on, Some((true, vec!["job".into()])));
                assert_eq!(matching.group, Some((true, vec!["team".into()])));
                assert!(matches!(
                    *lhs,
                    Expr::Agg {
                        op: AggOp::Sum,
                        grouping: Grouping::By(_),
                        ..
                    }
                ));
            }
            e => panic!("{e:?}"),
        }
        assert!(matches!(
            parse("topk(3, x) without (instance)").unwrap(),
            Expr::Agg {
                op: AggOp::Topk,
                param: Some(_),
                grouping: Grouping::Without(_),
                ..
            }
        ));
        assert!(matches!(
            parse("count(up)").unwrap(),
            Expr::Agg {
                op: AggOp::Count,
                ..
            }
        ));
        assert!(parse("sum by (a) (x) by (b)").is_err());
        assert!(parse("x + bool y").is_err());
        assert!(parse("1 +").is_err());
        assert!(parse("max_over_time(cpu_usage_user{hostname=~'host_1|host_2'}[1m])").is_ok());
        assert!(matches!(parse("5m").unwrap(), Expr::Num(v) if v == 300.0));
        assert!(matches!(parse("1e-3").unwrap(), Expr::Num(v) if v == 0.001));
    }
}
