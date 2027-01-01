//! InfluxDB line protocol (v1/v2/v3 write APIs):
//!
//! ```text
//! measurement[,tag=value...] field=value[,field=value...] [timestamp]
//! ```
//!
//! Measurements escape `,` and space with `\`; tag keys, tag values and field keys also escape
//! `=`. Field values: floats (`1`, `-1.5e3`), integers (`1i`), unsigned integers (`1u`),
//! booleans (`t`, `T`, `true`, `True`, `TRUE` and the same for false) and strings (`"..."`,
//! escaping `"` and `\`). The timestamp is optional (the server's clock is used); lines starting
//! with `#` and empty lines are skipped. A repeated field keeps its last value.

use std::borrow::Cow;

/// A field value.
#[derive(Debug, Clone, PartialEq)]
pub enum FieldValue {
    /// Float.
    F64(f64),
    /// Integer (`i`).
    I64(i64),
    /// Unsigned integer (`u`), stored as an integer when it fits.
    U64(u64),
    /// Boolean.
    Bool(bool),
    /// String.
    Str(String),
    /// Histogram (never parsed from line protocol; OTLP and remote write make them).
    Histogram(Box<tritan::Histogram>),
}

/// One parsed line. Names borrow from the body unless they held escapes.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Point<'a> {
    /// Measurement (table).
    pub measurement: Cow<'a, str>,
    /// Tags as written.
    pub tags: Vec<(Cow<'a, str>, Cow<'a, str>)>,
    /// Fields, each name once (the last value wins).
    pub fields: Vec<(Cow<'a, str>, FieldValue)>,
    /// Timestamp in the request's precision, if given.
    pub ts: Option<i64>,
}

/// A parse error, with its 1-based line number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParseError {
    /// Line number.
    pub line: usize,
    /// What is wrong.
    pub msg: String,
}

impl std::fmt::Display for ParseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "line {}: {}", self.line, self.msg)
    }
}

/// Parses a request body into points. Fails on the first bad line.
pub fn parse(body: &[u8]) -> Result<Vec<Point<'_>>, ParseError> {
    let mut out = Vec::new();
    parse_each(body, |p| {
        out.push(p.clone());
        Ok(())
    })?;
    Ok(out)
}

/// Parses a request body, handing each point to `f` (one buffer, reused for every line).
/// Stops at the first bad line, or the first error from `f`, reported at that line.
pub fn parse_each<'a>(
    body: &'a [u8],
    mut f: impl FnMut(&Point<'a>) -> Result<(), String>,
) -> Result<(), ParseError> {
    let text = std::str::from_utf8(body).map_err(|e| {
        let line = 1 + body[..e.valid_up_to()]
            .iter()
            .filter(|&&b| b == b'\n')
            .count();
        ParseError {
            line,
            msg: "not UTF-8".into(),
        }
    })?;
    let mut p = Point::default();
    for (i, line) in text.split('\n').enumerate() {
        let line = line.strip_suffix('\r').unwrap_or(line);
        let trimmed = line.trim_start();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        parse_line(trimmed, &mut p)
            .and_then(|()| f(&p))
            .map_err(|msg| ParseError { line: i + 1, msg })?;
    }
    Ok(())
}

/// Splits off a token ending at an unescaped byte in `stops` (or the end); returns it unescaped
/// (`\` before any of `escapes` drops; other backslashes stay) and the rest from the stop byte.
fn token<'a>(s: &'a str, stops: &[u8], escapes: &[u8]) -> (Cow<'a, str>, &'a str) {
    let b = s.as_bytes();
    let mut i = 0;
    let mut escaped = false;
    while i < b.len() {
        if b[i] == b'\\' && i + 1 < b.len() && escapes.contains(&b[i + 1]) {
            escaped = true;
            i += 2;
            continue;
        }
        if stops.contains(&b[i]) {
            break;
        }
        i += 1;
    }
    let raw = &s[..i];
    let tok = if escaped {
        let mut out = String::with_capacity(raw.len());
        let mut chars = raw.chars().peekable();
        while let Some(c) = chars.next() {
            if c == '\\'
                && let Some(&n) = chars.peek()
                && n.is_ascii()
                && escapes.contains(&(n as u8))
            {
                out.push(n);
                chars.next();
                continue;
            }
            out.push(c);
        }
        Cow::Owned(out)
    } else {
        Cow::Borrowed(raw)
    };
    (tok, &s[i..])
}

/// Parses one line into `p`, reusing its buffers.
fn parse_line<'a>(line: &'a str, p: &mut Point<'a>) -> Result<(), String> {
    let (measurement, mut rest) = token(line, b", ", b", \\");
    if measurement.is_empty() {
        return Err("missing measurement".into());
    }
    p.measurement = measurement;
    let tags = &mut p.tags;
    tags.clear();
    while let Some(r) = rest.strip_prefix(',') {
        let (k, r) = token(r, b"=, ", b",= \\");
        let r = r
            .strip_prefix('=')
            .ok_or_else(|| format!("tag {k:?} has no value"))?;
        let (v, r) = token(r, b", ", b",= \\");
        if k.is_empty() || v.is_empty() {
            return Err("empty tag key or value".into());
        }
        tags.push((k, v));
        rest = r;
    }
    let mut rest = rest
        .strip_prefix(' ')
        .ok_or("missing fields")?
        .trim_start_matches(' ');
    let fields = &mut p.fields;
    fields.clear();
    loop {
        let (k, r) = token(rest, b"=, ", b",= \\");
        let r = r
            .strip_prefix('=')
            .ok_or_else(|| format!("field {k:?} has no value"))?;
        if k.is_empty() {
            return Err("empty field key".into());
        }
        let (v, r) = field_value(r)?;
        match fields.iter_mut().find(|(n, _)| *n == k) {
            Some(f) => f.1 = v,
            None => fields.push((k, v)),
        }
        match r.strip_prefix(',') {
            Some(r) => rest = r,
            None => {
                rest = r;
                break;
            }
        }
    }
    let rest = rest.trim_matches(' ');
    p.ts = if rest.is_empty() {
        None
    } else {
        Some(
            rest.parse::<i64>()
                .map_err(|_| format!("bad timestamp {rest:?}"))?,
        )
    };
    Ok(())
}

fn field_value(s: &str) -> Result<(FieldValue, &str), String> {
    if let Some(body) = s.strip_prefix('"') {
        let b = body.as_bytes();
        let mut out = String::new();
        let mut i = 0;
        let mut start = 0;
        while i < b.len() {
            match b[i] {
                b'\\' if i + 1 < b.len() && (b[i + 1] == b'"' || b[i + 1] == b'\\') => {
                    out.push_str(&body[start..i]);
                    out.push(b[i + 1] as char);
                    i += 2;
                    start = i;
                }
                b'"' => {
                    out.push_str(&body[start..i]);
                    return Ok((FieldValue::Str(out), &body[i + 1..]));
                }
                _ => i += 1,
            }
        }
        return Err("unterminated string field".into());
    }
    let end = s.find([',', ' ']).unwrap_or(s.len());
    let (v, rest) = s.split_at(end);
    let bad = || format!("bad field value {v:?}");
    let value = match v {
        "t" | "T" | "true" | "True" | "TRUE" => FieldValue::Bool(true),
        "f" | "F" | "false" | "False" | "FALSE" => FieldValue::Bool(false),
        _ => {
            if let Some(n) = v.strip_suffix('i') {
                FieldValue::I64(n.parse().map_err(|_| bad())?)
            } else if let Some(n) = v.strip_suffix('u') {
                FieldValue::U64(n.parse().map_err(|_| bad())?)
            } else {
                // Rust also accepts "inf", "NaN" and "infinity": line protocol does not.
                let ok = !v.is_empty()
                    && v.bytes().all(|c| {
                        c.is_ascii_digit() || matches!(c, b'.' | b'-' | b'+' | b'e' | b'E')
                    });
                if !ok {
                    return Err(bad());
                }
                FieldValue::F64(v.parse().map_err(|_| bad())?)
            }
        }
    };
    Ok((value, rest))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn one(s: &str) -> Point<'_> {
        let mut v = parse(s.as_bytes()).unwrap();
        assert_eq!(v.len(), 1);
        v.remove(0)
    }

    #[test]
    fn basic_types() {
        let p = one("cpu,host=a,region=us usage=1.5,n=3i,u=7u,ok=t,msg=\"hi\" 1700000000000000000");
        assert_eq!(p.measurement, "cpu");
        assert_eq!(
            p.tags,
            [("host".into(), "a".into()), ("region".into(), "us".into())]
        );
        assert_eq!(
            p.fields,
            [
                ("usage".into(), FieldValue::F64(1.5)),
                ("n".into(), FieldValue::I64(3)),
                ("u".into(), FieldValue::U64(7)),
                ("ok".into(), FieldValue::Bool(true)),
                ("msg".into(), FieldValue::Str("hi".into())),
            ]
        );
        assert_eq!(p.ts, Some(1_700_000_000_000_000_000));
        let p = one("m v=1");
        assert_eq!((p.fields[0].1.clone(), p.ts), (FieldValue::F64(1.0), None));
        assert_eq!(one("m v=-1.5e3 -5").ts, Some(-5));
        assert_eq!(one("m v=FALSE").fields[0].1, FieldValue::Bool(false));
    }

    #[test]
    fn escapes() {
        let p = one(r#"my\ m\,x,t\ k=v\,1\=2 f\=k="a \"q\" \\ b",g=1 9"#);
        assert_eq!(p.measurement, "my m,x");
        assert_eq!(p.tags, [("t k".into(), "v,1=2".into())]);
        assert_eq!(
            p.fields[0],
            ("f=k".into(), FieldValue::Str(r#"a "q" \ b"#.into()))
        );
        assert_eq!(p.fields[1], ("g".into(), FieldValue::F64(1.0)));
        // A string field may hold spaces, commas and equals signs.
        let p = one(r#"m s="a, b=c d" 1"#);
        assert_eq!(p.fields[0].1, FieldValue::Str("a, b=c d".into()));
        // Other backslashes stay.
        assert_eq!(one(r"m\n v=1").measurement, r"m\n");
    }

    #[test]
    fn comments_blank_lines_and_crlf() {
        let v = parse(b"# hello\n\nm v=1 1\r\n  \nm v=2 2\n").unwrap();
        assert_eq!(v.len(), 2);
        assert_eq!(v[1].ts, Some(2));
    }

    #[test]
    fn repeated_field_keeps_last() {
        assert_eq!(
            one("m v=1,v=2").fields,
            [("v".into(), FieldValue::F64(2.0))]
        );
    }

    #[test]
    fn errors() {
        for bad in [
            "m",
            "m ",
            "m v",
            "m v=",
            "m,t v=1",
            "m,t= v=1",
            "m v=1x",
            "m v=inf",
            "m v=NaN",
            "m v=\"open",
            "m v=1 12x",
            "m v=1i2",
            "m v=99999999999999999999i",
            ",t=1 v=1",
            "m =1",
        ] {
            assert!(parse(bad.as_bytes()).is_err(), "accepted {bad:?}");
        }
        let e = parse(b"m v=1\nm v=x\n").unwrap_err();
        assert_eq!(e.line, 2);
        assert!(parse(b"m v=1 \xff").is_err());
    }
}
