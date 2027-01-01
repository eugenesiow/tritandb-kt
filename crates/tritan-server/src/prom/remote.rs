//! Prometheus remote write: snappy block decompression and the protobuf messages of remote
//! write 1.0 (`prometheus.WriteRequest`) and 2.0 (`io.prometheus.write.v2.Request`).
//! Histograms, exemplars and metadata are skipped.

/// One series: labels (with `__name__`) and samples (milliseconds, value).
#[derive(Debug, Clone, PartialEq)]
pub struct Series {
    /// Labels.
    pub labels: Vec<(String, String)>,
    /// Samples: (timestamp ms, value).
    pub samples: Vec<(i64, f64)>,
}

/// Decompresses a snappy block (no framing), refusing output past `limit`.
pub fn snappy_decode(src: &[u8], limit: usize) -> Result<Vec<u8>, String> {
    let err = |m: &str| format!("snappy: {m}");
    let (n, mut i) = varint(src, 0).ok_or_else(|| err("bad length"))?;
    let n = usize::try_from(n).map_err(|_| err("bad length"))?;
    if n > limit {
        return Err(err("too large"));
    }
    let mut out: Vec<u8> = Vec::with_capacity(n);
    while i < src.len() {
        let tag = src[i];
        i += 1;
        let (len, offset) = match tag & 3 {
            0 => {
                let mut len = usize::from(tag >> 2) + 1;
                if len > 60 {
                    let k = len - 60; // 1..=4 extra length bytes
                    let b = src.get(i..i + k).ok_or_else(|| err("truncated literal"))?;
                    len = b.iter().rev().fold(0usize, |a, &x| a << 8 | usize::from(x)) + 1;
                    i += k;
                }
                let lit = src
                    .get(i..i + len)
                    .ok_or_else(|| err("truncated literal"))?;
                if out.len() + len > n {
                    return Err(err("output overrun"));
                }
                out.extend_from_slice(lit);
                i += len;
                continue;
            }
            1 => {
                let b = *src.get(i).ok_or_else(|| err("truncated copy"))?;
                i += 1;
                (
                    usize::from(tag >> 2 & 7) + 4,
                    usize::from(tag >> 5) << 8 | usize::from(b),
                )
            }
            2 => {
                let b = src.get(i..i + 2).ok_or_else(|| err("truncated copy"))?;
                i += 2;
                (
                    usize::from(tag >> 2) + 1,
                    usize::from(u16::from_le_bytes([b[0], b[1]])),
                )
            }
            _ => {
                let b = src.get(i..i + 4).ok_or_else(|| err("truncated copy"))?;
                i += 4;
                let o = u32::from_le_bytes([b[0], b[1], b[2], b[3]]);
                (
                    usize::from(tag >> 2) + 1,
                    usize::try_from(o).map_err(|_| err("bad offset"))?,
                )
            }
        };
        if offset == 0 || offset > out.len() || out.len() + len > n {
            return Err(err("bad copy"));
        }
        let start = out.len() - offset;
        for k in 0..len {
            let b = out[start + k]; // may overlap what this copy writes
            out.push(b);
        }
    }
    if out.len() != n {
        return Err(err("length mismatch"));
    }
    Ok(out)
}

fn varint(b: &[u8], mut i: usize) -> Option<(u64, usize)> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        let x = *b.get(i)?;
        i += 1;
        v |= u64::from(x & 0x7f) << shift;
        if x & 0x80 == 0 {
            return Some((v, i));
        }
    }
    None
}

/// A protobuf field: number and value.
pub(crate) enum Field<'a> {
    Varint(u64),
    Fixed64(u64),
    Bytes(&'a [u8]),
    Fixed32,
}

/// Iterates over the fields of a message.
pub(crate) struct Fields<'a> {
    b: &'a [u8],
    i: usize,
}

impl<'a> Iterator for Fields<'a> {
    type Item = Result<(u64, Field<'a>), String>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.i >= self.b.len() {
            return None;
        }
        let bad = || Some(Err("protobuf: malformed message".to_owned()));
        let Some((key, i)) = varint(self.b, self.i) else {
            return bad();
        };
        let (num, wire) = (key >> 3, key & 7);
        let f = match wire {
            0 => {
                let Some((v, j)) = varint(self.b, i) else {
                    return bad();
                };
                self.i = j;
                Field::Varint(v)
            }
            1 => {
                let Some(x) = self.b.get(i..i + 8) else {
                    return bad();
                };
                self.i = i + 8;
                Field::Fixed64(u64::from_le_bytes(x.try_into().unwrap_or([0; 8])))
            }
            2 => {
                let Some((n, j)) = varint(self.b, i) else {
                    return bad();
                };
                let Some(end) = usize::try_from(n).ok().and_then(|n| j.checked_add(n)) else {
                    return bad();
                };
                let Some(x) = self.b.get(j..end) else {
                    return bad();
                };
                self.i = end;
                Field::Bytes(x)
            }
            5 => {
                if self.b.len() < i + 4 {
                    return bad();
                }
                self.i = i + 4;
                Field::Fixed32
            }
            _ => return bad(),
        };
        Some(Ok((num, f)))
    }
}

pub(crate) fn fields(b: &[u8]) -> Fields<'_> {
    Fields { b, i: 0 }
}

pub(crate) fn utf8(b: &[u8]) -> Result<String, String> {
    String::from_utf8(b.to_vec()).map_err(|_| "protobuf: string is not UTF-8".to_owned())
}

fn sample(b: &[u8]) -> Result<(i64, f64), String> {
    let (mut t, mut v) = (0i64, 0f64);
    for f in fields(b) {
        match f? {
            (1, Field::Fixed64(x)) => v = f64::from_bits(x),
            (2, Field::Varint(x)) => t = x as i64,
            _ => {}
        }
    }
    Ok((t, v))
}

/// Decodes a remote write 1.0 `WriteRequest`.
pub fn decode_v1(b: &[u8]) -> Result<Vec<Series>, String> {
    let mut out = Vec::new();
    for f in fields(b) {
        if let (1, Field::Bytes(ts)) = f? {
            let mut s = Series {
                labels: Vec::new(),
                samples: Vec::new(),
            };
            for f in fields(ts) {
                match f? {
                    (1, Field::Bytes(l)) => {
                        let (mut k, mut v) = (String::new(), String::new());
                        for f in fields(l) {
                            match f? {
                                (1, Field::Bytes(x)) => k = utf8(x)?,
                                (2, Field::Bytes(x)) => v = utf8(x)?,
                                _ => {}
                            }
                        }
                        s.labels.push((k, v));
                    }
                    (2, Field::Bytes(x)) => s.samples.push(sample(x)?),
                    _ => {}
                }
            }
            out.push(s);
        }
    }
    Ok(out)
}

/// Decodes a remote write 2.0 `Request` (labels by reference into the symbol table).
pub fn decode_v2(b: &[u8]) -> Result<Vec<Series>, String> {
    let mut symbols: Vec<String> = Vec::new();
    let mut raw: Vec<&[u8]> = Vec::new();
    for f in fields(b) {
        match f? {
            (4, Field::Bytes(x)) => symbols.push(utf8(x)?),
            (5, Field::Bytes(x)) => raw.push(x),
            _ => {}
        }
    }
    let sym = |i: u64| -> Result<String, String> {
        usize::try_from(i)
            .ok()
            .and_then(|i| symbols.get(i))
            .cloned()
            .ok_or_else(|| "remote write 2.0: symbol reference out of range".to_owned())
    };
    let mut out = Vec::new();
    for ts in raw {
        let mut refs = Vec::new();
        let mut s = Series {
            labels: Vec::new(),
            samples: Vec::new(),
        };
        for f in fields(ts) {
            match f? {
                (1, Field::Bytes(packed)) => {
                    let mut i = 0;
                    while i < packed.len() {
                        let (v, j) = varint(packed, i).ok_or("protobuf: bad packed varint")?;
                        refs.push(v);
                        i = j;
                    }
                }
                (1, Field::Varint(v)) => refs.push(v),
                (2, Field::Bytes(x)) => s.samples.push(sample(x)?),
                _ => {}
            }
        }
        if refs.len() % 2 != 0 {
            return Err("remote write 2.0: odd number of label references".into());
        }
        for p in refs.chunks(2) {
            s.labels.push((sym(p[0])?, sym(p[1])?));
        }
        out.push(s);
    }
    Ok(out)
}

/// A snappy block of literals only: valid snappy, not compressed (for clients and tests).
pub fn snappy_frame(data: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    let mut n = data.len() as u64;
    loop {
        let b = (n & 0x7f) as u8;
        n >>= 7;
        if n == 0 {
            out.push(b);
            break;
        }
        out.push(b | 0x80);
    }
    for chunk in data.chunks(65_536) {
        let len = chunk.len() - 1;
        if len < 60 {
            out.push((len as u8) << 2);
        } else {
            out.push(62 << 2); // 3 length bytes
            out.extend_from_slice(&(len as u32).to_le_bytes()[..3]);
        }
        out.extend_from_slice(chunk);
    }
    out
}

pub(crate) fn pb_varint(out: &mut Vec<u8>, mut v: u64) {
    loop {
        let b = (v & 0x7f) as u8;
        v >>= 7;
        if v == 0 {
            out.push(b);
            return;
        }
        out.push(b | 0x80);
    }
}

pub(crate) fn pb_bytes(out: &mut Vec<u8>, field: u64, b: &[u8]) {
    pb_varint(out, field << 3 | 2);
    pb_varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

fn pb_sample(t: i64, v: f64) -> Vec<u8> {
    let mut s = Vec::new();
    pb_varint(&mut s, 1 << 3 | 1);
    s.extend_from_slice(&v.to_bits().to_le_bytes());
    pb_varint(&mut s, 2 << 3);
    pb_varint(&mut s, t as u64);
    s
}

/// Encodes a remote write 1.0 request (protobuf, before snappy).
pub fn encode_v1(series: &[Series]) -> Vec<u8> {
    let mut out = Vec::new();
    for s in series {
        encode_series(&mut out, 1, s);
    }
    out
}

/// A remote read query: time range (ms, inclusive) and matchers as (type, name, value) with
/// type 0 `=`, 1 `!=`, 2 `=~`, 3 `!~`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReadQuery {
    /// Start, ms.
    pub start: i64,
    /// End, ms.
    pub end: i64,
    /// Matchers.
    pub matchers: Vec<(u8, String, String)>,
}

/// Decodes a remote read `ReadRequest`: its queries and accepted response types
/// (0 samples, 1 streamed chunks).
pub fn decode_read_request(b: &[u8]) -> Result<(Vec<ReadQuery>, Vec<u64>), String> {
    let (mut queries, mut accepted) = (Vec::new(), Vec::new());
    for f in fields(b) {
        match f? {
            (1, Field::Bytes(q)) => {
                let mut rq = ReadQuery {
                    start: 0,
                    end: 0,
                    matchers: Vec::new(),
                };
                for f in fields(q) {
                    match f? {
                        (1, Field::Varint(v)) => rq.start = v as i64,
                        (2, Field::Varint(v)) => rq.end = v as i64,
                        (3, Field::Bytes(m)) => {
                            let (mut t, mut n, mut v) = (0u8, String::new(), String::new());
                            for f in fields(m) {
                                match f? {
                                    (1, Field::Varint(x)) => {
                                        t = u8::try_from(x)
                                            .ok()
                                            .filter(|t| *t <= 3)
                                            .ok_or("remote read: bad matcher type")?
                                    }
                                    (2, Field::Bytes(x)) => n = utf8(x)?,
                                    (3, Field::Bytes(x)) => v = utf8(x)?,
                                    _ => {}
                                }
                            }
                            rq.matchers.push((t, n, v));
                        }
                        _ => {}
                    }
                }
                queries.push(rq);
            }
            (2, Field::Varint(t)) => accepted.push(t),
            (2, Field::Bytes(packed)) => {
                let mut i = 0;
                while i < packed.len() {
                    let (v, j) = varint(packed, i).ok_or("protobuf: bad packed varint")?;
                    accepted.push(v);
                    i = j;
                }
            }
            _ => {}
        }
    }
    Ok((queries, accepted))
}

fn encode_series(out: &mut Vec<u8>, field: u64, s: &Series) {
    let mut ts = Vec::new();
    for (k, v) in &s.labels {
        let mut l = Vec::new();
        pb_bytes(&mut l, 1, k.as_bytes());
        pb_bytes(&mut l, 2, v.as_bytes());
        pb_bytes(&mut ts, 1, &l);
    }
    for &(t, v) in &s.samples {
        pb_bytes(&mut ts, 2, &pb_sample(t, v));
    }
    pb_bytes(out, field, &ts);
}

/// Encodes a remote read `ReadResponse` (sample format): one result per query.
pub fn encode_read_response(results: &[Vec<Series>]) -> Vec<u8> {
    let mut out = Vec::new();
    for r in results {
        let mut qr = Vec::new();
        for s in r {
            encode_series(&mut qr, 1, s);
        }
        pb_bytes(&mut out, 1, &qr);
    }
    out
}

/// Encodes a remote read `ReadRequest` (for clients and tests).
pub fn encode_read_request(queries: &[ReadQuery]) -> Vec<u8> {
    let mut out = Vec::new();
    for q in queries {
        let mut b = Vec::new();
        pb_varint(&mut b, 1 << 3);
        pb_varint(&mut b, q.start as u64);
        pb_varint(&mut b, 2 << 3);
        pb_varint(&mut b, q.end as u64);
        for (t, n, v) in &q.matchers {
            let mut m = Vec::new();
            pb_varint(&mut m, 1 << 3);
            pb_varint(&mut m, u64::from(*t));
            pb_bytes(&mut m, 2, n.as_bytes());
            pb_bytes(&mut m, 3, v.as_bytes());
            pb_bytes(&mut b, 3, &m);
        }
        pb_bytes(&mut out, 1, &b);
    }
    pb_varint(&mut out, 2 << 3);
    pb_varint(&mut out, 0); // samples
    out
}

/// Decodes a `ReadResponse` (for clients and tests): per query, its series.
pub fn decode_read_response(b: &[u8]) -> Result<Vec<Vec<Series>>, String> {
    let mut out = Vec::new();
    for f in fields(b) {
        if let (1, Field::Bytes(qr)) = f? {
            // A QueryResult has the layout of a WriteRequest.
            out.push(decode_v1(qr)?);
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn snappy() {
        // "abcd" then a copy of 8 from offset 4 (tag kind 1: len 8 = 4 + 4) = "abcdabcdabcd".
        let mut v = vec![12, 3 << 2];
        v.extend_from_slice(b"abcd");
        v.extend_from_slice(&[1 | (4 << 2), 4]);
        assert_eq!(snappy_decode(&v, 100).unwrap(), b"abcdabcdabcd");
        // Kind 2 copy (2-byte offset), overlapping: "ab" then copy len 6 offset 2.
        let v = [8, 1 << 2, b'a', b'b', 2 | (5 << 2), 2, 0];
        assert_eq!(snappy_decode(&v, 100).unwrap(), b"abababab");
        let big: Vec<u8> = (0..200_000u32).map(|i| (i % 251) as u8).collect();
        assert_eq!(snappy_decode(&snappy_frame(&big), 1 << 20).unwrap(), big);
        for bad in [
            &[5u8, 0, b'a'][..],
            &[4, 1 | (4 << 2), 9],
            &[2, 4, b'a'],
            &[200],
        ] {
            assert!(snappy_decode(bad, 100).is_err(), "{bad:?}");
        }
        assert!(snappy_decode(&snappy_frame(&big), 1000).is_err(), "limit");
    }

    #[test]
    fn v1_and_v2() {
        let s = vec![Series {
            labels: vec![("__name__".into(), "up".into()), ("job".into(), "x".into())],
            samples: vec![(1000, 1.0), (-5, f64::from_bits(0x7ff0_0000_0000_0002))],
        }];
        let got = decode_v1(&encode_v1(&s)).unwrap();
        assert_eq!(got[0].labels, s[0].labels);
        assert_eq!(got[0].samples[0], (1000, 1.0));
        assert_eq!(got[0].samples[1].0, -5);
        assert_eq!(got[0].samples[1].1.to_bits(), 0x7ff0_0000_0000_0002);
        // v2: symbols ["", "__name__", "up", "job", "x"], refs [1,2,3,4] packed.
        let mut req = Vec::new();
        for sym in ["", "__name__", "up", "job", "x"] {
            pb_bytes(&mut req, 4, sym.as_bytes());
        }
        let mut ts = Vec::new();
        let mut packed = Vec::new();
        for r in [1, 2, 3, 4] {
            pb_varint(&mut packed, r);
        }
        pb_bytes(&mut ts, 1, &packed);
        pb_bytes(&mut ts, 2, &pb_sample(7, 2.5));
        pb_bytes(&mut req, 5, &ts);
        let got = decode_v2(&req).unwrap();
        assert_eq!(got[0].labels, s[0].labels);
        assert_eq!(got[0].samples, [(7, 2.5)]);
        // A reference past the symbols.
        let mut bad = Vec::new();
        pb_bytes(&mut bad, 4, b"a");
        let mut ts = Vec::new();
        pb_bytes(&mut ts, 1, &[0, 9]);
        pb_bytes(&mut bad, 5, &ts);
        assert!(decode_v2(&bad).is_err());
        assert!(decode_v1(&[0x0a, 0x05, 1]).is_err());
    }
}
