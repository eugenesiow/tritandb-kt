//! WAL records, write batches, and the little-endian byte helpers shared with the catalog.
//!
//! ```text
//! record:       lsn u64, kind u8, body
//! kind 1 table: TableDef (see catalog)
//! kind 2 series: SeriesDef (see catalog)
//! kind 3 write: n_rows var, rows: series Δ zvar, ts Δ zvar, n_values var, values
//! value:        tag u8, then by tag:
//!               0 null | 1 f64 (8 bytes) | 2 i64 (zvar) | 3 false | 4 true
//!               5 str (len var, UTF-8) | 16 + e: f64 = d / 10^e, d zvar, e in 0..=10
//!               6 histogram: scale zvar, count var, zero_count var, then sum, min, max and
//!                 zero_threshold (8 bytes each), then positive and negative buckets, each
//!                 offset zvar, length var, counts var
//! ```
//!
//! `var` is unsigned LEB128; `zvar` is a zigzag LEB128 signed integer. Series and timestamp are
//! deltas from the previous row of the record (the first from 0), so interleaved series cost a
//! byte or two each. A float that is a short decimal (most sensor readings) is stored as its
//! digits, only when `d / 10^e` gives back exactly the same bits; anything else is stored raw.
//! A row of 6 such floats takes about 24 bytes instead of 72.

use crate::catalog::{FieldDef, SeriesDef, TableDef};
use crate::{Buckets, Error, Histogram, Result, SeriesId, TableId, Value};

pub(crate) fn put_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}
pub(crate) fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
pub(crate) fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
}
/// Unsigned LEB128.
pub(crate) fn put_var(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}
/// Zigzag LEB128.
pub(crate) fn put_zvar(out: &mut Vec<u8>, v: i64) {
    put_var(out, ((v << 1) ^ (v >> 63)) as u64);
}
pub(crate) fn put_str(out: &mut Vec<u8>, s: &str) {
    put_u32(out, s.len() as u32);
    out.extend_from_slice(s.as_bytes());
}

/// Bounds-checked little-endian reader; every read is checked and cannot panic.
pub(crate) struct Reader<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    pub(crate) fn new(data: &'a [u8]) -> Self {
        Reader { data, pos: 0 }
    }
    pub(crate) fn is_empty(&self) -> bool {
        self.pos == self.data.len()
    }
    pub(crate) fn remaining(&self) -> usize {
        self.data.len() - self.pos
    }
    pub(crate) fn take(&mut self, n: usize) -> Result<&'a [u8]> {
        let s = self
            .pos
            .checked_add(n)
            .and_then(|end| self.data.get(self.pos..end))
            .ok_or_else(|| Error::Corrupt("truncated record".into()))?;
        self.pos += n;
        Ok(s)
    }
    fn array<const N: usize>(&mut self) -> Result<[u8; N]> {
        let mut a = [0u8; N];
        a.copy_from_slice(self.take(N)?);
        Ok(a)
    }
    pub(crate) fn u8(&mut self) -> Result<u8> {
        Ok(self.take(1)?[0])
    }
    pub(crate) fn u16(&mut self) -> Result<u16> {
        Ok(u16::from_le_bytes(self.array()?))
    }
    pub(crate) fn u32(&mut self) -> Result<u32> {
        Ok(u32::from_le_bytes(self.array()?))
    }
    pub(crate) fn u64(&mut self) -> Result<u64> {
        Ok(u64::from_le_bytes(self.array()?))
    }
    pub(crate) fn str(&mut self) -> Result<String> {
        let n = self.u32()? as usize;
        self.utf8(n)
    }
    fn utf8(&mut self, n: usize) -> Result<String> {
        let b = self.take(n)?;
        String::from_utf8(b.to_vec()).map_err(|_| Error::Corrupt("string is not UTF-8".into()))
    }
    /// Unsigned LEB128 of at most 10 bytes, rejecting bits beyond 64 (no silent wrap).
    pub(crate) fn var(&mut self) -> Result<u64> {
        let mut v = 0u64;
        for shift in (0..64).step_by(7) {
            let b = self.u8()?;
            if shift == 63 && b > 1 {
                break;
            }
            v |= u64::from(b & 0x7F) << shift;
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(Error::Corrupt("varint too long".into()))
    }
    pub(crate) fn zvar(&mut self) -> Result<i64> {
        let v = self.var()?;
        Ok((v >> 1) as i64 ^ -((v & 1) as i64))
    }
}

/// A batch of points: one WAL record, applied atomically.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Batch {
    rows: Vec<(SeriesId, i64, u32, u32)>,
    values: Vec<Option<Value>>,
}

impl Batch {
    /// An empty batch.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds a point: `values` holds one entry per field of the series' table, in field order
    /// (`None` = null).
    pub fn push(&mut self, series: SeriesId, ts: i64, values: &[Option<Value>]) -> &mut Self {
        self.push_iter(series, ts, values.iter().cloned())
    }

    /// Like [`push`](Self::push), taking the values by value.
    pub fn push_iter(
        &mut self,
        series: SeriesId,
        ts: i64,
        values: impl IntoIterator<Item = Option<Value>>,
    ) -> &mut Self {
        let start = self.values.len();
        self.values.extend(values);
        let n = (self.values.len() - start) as u32;
        self.rows.push((series, ts, start as u32, n));
        self
    }

    /// Number of points.
    pub fn len(&self) -> usize {
        self.rows.len()
    }

    /// True if the batch has no points.
    pub fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }

    /// Removes every point, keeping the allocations.
    pub fn clear(&mut self) {
        self.rows.clear();
        self.values.clear();
    }

    /// The points: `(series, timestamp, values)`.
    pub fn rows(&self) -> impl Iterator<Item = (SeriesId, i64, &[Option<Value>])> + '_ {
        self.rows
            .iter()
            .map(|&(s, ts, start, n)| (s, ts, &self.values[start as usize..(start + n) as usize]))
    }
}

/// A decoded WAL record.
#[derive(Debug)]
pub(crate) enum Record {
    CreateTable(TableDef),
    CreateSeries(SeriesDef),
    Write(Batch),
    /// Fields appended to a table.
    AddFields(TableId, Vec<FieldDef>),
}

const KIND_TABLE: u8 = 1;
const KIND_SERIES: u8 = 2;
const KIND_WRITE: u8 = 3;
const KIND_FIELDS: u8 = 4;

fn header(out: &mut Vec<u8>, lsn: u64, kind: u8) {
    out.clear();
    put_u64(out, lsn);
    out.push(kind);
}

pub(crate) fn encode_table(out: &mut Vec<u8>, lsn: u64, t: &TableDef) {
    header(out, lsn, KIND_TABLE);
    t.encode(out);
}

pub(crate) fn encode_series(out: &mut Vec<u8>, lsn: u64, s: &SeriesDef) {
    header(out, lsn, KIND_SERIES);
    s.encode(out);
}

/// `table u32, n u16, fields: name str, type u8` (the field list of [`TableDef`]).
pub(crate) fn encode_fields(out: &mut Vec<u8>, lsn: u64, table: TableId, fields: &[FieldDef]) {
    header(out, lsn, KIND_FIELDS);
    put_u32(out, table);
    TableDef {
        name: String::new(),
        fields: fields.to_vec(),
    }
    .encode_fields(out);
}

const TAG_NULL: u8 = 0;
const TAG_F64: u8 = 1;
const TAG_I64: u8 = 2;
const TAG_FALSE: u8 = 3;
const TAG_TRUE: u8 = 4;
const TAG_STR: u8 = 5;
const TAG_HISTOGRAM: u8 = 6;
const TAG_DECIMAL: u8 = 16;
const MAX_DECIMALS: usize = 10;
const TAG_DECIMAL_MAX: u8 = TAG_DECIMAL + MAX_DECIMALS as u8;
const POW10: [f64; MAX_DECIMALS + 1] = [1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10];

/// `(d, e)` with `d as f64 / 10^e` bit-identical to `x`, for the smallest such `e`, if any.
fn decimal(x: f64) -> Option<(i64, usize)> {
    const EXACT: f64 = 9_007_199_254_740_992.0; // 2^53: every integer below is a float
    (0..=MAX_DECIMALS).find_map(|e| {
        let d = (x * POW10[e]).round();
        // Checked through the integer, as decoded: -0.0 must not come back as +0.0.
        let d = (d.abs() < EXACT).then_some(d as i64)?;
        ((d as f64 / POW10[e]).to_bits() == x.to_bits()).then_some((d, e))
    })
}

pub(crate) fn encode_write(out: &mut Vec<u8>, lsn: u64, b: &Batch) {
    header(out, lsn, KIND_WRITE);
    put_var(out, b.len() as u64);
    let (mut prev_series, mut prev_ts) = (0u64, 0i64);
    for (series, ts, values) in b.rows() {
        put_zvar(out, series.wrapping_sub(prev_series) as i64);
        put_zvar(out, ts.wrapping_sub(prev_ts));
        (prev_series, prev_ts) = (series, ts);
        put_var(out, values.len() as u64);
        for v in values {
            match v {
                None => out.push(TAG_NULL),
                Some(Value::F64(x)) => match decimal(*x) {
                    Some((d, e)) => {
                        out.push(TAG_DECIMAL + e as u8);
                        put_zvar(out, d);
                    }
                    None => {
                        out.push(TAG_F64);
                        put_u64(out, x.to_bits());
                    }
                },
                Some(Value::I64(x)) => {
                    out.push(TAG_I64);
                    put_zvar(out, *x);
                }
                Some(Value::Bool(x)) => out.push(if *x { TAG_TRUE } else { TAG_FALSE }),
                Some(Value::Str(s)) => {
                    out.push(TAG_STR);
                    put_var(out, s.len() as u64);
                    out.extend_from_slice(s.as_bytes());
                }
                Some(Value::Histogram(h)) => {
                    out.push(TAG_HISTOGRAM);
                    put_zvar(out, i64::from(h.scale));
                    put_var(out, h.count);
                    put_var(out, h.zero_count);
                    for x in [h.sum, h.min, h.max, h.zero_threshold] {
                        put_u64(out, x.to_bits());
                    }
                    for b in [&h.positive, &h.negative] {
                        put_zvar(out, i64::from(b.offset));
                        put_var(out, b.counts.len() as u64);
                        for &c in &b.counts {
                            put_var(out, c);
                        }
                    }
                }
            }
        }
    }
}

fn decode_value(r: &mut Reader<'_>) -> Result<Option<Value>> {
    Ok(Some(match r.u8()? {
        TAG_NULL => return Ok(None),
        TAG_F64 => Value::F64(f64::from_bits(r.u64()?)),
        TAG_I64 => Value::I64(r.zvar()?),
        TAG_FALSE => Value::Bool(false),
        TAG_TRUE => Value::Bool(true),
        TAG_STR => {
            let n = usize::try_from(r.var()?).unwrap_or(usize::MAX);
            Value::Str(r.utf8(n)?)
        }
        TAG_HISTOGRAM => Value::Histogram(Box::new(decode_histogram(r)?)),
        t @ TAG_DECIMAL..=TAG_DECIMAL_MAX => {
            Value::F64(r.zvar()? as f64 / POW10[usize::from(t - TAG_DECIMAL)])
        }
        _ => return Err(Error::Corrupt("bad value tag".into())),
    }))
}

fn decode_histogram(r: &mut Reader<'_>) -> Result<Histogram> {
    let bad = |why: &str| Error::Corrupt(format!("histogram: {why}"));
    let scale = i8::try_from(r.zvar()?).map_err(|_| bad("scale"))?;
    let (count, zero_count) = (r.var()?, r.var()?);
    let mut f = || r.u64().map(f64::from_bits);
    let (sum, min, max, zero_threshold) = (f()?, f()?, f()?, f()?);
    let mut side = || -> Result<Buckets> {
        let offset = i32::try_from(r.zvar()?).map_err(|_| bad("offset"))?;
        let n = usize::try_from(r.var()?).unwrap_or(usize::MAX);
        // Every count takes at least a byte: a length beyond the record is corrupt.
        if n > r.remaining() {
            return Err(bad("bucket count"));
        }
        let counts = (0..n).map(|_| r.var()).collect::<Result<_>>()?;
        Ok(Buckets { offset, counts })
    };
    let (positive, negative) = (side()?, side()?);
    let h = Histogram {
        scale,
        count,
        sum,
        min,
        max,
        zero_threshold,
        zero_count,
        positive,
        negative,
    };
    h.validate().map_err(Error::Corrupt)?;
    Ok(h)
}

pub(crate) fn decode(bytes: &[u8]) -> Result<(u64, Record)> {
    let mut r = Reader::new(bytes);
    let lsn = r.u64()?;
    let rec = match r.u8()? {
        KIND_TABLE => Record::CreateTable(TableDef::decode(&mut r)?),
        KIND_SERIES => Record::CreateSeries(SeriesDef::decode(&mut r)?),
        KIND_FIELDS => {
            let table = r.u32()?;
            Record::AddFields(table, TableDef::decode_fields(&mut r)?)
        }
        KIND_WRITE => {
            let n = usize::try_from(r.var()?).unwrap_or(usize::MAX);
            let mut b = Batch::new();
            // A row takes at least 3 bytes: never reserve more than the record could hold.
            b.rows.reserve(n.min(r.remaining() / 3));
            let (mut series, mut ts) = (0u64, 0i64);
            for _ in 0..n {
                series = series.wrapping_add(r.zvar()? as u64);
                ts = ts.wrapping_add(r.zvar()?);
                let k = usize::try_from(r.var()?).unwrap_or(usize::MAX);
                let start = b.values.len();
                b.values.reserve(k.min(r.remaining()));
                for _ in 0..k {
                    b.values.push(decode_value(&mut r)?);
                }
                b.rows.push((series, ts, start as u32, k as u32));
            }
            Record::Write(b)
        }
        _ => return Err(Error::Corrupt("unknown record kind".into())),
    };
    if !r.is_empty() {
        return Err(Error::Corrupt("trailing bytes in record".into()));
    }
    Ok((lsn, rec))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;

    fn roundtrip(b: &Batch) -> Vec<u8> {
        let mut buf = Vec::new();
        encode_write(&mut buf, 7, b);
        let Ok((7, Record::Write(got))) = decode(&buf) else {
            panic!("decode failed");
        };
        // Compare floats by bits: NaN payloads and -0.0 must survive.
        let bits = |b: &Batch| {
            b.rows()
                .map(|(s, t, v)| {
                    let v: Vec<_> = v
                        .iter()
                        .map(|v| match v {
                            Some(Value::F64(x)) => format!("f{:x}", x.to_bits()),
                            v => format!("{v:?}"),
                        })
                        .collect();
                    (s, t, v)
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(bits(&got), bits(b));
        buf
    }

    #[test]
    fn edge_values_roundtrip_exactly() {
        let floats = [
            0.0,
            -0.0,
            20.3,
            -1000.25,
            0.1 + 0.2,
            1e-10,
            1.5e300,
            f64::MIN_POSITIVE,
            f64::MAX,
            f64::INFINITY,
            f64::NEG_INFINITY,
            f64::NAN,
            f64::from_bits(0x7FF0_0000_0000_0001),
            9_007_199_254_740_993.0,
            -9_007_199_254_740_991.0,
        ];
        let mut b = Batch::new();
        for (i, &x) in floats.iter().enumerate() {
            b.push(
                u64::MAX - i as u64,
                if i % 2 == 0 { i64::MIN } else { i64::MAX },
                &[
                    Some(Value::F64(x)),
                    Some(Value::I64(if i % 2 == 0 { i64::MIN } else { i64::MAX })),
                    None,
                    Some(Value::Bool(i % 3 == 0)),
                    Some(Value::Str("é".repeat(i))),
                    Some(Value::from(Histogram {
                        scale: (i as i8) * 2 - 10,
                        count: u64::MAX >> i,
                        sum: x,
                        min: -x,
                        max: f64::NAN,
                        zero_threshold: f64::MIN_POSITIVE,
                        zero_count: i as u64,
                        positive: Buckets {
                            offset: if i % 2 == 0 { i32::MIN } else { 7 },
                            counts: (0..i as u64).map(|k| u64::MAX - k).collect(),
                        },
                        negative: Buckets {
                            offset: -(i as i32),
                            counts: vec![0; i % 3],
                        },
                    })),
                ],
            );
        }
        b.push(0, 0, &[]);
        roundtrip(&b);
        roundtrip(&Batch::new());
    }

    #[test]
    fn decimals_are_compact() {
        let mut b = Batch::new();
        for i in 0..1000u64 {
            let x = (i % 97) as f64 / 10.0 + 1000.0;
            b.push_iter(
                i % 100,
                1_700_000_000_000 + (i / 100) as i64 * 1000,
                (0..6).map(|_| Some(Value::F64(x))),
            );
        }
        let len = roundtrip(&b).len();
        assert!(len < 1000 * 30, "{} B/row", len / 1000);
    }

    #[test]
    fn damaged_records_never_panic() {
        let mut b = Batch::new();
        b.push(
            3,
            1000,
            &[Some(Value::F64(20.5)), Some(Value::Str("ab".into())), None],
        );
        b.push(
            9,
            990,
            &[
                Some(Value::F64(f64::NAN)),
                Some(Value::I64(-5)),
                Some(Value::Bool(true)),
                Some(Value::from(Histogram {
                    count: 300,
                    positive: Buckets {
                        offset: -3,
                        counts: vec![1, 200, 99],
                    },
                    ..Histogram::default()
                })),
            ],
        );
        let good = roundtrip(&b);
        for n in 0..good.len() {
            assert!(decode(&good[..n]).is_err(), "truncated at {n}");
        }
        for i in 0..good.len() {
            for x in [0x00, 0x01, 0x7F, 0x80, 0xFF] {
                let mut bad = good.clone();
                bad[i] = x;
                let _ = decode(&bad);
            }
        }
    }

    #[test]
    fn varints_reject_overflow() {
        for v in [0, 1, 127, 128, u64::MAX] {
            let mut buf = Vec::new();
            put_var(&mut buf, v);
            assert_eq!(Reader::new(&buf).var().unwrap(), v);
        }
        for v in [i64::MIN, -1, 0, 1, i64::MAX] {
            let mut buf = Vec::new();
            put_zvar(&mut buf, v);
            assert_eq!(Reader::new(&buf).zvar().unwrap(), v);
        }
        // An 11-byte varint, and a 10th byte carrying bits past 64.
        assert!(Reader::new(&[0x80; 11]).var().is_err());
        let mut over = vec![0xFF; 9];
        over.push(0x02);
        assert!(Reader::new(&over).var().is_err());
        assert!(Reader::new(&[0x80]).var().is_err());
    }
}
