//! WAL records, write batches, and the little-endian byte helpers shared with the catalog.
//!
//! ```text
//! record:       lsn u64, kind u8, body
//! kind 1 table: TableDef (see catalog)
//! kind 2 series: SeriesDef (see catalog)
//! kind 3 write: n_rows u32, rows: series u64, ts i64, n_values u16, values
//! value:        tag u8: 0 null | 1 f64 (8) | 2 i64 (8) | 3 bool (u8) | 4 str (len u32, UTF-8)
//! ```

use crate::catalog::{SeriesDef, TableDef};
use crate::{Error, Result, SeriesId, Value};

pub(crate) fn put_u16(out: &mut Vec<u8>, v: u16) {
    out.extend_from_slice(&v.to_le_bytes());
}
pub(crate) fn put_u32(out: &mut Vec<u8>, v: u32) {
    out.extend_from_slice(&v.to_le_bytes());
}
pub(crate) fn put_u64(out: &mut Vec<u8>, v: u64) {
    out.extend_from_slice(&v.to_le_bytes());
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
        let b = self.take(n)?;
        String::from_utf8(b.to_vec()).map_err(|_| Error::Corrupt("string is not UTF-8".into()))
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
}

const KIND_TABLE: u8 = 1;
const KIND_SERIES: u8 = 2;
const KIND_WRITE: u8 = 3;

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

pub(crate) fn encode_write(out: &mut Vec<u8>, lsn: u64, b: &Batch) {
    header(out, lsn, KIND_WRITE);
    put_u32(out, b.len() as u32);
    for (series, ts, values) in b.rows() {
        put_u64(out, series);
        put_u64(out, ts as u64);
        put_u16(out, values.len() as u16);
        for v in values {
            match v {
                None => out.push(0),
                Some(Value::F64(x)) => {
                    out.push(1);
                    put_u64(out, x.to_bits());
                }
                Some(Value::I64(x)) => {
                    out.push(2);
                    put_u64(out, *x as u64);
                }
                Some(Value::Bool(x)) => {
                    out.push(3);
                    out.push(u8::from(*x));
                }
                Some(Value::Str(s)) => {
                    out.push(4);
                    put_str(out, s);
                }
            }
        }
    }
}

pub(crate) fn decode(bytes: &[u8]) -> Result<(u64, Record)> {
    let mut r = Reader::new(bytes);
    let lsn = r.u64()?;
    let rec = match r.u8()? {
        KIND_TABLE => Record::CreateTable(TableDef::decode(&mut r)?),
        KIND_SERIES => Record::CreateSeries(SeriesDef::decode(&mut r)?),
        KIND_WRITE => {
            let n = r.u32()? as usize;
            let mut b = Batch::new();
            b.rows.reserve(n.min(r.remaining() / 18));
            for _ in 0..n {
                let series = r.u64()?;
                let ts = r.u64()? as i64;
                let k = r.u16()?;
                let mut vals = Vec::with_capacity(usize::from(k).min(r.remaining()));
                for _ in 0..k {
                    vals.push(match r.u8()? {
                        0 => None,
                        1 => Some(Value::F64(f64::from_bits(r.u64()?))),
                        2 => Some(Value::I64(r.u64()? as i64)),
                        3 => Some(Value::Bool(match r.u8()? {
                            0 => false,
                            1 => true,
                            _ => return Err(Error::Corrupt("bad bool".into())),
                        })),
                        4 => Some(Value::Str(r.str()?)),
                        _ => return Err(Error::Corrupt("bad value tag".into())),
                    });
                }
                b.push_iter(series, ts, vals);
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
