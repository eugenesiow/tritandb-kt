//! An Arrow IPC stream writer (columnar format version 1.5, metadata V5, little-endian, no
//! compression, no dictionaries), with the minimal FlatBuffers builder it needs.
//!
//! A stream is a Schema message, then RecordBatch messages, then the end-of-stream marker.
//! Each message is `0xFFFFFFFF`, the metadata length (i32, the metadata padded to 8 bytes),
//! the FlatBuffers `Message`, then the body: every buffer padded to 8 bytes.

/// A column type in a stream.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArrowType {
    /// Int64.
    Int64,
    /// Float64.
    Float64,
    /// Boolean.
    Bool,
    /// Utf8.
    Utf8,
    /// Timestamp in units of `1/per_second` s, time zone UTC.
    Timestamp(i64),
}

/// One column of a record batch.
#[derive(Debug, Clone, PartialEq)]
pub enum ArrowColumn {
    /// Int64 or Timestamp values (nulls hold anything).
    I64(Vec<i64>, Vec<bool>),
    /// Float64 values.
    F64(Vec<f64>, Vec<bool>),
    /// Boolean values.
    Bool(Vec<bool>, Vec<bool>),
    /// Utf8 values.
    Str(Vec<String>, Vec<bool>),
}

impl ArrowColumn {
    /// An empty column for a type.
    pub fn new(t: ArrowType) -> ArrowColumn {
        match t {
            ArrowType::Int64 | ArrowType::Timestamp(_) => ArrowColumn::I64(Vec::new(), Vec::new()),
            ArrowType::Float64 => ArrowColumn::F64(Vec::new(), Vec::new()),
            ArrowType::Bool => ArrowColumn::Bool(Vec::new(), Vec::new()),
            ArrowType::Utf8 => ArrowColumn::Str(Vec::new(), Vec::new()),
        }
    }

    fn validity(&self) -> &[bool] {
        match self {
            ArrowColumn::I64(_, v)
            | ArrowColumn::F64(_, v)
            | ArrowColumn::Bool(_, v)
            | ArrowColumn::Str(_, v) => v,
        }
    }

    /// Rows.
    pub fn len(&self) -> usize {
        self.validity().len()
    }

    /// True if empty.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Removes every row (keeps capacity).
    pub fn clear(&mut self) {
        match self {
            ArrowColumn::I64(d, v) => {
                d.clear();
                v.clear();
            }
            ArrowColumn::F64(d, v) => {
                d.clear();
                v.clear();
            }
            ArrowColumn::Bool(d, v) => {
                d.clear();
                v.clear();
            }
            ArrowColumn::Str(d, v) => {
                d.clear();
                v.clear();
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// FlatBuffers, built back to front. Positions are offsets from the end of the buffer, which is
// padded to 8 bytes when finished, so alignment from the end is alignment in the buffer.

struct Fb {
    buf: Vec<u8>,
    fields: Vec<(usize, usize)>, // (field id, position)
    table_start: usize,
}

impl Fb {
    fn new() -> Fb {
        Fb {
            buf: Vec::new(),
            fields: Vec::new(),
            table_start: 0,
        }
    }

    fn len(&self) -> usize {
        self.buf.len()
    }

    fn prepend(&mut self, b: &[u8]) {
        self.buf.splice(0..0, b.iter().copied());
    }

    /// Pads so that `size` more bytes end aligned to `align`.
    fn align(&mut self, size: usize, align: usize) {
        let pad = (align - (self.len() + size) % align) % align;
        self.prepend(&vec![0; pad]);
    }

    fn uoffset(&mut self, target: usize) -> usize {
        self.align(4, 4);
        let v = (self.len() + 4 - target) as u32;
        self.prepend(&v.to_le_bytes());
        self.len()
    }

    fn string(&mut self, s: &str) -> usize {
        self.align(s.len() + 1, 4);
        self.prepend(&[0]);
        self.prepend(s.as_bytes());
        self.prepend(&(s.len() as u32).to_le_bytes());
        self.len()
    }

    fn vec_offsets(&mut self, items: &[usize]) -> usize {
        self.align(4 * items.len(), 4);
        for &t in items.iter().rev() {
            let v = (self.len() + 4 - t) as u32;
            self.prepend(&v.to_le_bytes());
        }
        self.prepend(&(items.len() as u32).to_le_bytes());
        self.len()
    }

    /// A vector of 16-byte structs of two i64s.
    fn vec_pairs(&mut self, items: &[(i64, i64)]) -> usize {
        self.align(16 * items.len(), 8);
        for &(a, b) in items.iter().rev() {
            self.prepend(&b.to_le_bytes());
            self.prepend(&a.to_le_bytes());
        }
        self.prepend(&(items.len() as u32).to_le_bytes());
        self.len()
    }

    fn start(&mut self) {
        self.fields.clear();
        self.table_start = self.len();
    }

    fn scalar(&mut self, id: usize, b: &[u8]) {
        self.align(b.len(), b.len());
        self.prepend(b);
        self.fields.push((id, self.len()));
    }

    fn offset(&mut self, id: usize, target: usize) {
        let pos = self.uoffset(target);
        self.fields.push((id, pos));
    }

    fn end(&mut self) -> usize {
        self.align(4, 4);
        self.prepend(&[0; 4]);
        let table = self.len();
        let n = self.fields.iter().map(|&(id, _)| id + 1).max().unwrap_or(0);
        let mut vt = vec![0u16; 2 + n];
        vt[0] = (4 + 2 * n) as u16;
        vt[1] = (table - self.table_start) as u16;
        for &(id, pos) in &self.fields {
            vt[2 + id] = (table - pos) as u16;
        }
        let bytes: Vec<u8> = vt.iter().flat_map(|v| v.to_le_bytes()).collect();
        self.prepend(&bytes);
        let vtable = self.len();
        let at = self.buf.len() - table;
        self.buf[at..at + 4].copy_from_slice(&((vtable - table) as i32).to_le_bytes());
        table
    }

    fn finish(mut self, root: usize) -> Vec<u8> {
        self.align(4, 8);
        self.uoffset(root);
        self.buf
    }
}

// Message.fbs / Schema.fbs constants.
const V5: i16 = 4;
const HEADER_SCHEMA: u8 = 1;
const HEADER_RECORD_BATCH: u8 = 3;
const TYPE_INT: u8 = 2;
const TYPE_FLOAT: u8 = 3;
const TYPE_UTF8: u8 = 5;
const TYPE_BOOL: u8 = 6;
const TYPE_TIMESTAMP: u8 = 10;

fn message(fb: &mut Fb, header_type: u8, header: usize, body_len: i64) -> usize {
    fb.start();
    fb.scalar(3, &body_len.to_le_bytes());
    fb.offset(2, header);
    fb.scalar(0, &V5.to_le_bytes());
    fb.scalar(1, &[header_type]);
    fb.end()
}

/// Frames a message: continuation, length, metadata (padded to 8), body.
fn frame(meta: Vec<u8>, body: &[u8], out: &mut Vec<u8>) {
    let padded = meta.len().div_ceil(8) * 8;
    out.extend_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
    out.extend_from_slice(&(padded as i32).to_le_bytes());
    out.extend_from_slice(&meta);
    out.resize(out.len() + padded - meta.len(), 0);
    out.extend_from_slice(body);
}

/// The Schema message.
pub fn schema_message(fields: &[(String, ArrowType, bool)], out: &mut Vec<u8>) {
    let mut fb = Fb::new();
    let mut offs = Vec::new();
    for (name, ty, nullable) in fields {
        let name = fb.string(name);
        let tz = match ty {
            ArrowType::Timestamp(_) => Some(fb.string("UTC")),
            _ => None,
        };
        // The type table.
        fb.start();
        let type_id = match ty {
            ArrowType::Int64 => {
                fb.scalar(0, &64i32.to_le_bytes());
                fb.scalar(1, &[1]);
                TYPE_INT
            }
            ArrowType::Float64 => {
                fb.scalar(0, &2i16.to_le_bytes()); // DOUBLE
                TYPE_FLOAT
            }
            ArrowType::Bool => TYPE_BOOL,
            ArrowType::Utf8 => TYPE_UTF8,
            ArrowType::Timestamp(per_second) => {
                if let Some(tz) = tz {
                    fb.offset(1, tz);
                }
                let unit: i16 = match per_second {
                    1 => 0,
                    1_000 => 1,
                    1_000_000 => 2,
                    _ => 3,
                };
                fb.scalar(0, &unit.to_le_bytes());
                TYPE_TIMESTAMP
            }
        };
        let type_table = fb.end();
        let children = fb.vec_offsets(&[]); // required by readers, even when empty
        fb.start();
        fb.offset(0, name);
        fb.offset(3, type_table);
        fb.offset(5, children);
        fb.scalar(1, &[u8::from(*nullable)]);
        fb.scalar(2, &[type_id]);
        offs.push(fb.end());
    }
    let fields_vec = fb.vec_offsets(&offs);
    fb.start();
    fb.offset(1, fields_vec);
    fb.scalar(0, &0i16.to_le_bytes()); // little-endian
    let schema = fb.end();
    let msg = message(&mut fb, HEADER_SCHEMA, schema, 0);
    frame(fb.finish(msg), &[], out);
}

fn bitmap(bits: impl Iterator<Item = bool>, n: usize) -> Vec<u8> {
    let mut out = vec![0u8; n.div_ceil(8)];
    for (i, b) in bits.enumerate() {
        if b {
            out[i / 8] |= 1 << (i % 8);
        }
    }
    out
}

/// A RecordBatch message; every column has the same number of rows.
pub fn batch_message(columns: &[ArrowColumn], out: &mut Vec<u8>) {
    let rows = columns.first().map_or(0, ArrowColumn::len);
    let mut body: Vec<u8> = Vec::new();
    let mut buffers: Vec<(i64, i64)> = Vec::new();
    let mut nodes: Vec<(i64, i64)> = Vec::new();
    let mut push = |body: &mut Vec<u8>, bytes: &[u8]| {
        let at = body.len();
        body.extend_from_slice(bytes);
        body.resize(body.len().div_ceil(8) * 8, 0);
        buffers.push((at as i64, bytes.len() as i64));
    };
    for c in columns {
        let valid = c.validity();
        let nulls = valid.iter().filter(|&&v| !v).count();
        nodes.push((rows as i64, nulls as i64));
        if nulls == 0 {
            push(&mut body, &[]);
        } else {
            push(&mut body, &bitmap(valid.iter().copied(), rows));
        }
        match c {
            ArrowColumn::I64(d, _) => {
                let b: Vec<u8> = d.iter().flat_map(|x| x.to_le_bytes()).collect();
                push(&mut body, &b);
            }
            ArrowColumn::F64(d, _) => {
                let b: Vec<u8> = d.iter().flat_map(|x| x.to_le_bytes()).collect();
                push(&mut body, &b);
            }
            ArrowColumn::Bool(d, _) => push(&mut body, &bitmap(d.iter().copied(), rows)),
            ArrowColumn::Str(d, _) => {
                let mut offsets = Vec::with_capacity(4 * (rows + 1));
                let mut data = Vec::new();
                offsets.extend_from_slice(&0i32.to_le_bytes());
                for s in d {
                    data.extend_from_slice(s.as_bytes());
                    offsets.extend_from_slice(&(data.len() as i32).to_le_bytes());
                }
                push(&mut body, &offsets);
                push(&mut body, &data);
            }
        }
    }
    let mut fb = Fb::new();
    let buffers_vec = fb.vec_pairs(&buffers);
    let nodes_vec = fb.vec_pairs(&nodes);
    fb.start();
    fb.scalar(0, &(rows as i64).to_le_bytes());
    fb.offset(1, nodes_vec);
    fb.offset(2, buffers_vec);
    let rb = fb.end();
    let msg = message(&mut fb, HEADER_RECORD_BATCH, rb, body.len() as i64);
    frame(fb.finish(msg), &body, out);
}

/// The end-of-stream marker.
pub fn end_of_stream(out: &mut Vec<u8>) {
    out.extend_from_slice(&0xFFFF_FFFFu32.to_le_bytes());
    out.extend_from_slice(&0u32.to_le_bytes());
}

/// A minimal reader of the streams above, for tests: (schema, batches).
pub mod read {
    use super::{ArrowColumn, ArrowType};

    fn u32_at(b: &[u8], at: usize) -> Option<u32> {
        Some(u32::from_le_bytes(b.get(at..at + 4)?.try_into().ok()?))
    }

    fn i64_at(b: &[u8], at: usize) -> Option<i64> {
        Some(i64::from_le_bytes(b.get(at..at + 8)?.try_into().ok()?))
    }

    /// A FlatBuffers table.
    #[derive(Clone, Copy)]
    struct T<'a> {
        b: &'a [u8],
        pos: usize,
    }

    impl<'a> T<'a> {
        fn root(b: &'a [u8]) -> Option<T<'a>> {
            Some(T {
                b,
                pos: u32_at(b, 0)? as usize,
            })
        }

        fn field(&self, id: usize) -> Option<usize> {
            let vt = (self.pos as i64 - i64::from(u32_at(self.b, self.pos)? as i32)) as usize;
            let vt_len = u16::from_le_bytes(self.b.get(vt..vt + 2)?.try_into().ok()?) as usize;
            if 4 + 2 * id >= vt_len {
                return None;
            }
            let o = u16::from_le_bytes(
                self.b
                    .get(vt + 4 + 2 * id..vt + 6 + 2 * id)?
                    .try_into()
                    .ok()?,
            );
            (o != 0).then_some(self.pos + o as usize)
        }

        fn u8(&self, id: usize) -> u8 {
            self.field(id)
                .and_then(|p| self.b.get(p).copied())
                .unwrap_or(0)
        }

        fn i16(&self, id: usize) -> i16 {
            self.field(id)
                .and_then(|p| Some(i16::from_le_bytes(self.b.get(p..p + 2)?.try_into().ok()?)))
                .unwrap_or(0)
        }

        fn i64(&self, id: usize) -> i64 {
            self.field(id).and_then(|p| i64_at(self.b, p)).unwrap_or(0)
        }

        fn deref(&self, id: usize) -> Option<usize> {
            let p = self.field(id)?;
            Some(p + u32_at(self.b, p)? as usize)
        }

        fn table(&self, id: usize) -> Option<T<'a>> {
            Some(T {
                b: self.b,
                pos: self.deref(id)?,
            })
        }

        fn string(&self, id: usize) -> Option<String> {
            let p = self.deref(id)?;
            let n = u32_at(self.b, p)? as usize;
            String::from_utf8(self.b.get(p + 4..p + 4 + n)?.to_vec()).ok()
        }

        fn vec_tables(&self, id: usize) -> Option<Vec<T<'a>>> {
            let p = self.deref(id)?;
            let n = u32_at(self.b, p)? as usize;
            (0..n)
                .map(|i| {
                    let e = p + 4 + 4 * i;
                    Some(T {
                        b: self.b,
                        pos: e + u32_at(self.b, e)? as usize,
                    })
                })
                .collect()
        }

        fn vec_pairs(&self, id: usize) -> Option<Vec<(i64, i64)>> {
            let p = self.deref(id)?;
            let n = u32_at(self.b, p)? as usize;
            (0..n)
                .map(|i| {
                    Some((
                        i64_at(self.b, p + 4 + 16 * i)?,
                        i64_at(self.b, p + 12 + 16 * i)?,
                    ))
                })
                .collect()
        }
    }

    /// A schema field: name, type, nullable.
    pub type Field = (String, ArrowType, bool);

    /// Decodes a stream written by this module; `None` if malformed.
    pub fn stream(mut b: &[u8]) -> Option<(Vec<Field>, Vec<Vec<ArrowColumn>>)> {
        let mut schema: Option<Vec<Field>> = None;
        let mut batches = Vec::new();
        loop {
            if u32_at(b, 0)? != 0xFFFF_FFFF {
                return None;
            }
            let len = u32_at(b, 4)? as usize;
            if len == 0 {
                return (b.len() == 8).then_some((schema?, batches));
            }
            if !len.is_multiple_of(8) {
                return None;
            }
            let meta = b.get(8..8 + len)?;
            let msg = T::root(meta)?;
            if msg.i16(0) != 4 {
                return None;
            }
            let body_len = msg.i64(3) as usize;
            let body = b.get(8 + len..8 + len + body_len)?;
            let header = msg.table(2)?;
            match msg.u8(1) {
                1 => {
                    let mut fields = Vec::new();
                    for f in header.vec_tables(1)? {
                        let name = f.string(0)?;
                        let nullable = f.u8(1) != 0;
                        f.vec_tables(5)?; // children present
                        let t = f.table(3)?;
                        let ty = match f.u8(2) {
                            2 if t.field(0).is_some() => ArrowType::Int64,
                            3 if t.i16(0) == 2 => ArrowType::Float64,
                            5 => ArrowType::Utf8,
                            6 => ArrowType::Bool,
                            10 => {
                                if t.string(1)? != "UTC" {
                                    return None;
                                }
                                ArrowType::Timestamp(match t.i16(0) {
                                    0 => 1,
                                    1 => 1_000,
                                    2 => 1_000_000,
                                    _ => 1_000_000_000,
                                })
                            }
                            _ => return None,
                        };
                        fields.push((name, ty, nullable));
                    }
                    schema = Some(fields);
                }
                3 => {
                    let fields = schema.as_ref()?;
                    let rows = header.i64(0) as usize;
                    let nodes = header.vec_pairs(1)?;
                    let bufs = header.vec_pairs(2)?;
                    let mut bi = 0;
                    let mut take = || {
                        let (o, l) = *bufs.get(bi)?;
                        bi += 1;
                        if o % 8 != 0 {
                            return None;
                        }
                        body.get(o as usize..(o + l) as usize)
                    };
                    let bit = |m: &[u8], i: usize| m[i / 8] >> (i % 8) & 1 == 1;
                    let mut cols = Vec::new();
                    for ((_, ty, _), &(n, nulls)) in fields.iter().zip(&nodes) {
                        if n as usize != rows {
                            return None;
                        }
                        let vbuf = take()?;
                        let valid: Vec<bool> = if vbuf.is_empty() {
                            if nulls != 0 {
                                return None;
                            }
                            vec![true; rows]
                        } else {
                            (0..rows).map(|i| bit(vbuf, i)).collect()
                        };
                        if valid.iter().filter(|v| !**v).count() as i64 != nulls {
                            return None;
                        }
                        cols.push(match ty {
                            ArrowType::Int64 | ArrowType::Timestamp(_) => {
                                let d = take()?;
                                ArrowColumn::I64(
                                    (0..rows).map(|i| i64_at(d, 8 * i)).collect::<Option<_>>()?,
                                    valid,
                                )
                            }
                            ArrowType::Float64 => {
                                let d = take()?;
                                let v = (0..rows)
                                    .map(|i| i64_at(d, 8 * i).map(|x| f64::from_bits(x as u64)));
                                ArrowColumn::F64(v.collect::<Option<_>>()?, valid)
                            }
                            ArrowType::Bool => {
                                let d = take()?;
                                ArrowColumn::Bool((0..rows).map(|i| bit(d, i)).collect(), valid)
                            }
                            ArrowType::Utf8 => {
                                let offs = take()?;
                                let data = take()?;
                                let o = |i: usize| u32_at(offs, 4 * i).map(|x| x as usize);
                                let v = (0..rows).map(|i| {
                                    String::from_utf8(data.get(o(i)?..o(i + 1)?)?.to_vec()).ok()
                                });
                                ArrowColumn::Str(v.collect::<Option<_>>()?, valid)
                            }
                        });
                    }
                    if bi != bufs.len() {
                        return None;
                    }
                    batches.push(cols);
                }
                _ => return None,
            }
            b = &b[8 + len + body_len..];
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::panic)]
    use super::*;

    #[test]
    fn round_trip() {
        let fields = vec![
            ("time".to_owned(), ArrowType::Timestamp(1000), false),
            ("host".to_owned(), ArrowType::Utf8, true),
            ("v".to_owned(), ArrowType::Float64, true),
            ("n".to_owned(), ArrowType::Int64, true),
            ("ok".to_owned(), ArrowType::Bool, true),
        ];
        let cols = vec![
            ArrowColumn::I64(vec![1, 2, 3], vec![true; 3]),
            ArrowColumn::Str(
                vec!["a".into(), String::new(), "ccc".into()],
                vec![true, false, true],
            ),
            ArrowColumn::F64(vec![1.5, f64::NAN, -0.0], vec![true; 3]),
            ArrowColumn::I64(vec![0, 7, 0], vec![false, true, false]),
            ArrowColumn::Bool(vec![true, false, true], vec![true, true, false]),
        ];
        let mut out = Vec::new();
        schema_message(&fields, &mut out);
        batch_message(&cols, &mut out);
        batch_message(
            &cols
                .iter()
                .map(|c| {
                    ArrowColumn::new(match c {
                        ArrowColumn::I64(..) => ArrowType::Int64,
                        ArrowColumn::F64(..) => ArrowType::Float64,
                        ArrowColumn::Bool(..) => ArrowType::Bool,
                        ArrowColumn::Str(..) => ArrowType::Utf8,
                    })
                })
                .collect::<Vec<_>>(),
            &mut out,
        );
        end_of_stream(&mut out);
        assert_eq!(out.len() % 8, 0);
        let (f, b) = read::stream(&out).unwrap();
        assert_eq!(f, fields);
        assert_eq!(b.len(), 2);
        match (&b[0][2], &cols[2]) {
            (ArrowColumn::F64(a, _), ArrowColumn::F64(e, _)) => {
                assert!(a.iter().zip(e).all(|(x, y)| x.to_bits() == y.to_bits()));
            }
            _ => panic!(),
        }
        assert_eq!(b[0][1], cols[1]);
        assert_eq!(b[0][3].validity(), cols[3].validity());
        assert_eq!(b[0][4], cols[4]);
        assert_eq!(b[1][0].len(), 0);
    }
}
