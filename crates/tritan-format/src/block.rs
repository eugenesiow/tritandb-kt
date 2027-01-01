//! Columnar block: the rows of one series over a time range.
//!
//! ```text
//! offset  size  field
//!      0     4  magic "TRBK"
//!      4     4  total_len       whole block, magic through CRC
//!      8     2  version (2; version 1 lacks the summaries' `increase` and still reads)
//!     10     2  n_cols
//!     12     4  n_rows          ≥ 1, ≤ MAX_BLOCK_ROWS
//!     16     8  series_id
//!     24     8  t_min           first timestamp
//!     32     8  t_max           last timestamp
//!     40     4  ts_len          bytes of the timestamp stream
//!     44        per column: field_id u16, type u8, flags u8 (bit 0: validity bitmap present),
//!               n_valid u32, data_len u32, then its summary (see `summary`)
//!               ── end of meta (copied verbatim into the segment index) ──
//!               timestamp stream: `tritan_codec::int` vectors of ≤ 1024 values
//!               per column: [validity bitmap, ceil(n_rows / 8) bytes, LSB-first] then the
//!               non-null values as codec vectors:
//!                 F64  → `tritan_codec::alp`
//!                 I64  → `tritan_codec::int`
//!                 Bool → `tritan_codec::int` over 0/1 (packs at 1 bit/value, 0 if constant)
//!                 Str  → dictionary (count u32, then len u32 + UTF-8 bytes each),
//!                        then `int` vectors of codes
//!                 Histogram → see `histogram` (version 2 and later)
//!   end−4     4  CRC32C of every preceding byte
//! ```
//!
//! Timestamps must be non-decreasing within a block (duplicates allowed). Null values are not
//! stored; the validity bitmap marks which rows have a value. Columns can be decoded
//! selectively ([`Block::decode_projected`]); unrequested columns are skipped without decoding.

use crate::histogram::{self, Histogram};
use crate::summary::{self, Summary};
use crate::{Cursor, FormatError, Result, crc32c};
use tritan_codec::{VECTOR_SIZE, alp, int};

/// Block magic number.
pub const MAGIC: [u8; 4] = *b"TRBK";
/// Current block format version: 2 adds `increase` to numeric summaries. Version 1 blocks
/// still read, with an unknown (NaN) increase.
pub const VERSION: u16 = 2;
/// Fixed header length in bytes.
pub const HEADER_LEN: usize = 44;
/// Upper bound on rows per block (bounds memory when decoding untrusted input).
pub const MAX_BLOCK_ROWS: u32 = 1 << 20;
/// Upper bound on the buckets of one histogram column in a block (bounds decoding memory).
pub const MAX_BLOCK_BUCKETS: usize = 1 << 24;
/// Upper bound on encoded block size.
pub const MAX_BLOCK_LEN: u32 = 64 << 20;
/// Smallest possible block: header, a one-vector timestamp stream and the CRC.
pub const MIN_BLOCK_LEN: u32 = HEADER_LEN as u32 + 12 + 4;
const FLAG_VALIDITY: u8 = 1;

/// Logical type of a column.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum ColumnType {
    /// 64-bit float.
    F64 = 1,
    /// 64-bit signed integer.
    I64 = 2,
    /// Boolean.
    Bool = 3,
    /// UTF-8 string.
    Str = 4,
    /// Exponential histogram (block version 2 and later).
    Histogram = 5,
}

impl ColumnType {
    fn from_u8(b: u8) -> Result<Self> {
        Ok(match b {
            1 => ColumnType::F64,
            2 => ColumnType::I64,
            3 => ColumnType::Bool,
            4 => ColumnType::Str,
            5 => ColumnType::Histogram,
            _ => return Err(FormatError::Corrupt("block: unknown column type")),
        })
    }
}

/// The non-null values of a column, in row order.
#[derive(Debug, Clone, PartialEq)]
pub enum Values {
    /// Floats.
    F64(Vec<f64>),
    /// Integers.
    I64(Vec<i64>),
    /// Booleans.
    Bool(Vec<bool>),
    /// Strings.
    Str(Vec<String>),
    /// Histograms.
    Histogram(Vec<Histogram>),
}

impl Values {
    /// Number of values.
    pub fn len(&self) -> usize {
        match self {
            Values::F64(v) => v.len(),
            Values::I64(v) => v.len(),
            Values::Bool(v) => v.len(),
            Values::Str(v) => v.len(),
            Values::Histogram(v) => v.len(),
        }
    }

    /// True if there are no values.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// The column type of these values.
    pub fn column_type(&self) -> ColumnType {
        match self {
            Values::F64(_) => ColumnType::F64,
            Values::I64(_) => ColumnType::I64,
            Values::Bool(_) => ColumnType::Bool,
            Values::Str(_) => ColumnType::Str,
            Values::Histogram(_) => ColumnType::Histogram,
        }
    }

    fn heap_size(&self) -> usize {
        match self {
            Values::F64(v) => v.len() * 8,
            Values::I64(v) => v.len() * 8,
            Values::Bool(v) => v.len(),
            Values::Str(v) => v.iter().map(|s| s.len() + 24).sum(),
            Values::Histogram(v) => v.iter().map(Histogram::heap_size).sum(),
        }
    }
}

/// One field of a block.
#[derive(Debug, Clone, PartialEq)]
pub struct Column {
    /// Field identifier within the series' table schema.
    pub field_id: u16,
    /// Per-row presence (`None` = every row has a value). Length `n_rows` when present.
    pub validity: Option<Vec<bool>>,
    /// The non-null values, one per `true` in `validity`.
    pub values: Values,
}

/// A decoded block.
#[derive(Debug, Clone, PartialEq)]
pub struct Block {
    /// Series (device) identifier.
    pub series_id: u64,
    /// Row timestamps, non-decreasing.
    pub timestamps: Vec<i64>,
    /// Field columns.
    pub columns: Vec<Column>,
}

/// Header and per-column metadata of an encoded block: everything except the data streams.
#[derive(Debug, Clone, PartialEq)]
pub struct BlockMeta {
    /// Format version the block was written in (new blocks: [`VERSION`]).
    pub version: u16,
    /// Series (device) identifier.
    pub series_id: u64,
    /// Number of rows.
    pub n_rows: u32,
    /// First timestamp.
    pub t_min: i64,
    /// Last timestamp.
    pub t_max: i64,
    /// Encoded size of the whole block.
    pub total_len: u32,
    /// Encoded size of the timestamp stream.
    pub ts_len: u32,
    /// Per-column metadata.
    pub columns: Vec<ColumnMeta>,
}

/// Metadata of one encoded column.
#[derive(Debug, Clone, PartialEq)]
pub struct ColumnMeta {
    /// Field identifier.
    pub field_id: u16,
    /// Column type.
    pub column_type: ColumnType,
    /// Whether a validity bitmap is stored.
    pub has_validity: bool,
    /// Encoded size of the column's data (bitmap plus value vectors).
    pub data_len: u32,
    /// Summary statistics (`summary.count` is the non-null count).
    pub summary: Summary,
}

impl BlockMeta {
    /// Length of the encoded meta (header + column descriptors + summaries).
    pub fn encoded_len(&self) -> usize {
        HEADER_LEN
            + self
                .columns
                .iter()
                .map(|c| 12 + summary::encoded_len(c.column_type, self.version))
                .sum::<usize>()
    }

    /// Metadata of the column with `field_id`, if present.
    pub fn column(&self, field_id: u16) -> Option<&ColumnMeta> {
        self.columns.iter().find(|c| c.field_id == field_id)
    }

    /// Appends the encoded meta to `out`.
    pub fn encode(&self, out: &mut Vec<u8>) {
        out.extend_from_slice(&MAGIC);
        out.extend_from_slice(&self.total_len.to_le_bytes());
        out.extend_from_slice(&self.version.to_le_bytes());
        out.extend_from_slice(&(self.columns.len() as u16).to_le_bytes());
        out.extend_from_slice(&self.n_rows.to_le_bytes());
        out.extend_from_slice(&self.series_id.to_le_bytes());
        out.extend_from_slice(&self.t_min.to_le_bytes());
        out.extend_from_slice(&self.t_max.to_le_bytes());
        out.extend_from_slice(&self.ts_len.to_le_bytes());
        for c in &self.columns {
            out.extend_from_slice(&c.field_id.to_le_bytes());
            out.push(c.column_type as u8);
            out.push(if c.has_validity { FLAG_VALIDITY } else { 0 });
            out.extend_from_slice(&c.summary.count.to_le_bytes());
            out.extend_from_slice(&c.data_len.to_le_bytes());
            c.summary.encode(out, self.version);
        }
    }

    /// Parses an encoded meta from the front of `bytes` (no CRC check: the caller verifies the
    /// enclosing block or index). Validates every length and invariant against the header.
    pub fn decode(bytes: &[u8]) -> Result<BlockMeta> {
        let mut c = Cursor::new(bytes);
        if c.take(4)? != MAGIC {
            return Err(FormatError::Corrupt("block: bad magic"));
        }
        let total_len = c.u32()?;
        let version = c.u16()?;
        if !(1..=VERSION).contains(&version) {
            return Err(FormatError::Corrupt("block: unsupported version"));
        }
        let n_cols = c.u16()?;
        let n_rows = c.u32()?;
        let series_id = c.u64()?;
        let (t_min, t_max) = (c.i64()?, c.i64()?);
        let ts_len = c.u32()?;
        if !(MIN_BLOCK_LEN..=MAX_BLOCK_LEN).contains(&total_len) {
            return Err(FormatError::Corrupt("block: total_len out of range"));
        }
        if n_rows == 0 || n_rows > MAX_BLOCK_ROWS || t_min > t_max {
            return Err(FormatError::Corrupt(
                "block: row count or time range invalid",
            ));
        }
        let mut columns = Vec::with_capacity(usize::from(n_cols).min(bytes.len() / 12));
        for _ in 0..n_cols {
            let field_id = c.u16()?;
            let column_type = ColumnType::from_u8(c.u8()?)?;
            let flags = c.u8()?;
            let count = c.u32()?;
            let data_len = c.u32()?;
            if flags & !FLAG_VALIDITY != 0 || count > n_rows {
                return Err(FormatError::Corrupt("block: column descriptor invalid"));
            }
            if flags & FLAG_VALIDITY == 0 && count != n_rows {
                return Err(FormatError::Corrupt("block: dense column count != n_rows"));
            }
            let summary = Summary::decode(&mut c, column_type, count, version)?;
            columns.push(ColumnMeta {
                field_id,
                column_type,
                has_validity: flags & FLAG_VALIDITY != 0,
                data_len,
                summary,
            });
        }
        let meta = BlockMeta {
            version,
            series_id,
            n_rows,
            t_min,
            t_max,
            total_len,
            ts_len,
            columns,
        };
        let payload = u64::from(ts_len)
            + meta
                .columns
                .iter()
                .map(|c| u64::from(c.data_len))
                .sum::<u64>();
        if meta.encoded_len() as u64 + payload + 4 != u64::from(total_len) {
            return Err(FormatError::Corrupt(
                "block: lengths do not add up to total_len",
            ));
        }
        Ok(meta)
    }
}

fn encode_i64s(values: &[i64], out: &mut Vec<u8>) {
    for chunk in values.chunks(VECTOR_SIZE) {
        int::encode(chunk, out);
    }
}

fn decode_i64s(data: &[u8], n: usize) -> Result<Vec<i64>> {
    let mut out = Vec::with_capacity(n);
    let mut pos = 0;
    while out.len() < n {
        pos += int::decode(&data[pos..], &mut out)?;
    }
    if out.len() != n || pos != data.len() {
        return Err(FormatError::Corrupt(
            "block: integer stream length mismatch",
        ));
    }
    Ok(out)
}

fn decode_f64s(data: &[u8], n: usize) -> Result<Vec<f64>> {
    let mut out = Vec::with_capacity(n);
    let mut pos = 0;
    while out.len() < n {
        pos += alp::decode(&data[pos..], &mut out)?;
    }
    if out.len() != n || pos != data.len() {
        return Err(FormatError::Corrupt("block: float stream length mismatch"));
    }
    Ok(out)
}

fn encode_values(values: &Values, out: &mut Vec<u8>) {
    match values {
        Values::F64(v) => alp::encode_column(v, out),
        Values::I64(v) => encode_i64s(v, out),
        Values::Bool(v) => encode_i64s(&v.iter().map(|&b| i64::from(b)).collect::<Vec<_>>(), out),
        Values::Str(v) => {
            let mut dict: Vec<&str> = Vec::new();
            let mut lookup = std::collections::HashMap::new();
            let codes: Vec<i64> = v
                .iter()
                .map(|s| {
                    *lookup.entry(s.as_str()).or_insert_with(|| {
                        dict.push(s.as_str());
                        dict.len() as i64 - 1
                    })
                })
                .collect();
            out.extend_from_slice(&(dict.len() as u32).to_le_bytes());
            for s in &dict {
                out.extend_from_slice(&(s.len() as u32).to_le_bytes());
                out.extend_from_slice(s.as_bytes());
            }
            encode_i64s(&codes, out);
        }
        Values::Histogram(v) => histogram::encode_column(v, out),
    }
}

fn decode_values(ty: ColumnType, data: &[u8], n: usize) -> Result<Values> {
    Ok(match ty {
        ColumnType::F64 => Values::F64(decode_f64s(data, n)?),
        ColumnType::I64 => Values::I64(decode_i64s(data, n)?),
        ColumnType::Bool => Values::Bool(
            decode_i64s(data, n)?
                .into_iter()
                .map(|x| match x {
                    0 => Ok(false),
                    1 => Ok(true),
                    _ => Err(FormatError::Corrupt("block: boolean value not 0 or 1")),
                })
                .collect::<Result<_>>()?,
        ),
        ColumnType::Str => {
            let mut c = Cursor::new(data);
            let dict_len = c.u32()? as usize;
            if dict_len > n {
                return Err(FormatError::Corrupt(
                    "block: string dictionary larger than column",
                ));
            }
            let mut dict = Vec::with_capacity(dict_len);
            for _ in 0..dict_len {
                let len = c.u32()? as usize;
                let s = std::str::from_utf8(c.take(len)?)
                    .map_err(|_| FormatError::Corrupt("block: string is not UTF-8"))?;
                dict.push(s);
            }
            let codes = decode_i64s(&data[c.position()..], n)?;
            Values::Str(
                codes
                    .into_iter()
                    .map(|k| {
                        usize::try_from(k)
                            .ok()
                            .and_then(|k| dict.get(k))
                            .map(|s| (*s).to_owned())
                            .ok_or(FormatError::Corrupt("block: string code out of range"))
                    })
                    .collect::<Result<_>>()?,
            )
        }
        ColumnType::Histogram => Values::Histogram(histogram::decode_column(data, n)?),
    })
}

/// Checks magic, length and CRC of an encoded block, returning its meta.
pub fn verify(bytes: &[u8]) -> Result<BlockMeta> {
    if bytes.len() < MIN_BLOCK_LEN as usize || bytes[..4] != MAGIC {
        return Err(FormatError::Corrupt("block: bad magic or too short"));
    }
    let total_len = u32::from_le_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]) as usize;
    if total_len != bytes.len() {
        return Err(FormatError::Corrupt(
            "block: total_len does not match buffer",
        ));
    }
    let (body, crc) = bytes.split_at(total_len - 4);
    if crc32c(body).to_le_bytes() != crc {
        return Err(FormatError::Corrupt("block: CRC mismatch"));
    }
    BlockMeta::decode(bytes)
}

impl Block {
    /// Number of rows.
    pub fn n_rows(&self) -> usize {
        self.timestamps.len()
    }

    /// The column with `field_id`, if present.
    pub fn column(&self, field_id: u16) -> Option<&Column> {
        self.columns.iter().find(|c| c.field_id == field_id)
    }

    /// Approximate heap footprint in bytes (used by the block cache).
    pub fn heap_size(&self) -> usize {
        self.timestamps.len() * 8
            + self
                .columns
                .iter()
                .map(|c| c.values.heap_size() + c.validity.as_ref().map_or(0, Vec::len) + 48)
                .sum::<usize>()
    }

    fn validate(&self) -> Result<()> {
        let n = self.timestamps.len();
        if n == 0 || n > MAX_BLOCK_ROWS as usize {
            return Err(FormatError::Invalid(format!(
                "block must have 1..={MAX_BLOCK_ROWS} rows, got {n}"
            )));
        }
        if let Some(i) = self.timestamps.windows(2).position(|w| w[1] < w[0]) {
            return Err(FormatError::Invalid(format!(
                "timestamps decrease at row {}",
                i + 1
            )));
        }
        if self.columns.len() > usize::from(u16::MAX) {
            return Err(FormatError::Invalid("too many columns".into()));
        }
        let mut ids: Vec<u16> = self.columns.iter().map(|c| c.field_id).collect();
        ids.sort_unstable();
        if ids.windows(2).any(|w| w[0] == w[1]) {
            return Err(FormatError::Invalid("duplicate field_id".into()));
        }
        for c in &self.columns {
            let expected = match &c.validity {
                Some(v) if v.len() != n => {
                    return Err(FormatError::Invalid(format!(
                        "field {}: validity length {} != {n} rows",
                        c.field_id,
                        v.len()
                    )));
                }
                Some(v) => v.iter().filter(|&&b| b).count(),
                None => n,
            };
            if let Values::Histogram(v) = &c.values {
                let mut buckets = 0;
                for h in v {
                    h.validate()
                        .map_err(|e| FormatError::Invalid(format!("field {}: {e}", c.field_id)))?;
                    buckets += h.positive.counts.len() + h.negative.counts.len();
                }
                if buckets > MAX_BLOCK_BUCKETS {
                    return Err(FormatError::Invalid(format!(
                        "field {}: {buckets} histogram buckets, over {MAX_BLOCK_BUCKETS}",
                        c.field_id
                    )));
                }
            }
            if c.values.len() != expected {
                return Err(FormatError::Invalid(format!(
                    "field {}: {} values for {expected} non-null rows",
                    c.field_id,
                    c.values.len()
                )));
            }
        }
        Ok(())
    }

    /// Encodes the block, appending it to `out`. Returns its meta.
    pub fn encode(&self, out: &mut Vec<u8>) -> Result<BlockMeta> {
        self.validate()?;
        let n = self.timestamps.len();
        let mut ts_stream = Vec::new();
        encode_i64s(&self.timestamps, &mut ts_stream);
        let mut columns = Vec::with_capacity(self.columns.len());
        let mut data = Vec::new();
        for c in &self.columns {
            let start = data.len();
            // A bitmap with every row present is dropped: dense columns need none.
            let validity = c.validity.as_ref().filter(|v| v.iter().any(|&b| !b));
            let valid_ts: std::borrow::Cow<'_, [i64]> = match validity {
                Some(v) => {
                    let mut bitmap = vec![0u8; n.div_ceil(8)];
                    for (i, _) in v.iter().enumerate().filter(|(_, b)| **b) {
                        bitmap[i / 8] |= 1 << (i % 8);
                    }
                    data.extend_from_slice(&bitmap);
                    self.timestamps
                        .iter()
                        .zip(v)
                        .filter(|(_, b)| **b)
                        .map(|(t, _)| *t)
                        .collect::<Vec<_>>()
                        .into()
                }
                None => self.timestamps.as_slice().into(),
            };
            encode_values(&c.values, &mut data);
            let data_len = u32::try_from(data.len() - start)
                .map_err(|_| FormatError::Invalid("column too large".into()))?;
            columns.push(ColumnMeta {
                field_id: c.field_id,
                column_type: c.values.column_type(),
                has_validity: validity.is_some(),
                data_len,
                summary: Summary::compute(&valid_ts, &c.values),
            });
        }
        let mut meta = BlockMeta {
            version: VERSION,
            series_id: self.series_id,
            n_rows: n as u32,
            t_min: self.timestamps[0],
            t_max: self.timestamps[n - 1],
            total_len: 0,
            ts_len: u32::try_from(ts_stream.len())
                .map_err(|_| FormatError::Invalid("timestamps too large".into()))?,
            columns,
        };
        let total = meta.encoded_len() + ts_stream.len() + data.len() + 4;
        if total > MAX_BLOCK_LEN as usize {
            return Err(FormatError::Invalid(format!(
                "encoded block is {total} bytes, over {MAX_BLOCK_LEN}"
            )));
        }
        meta.total_len = total as u32;
        let start = out.len();
        out.reserve(total);
        meta.encode(out);
        out.extend_from_slice(&ts_stream);
        out.extend_from_slice(&data);
        let crc = crc32c(&out[start..]);
        out.extend_from_slice(&crc.to_le_bytes());
        Ok(meta)
    }

    /// Decodes a whole block after verifying its CRC.
    pub fn decode(bytes: &[u8]) -> Result<Block> {
        Self::decode_projected(bytes, None)
    }

    /// Decodes a block after verifying its CRC, materialising only the columns in `fields`
    /// (`None` = all). Timestamps are always decoded.
    pub fn decode_projected(bytes: &[u8], fields: Option<&[u16]>) -> Result<Block> {
        let meta = verify(bytes)?;
        let n = meta.n_rows as usize;
        let mut pos = meta.encoded_len();
        let ts_end = pos + meta.ts_len as usize;
        let timestamps = decode_i64s(&bytes[pos..ts_end], n)?;
        if timestamps.first() != Some(&meta.t_min) || timestamps.last() != Some(&meta.t_max) {
            return Err(FormatError::Corrupt(
                "block: timestamps disagree with header",
            ));
        }
        if timestamps.windows(2).any(|w| w[1] < w[0]) {
            return Err(FormatError::Corrupt("block: timestamps not sorted"));
        }
        pos = ts_end;
        let mut columns = Vec::new();
        for cm in &meta.columns {
            let data = &bytes[pos..pos + cm.data_len as usize];
            pos += cm.data_len as usize;
            if fields.is_some_and(|f| !f.contains(&cm.field_id)) {
                continue;
            }
            let (validity, values_data) = if cm.has_validity {
                let bitmap = data
                    .get(..n.div_ceil(8))
                    .ok_or(FormatError::Corrupt("block: truncated validity"))?;
                let v: Vec<bool> = (0..n).map(|i| bitmap[i / 8] >> (i % 8) & 1 == 1).collect();
                if v.iter().filter(|&&b| b).count() != cm.summary.count as usize {
                    return Err(FormatError::Corrupt("block: validity disagrees with count"));
                }
                (Some(v), &data[n.div_ceil(8)..])
            } else {
                (None, data)
            };
            let values = decode_values(cm.column_type, values_data, cm.summary.count as usize)?;
            columns.push(Column {
                field_id: cm.field_id,
                validity,
                values,
            });
        }
        Ok(Block {
            series_id: meta.series_id,
            timestamps,
            columns,
        })
    }
}
