//! Head buffers: unsealed points, per series and per hour, in columnar form.
//!
//! A point goes to the buffer of its series and hour, so a block never spans an hour (or a day
//! partition) and rollups and resampling align with blocks. Points may arrive in any order;
//! a buffer is sorted when it seals, and points with equal timestamps are merged then: per
//! field, the last non-null value written wins. A buffer seals when it is full, when the series' newest
//! point is more than the reorder window past the buffer's hour, or at a checkpoint. A buffer
//! created for an hour already behind the window is "late": it collects stragglers and seals
//! only when full or at a checkpoint, so late data does not produce a stream of tiny blocks.
//!
//! Memory: a buffer keeps at most `head_chunk_rows` raw rows (see `Options`). A full raw tail is sorted and
//! frozen into an encoded block (the same ALP / FOR codecs as sealed data, about 1 B per value
//! instead of 9), so unsealed data costs little more than sealed data. Sealing and scanning
//! decode the frozen chunks again.

use crate::catalog::FieldDef;
use crate::db::Row;
use crate::time::{hour_end, hour_of};
use crate::{ColumnType, Precision, SeriesId, Value};
use std::collections::BTreeMap;
use tritan_format::{Block, Column, FormatError, Histogram, Values};

/// A buffer seals past this many bytes even if it has fewer than `block_rows` rows, so
/// encoded blocks stay far below the format's size limit.
pub(crate) const MAX_BUFFER_BYTES: usize = 16 << 20;

#[derive(Debug)]
enum ColData {
    F64(Vec<f64>),
    I64(Vec<i64>),
    Bool(Vec<bool>),
    Str(Vec<String>),
    Histogram(Vec<Histogram>),
}

/// One field: dense values (a default where null) plus validity.
#[derive(Debug)]
struct ColBuf {
    valid: Vec<bool>,
    nulls: usize,
    data: ColData,
}

#[derive(Debug)]
pub(crate) struct Buffer {
    ts: Vec<i64>,
    cols: Vec<ColBuf>,
    sorted: bool,
    /// Estimated bytes of the raw tail.
    bytes: usize,
    late: bool,
    /// Encoded chunks (blocks of sorted tail rows), in freeze order.
    frozen: Vec<Vec<u8>>,
    frozen_rows: usize,
    frozen_bytes: usize,
}

impl Buffer {
    pub(crate) fn new(fields: &[FieldDef], late: bool) -> Self {
        let mut b = Buffer {
            ts: Vec::new(),
            cols: Vec::new(),
            sorted: true,
            bytes: 0,
            late,
            frozen: Vec::new(),
            frozen_rows: 0,
            frozen_bytes: 0,
        };
        b.add_columns(fields);
        b
    }

    /// Appends columns for new fields, null in every raw tail row (frozen chunks lack them, so
    /// decode them as null too).
    fn add_columns(&mut self, fields: &[FieldDef]) {
        let n = self.ts.len();
        self.cols.extend(fields.iter().map(|f| ColBuf {
            valid: vec![false; n],
            nulls: n,
            data: match f.column_type {
                ColumnType::F64 => ColData::F64(vec![0.0; n]),
                ColumnType::I64 => ColData::I64(vec![0; n]),
                ColumnType::Bool => ColData::Bool(vec![false; n]),
                ColumnType::Str => ColData::Str(vec![String::new(); n]),
                ColumnType::Histogram => ColData::Histogram(vec![Histogram::default(); n]),
            },
        }));
    }

    /// An empty buffer with the same fields.
    fn empty_like(&self) -> Self {
        let cols = self
            .cols
            .iter()
            .map(|c| ColBuf {
                valid: Vec::new(),
                nulls: 0,
                data: match c.data {
                    ColData::F64(_) => ColData::F64(Vec::new()),
                    ColData::I64(_) => ColData::I64(Vec::new()),
                    ColData::Bool(_) => ColData::Bool(Vec::new()),
                    ColData::Str(_) => ColData::Str(Vec::new()),
                    ColData::Histogram(_) => ColData::Histogram(Vec::new()),
                },
            })
            .collect();
        Buffer {
            ts: Vec::new(),
            cols,
            sorted: true,
            bytes: 0,
            late: self.late,
            frozen: Vec::new(),
            frozen_rows: 0,
            frozen_bytes: 0,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.frozen_rows + self.ts.len()
    }

    /// Estimated memory: frozen chunks plus the raw tail.
    pub(crate) fn bytes(&self) -> usize {
        self.frozen_bytes + self.bytes
    }

    /// Encodes the raw tail into a frozen chunk, merging equal timestamps. Returns how many
    /// rows merging removed. On failure (impossible for validated rows) the tail stays raw.
    fn freeze(&mut self) -> usize {
        let mut out = Vec::new();
        let block = self.tail_block(0);
        if block.encode(&mut out).is_err() {
            return 0;
        }
        let merged = self.ts.len() - block.timestamps.len();
        out.shrink_to_fit();
        self.frozen_bytes += out.len();
        self.frozen_rows += block.timestamps.len();
        self.frozen.push(out);
        self.ts.clear();
        for c in &mut self.cols {
            c.valid.clear();
            c.nulls = 0;
            match &mut c.data {
                ColData::F64(d) => d.clear(),
                ColData::I64(d) => d.clear(),
                ColData::Bool(d) => d.clear(),
                ColData::Str(d) => d.clear(),
                ColData::Histogram(d) => d.clear(),
            }
        }
        self.bytes = 0;
        self.sorted = true;
        merged
    }

    /// Appends the rows of a decoded block (columns missing from it are null).
    fn push_block(&mut self, b: &Block) -> Result<(), FormatError> {
        let n = b.timestamps.len();
        if let (Some(&last), Some(&first)) = (self.ts.last(), b.timestamps.first()) {
            self.sorted &= first >= last;
        }
        self.ts.extend_from_slice(&b.timestamps);
        for (field, c) in self.cols.iter_mut().enumerate() {
            let col = b
                .columns
                .iter()
                .find(|col| usize::from(col.field_id) == field);
            let valid = match col {
                Some(Column {
                    validity: Some(v), ..
                }) => v.clone(),
                Some(_) => vec![true; n],
                None => vec![false; n],
            };
            c.nulls += valid.iter().filter(|&&v| !v).count();
            fn fill<T: Clone>(dst: &mut Vec<T>, valid: &[bool], src: &[T], default: T) {
                let mut k = 0;
                for &v in valid {
                    if v {
                        dst.push(src[k].clone());
                        k += 1;
                    } else {
                        dst.push(default.clone());
                    }
                }
            }
            let mismatch = || FormatError::Corrupt("head chunk column type mismatch");
            match (&mut c.data, col.map(|col| &col.values)) {
                (ColData::F64(d), Some(Values::F64(v))) => fill(d, &valid, v, 0.0),
                (ColData::I64(d), Some(Values::I64(v))) => fill(d, &valid, v, 0),
                (ColData::Bool(d), Some(Values::Bool(v))) => fill(d, &valid, v, false),
                (ColData::Str(d), Some(Values::Str(v))) => fill(d, &valid, v, String::new()),
                (ColData::Histogram(d), Some(Values::Histogram(v))) => {
                    fill(d, &valid, v, Histogram::default())
                }
                (ColData::F64(d), None) => d.resize(d.len() + n, 0.0),
                (ColData::I64(d), None) => d.resize(d.len() + n, 0),
                (ColData::Bool(d), None) => d.resize(d.len() + n, false),
                (ColData::Str(d), None) => d.resize(d.len() + n, String::new()),
                (ColData::Histogram(d), None) => d.resize(d.len() + n, Histogram::default()),
                _ => return Err(mismatch()),
            }
            c.valid.extend_from_slice(&valid);
        }
        Ok(())
    }

    /// All rows as one raw buffer (frozen chunks decoded, then the tail), in arrival order
    /// chunk by chunk, so a stable sort keeps equal timestamps in arrival order.
    fn thaw(&self) -> Result<Buffer, FormatError> {
        let mut all = self.empty_like();
        for chunk in &self.frozen {
            all.push_block(&Block::decode(chunk)?)?;
        }
        if !self.ts.is_empty() {
            all.push_block(&self.tail_block(0))?;
        }
        Ok(all)
    }

    /// Appends a row. `values` must match the fields' types (checked by the caller); missing
    /// trailing values are null.
    pub(crate) fn push(&mut self, ts: i64, values: &[Option<Value>]) {
        if self.ts.last().is_some_and(|&last| ts < last) {
            self.sorted = false;
        }
        self.ts.push(ts);
        self.bytes += 8;
        let padded = values.iter().chain(std::iter::repeat(&None));
        for (c, v) in self.cols.iter_mut().zip(padded) {
            c.valid.push(v.is_some());
            c.nulls += usize::from(v.is_none());
            match (&mut c.data, v) {
                (ColData::F64(d), v) => {
                    d.push(match v {
                        Some(Value::F64(x)) => *x,
                        _ => 0.0,
                    });
                    self.bytes += 9;
                }
                (ColData::I64(d), v) => {
                    d.push(match v {
                        Some(Value::I64(x)) => *x,
                        _ => 0,
                    });
                    self.bytes += 9;
                }
                (ColData::Bool(d), v) => {
                    d.push(matches!(v, Some(Value::Bool(true))));
                    self.bytes += 2;
                }
                (ColData::Str(d), v) => {
                    let s = match v {
                        Some(Value::Str(s)) => s.clone(),
                        _ => String::new(),
                    };
                    self.bytes += s.len() + 25;
                    d.push(s);
                }
                (ColData::Histogram(d), v) => {
                    let h = match v {
                        Some(Value::Histogram(h)) => (**h).clone(),
                        _ => Histogram::default(),
                    };
                    self.bytes += h.heap_size() + 1;
                    d.push(h);
                }
            }
        }
    }

    /// The buffer as a block: rows sorted by time, equal timestamps merged (last write wins,
    /// per field). Fields that are null in every row are omitted.
    pub(crate) fn to_block(&self, series_id: SeriesId) -> Result<Block, FormatError> {
        if self.frozen.is_empty() {
            Ok(self.tail_block(series_id))
        } else {
            Ok(self.thaw()?.tail_block(series_id))
        }
    }

    /// The raw tail as a block: rows sorted by time, and rows with equal timestamps merged
    /// field by field, the last non-null value in arrival order winning (last write wins).
    fn tail_block(&self, series_id: SeriesId) -> Block {
        let n = self.ts.len();
        let perm: Vec<usize> = if self.sorted {
            (0..n).collect()
        } else {
            let mut p: Vec<usize> = (0..n).collect();
            p.sort_by_key(|&i| self.ts[i]); // stable: equal timestamps stay in arrival order
            p
        };
        // Runs of equal timestamps in `perm`: `starts[g]..starts[g + 1]` is run `g`.
        let mut timestamps: Vec<i64> = Vec::with_capacity(n);
        let mut starts = Vec::with_capacity(n + 1);
        for (k, &i) in perm.iter().enumerate() {
            if timestamps.last() != Some(&self.ts[i]) {
                timestamps.push(self.ts[i]);
                starts.push(k);
            }
        }
        starts.push(n);
        let groups = timestamps.len();
        let mut columns = Vec::new();
        for (field_id, c) in self.cols.iter().enumerate() {
            if c.nulls == n {
                continue;
            }
            // The row whose value each output row takes: the run's last non-null, if any.
            let pick: Vec<Option<usize>> = if groups == n {
                perm.iter().map(|&i| c.valid[i].then_some(i)).collect()
            } else {
                (0..groups)
                    .map(|g| {
                        perm[starts[g]..starts[g + 1]]
                            .iter()
                            .rev()
                            .copied()
                            .find(|&i| c.valid[i])
                    })
                    .collect()
            };
            let rows = || pick.iter().flatten().copied();
            let values = match &c.data {
                ColData::F64(d) => Values::F64(rows().map(|i| d[i]).collect()),
                ColData::I64(d) => Values::I64(rows().map(|i| d[i]).collect()),
                ColData::Bool(d) => Values::Bool(rows().map(|i| d[i]).collect()),
                ColData::Str(d) => Values::Str(rows().map(|i| d[i].clone()).collect()),
                ColData::Histogram(d) => Values::Histogram(rows().map(|i| d[i].clone()).collect()),
            };
            let validity = pick
                .iter()
                .any(Option::is_none)
                .then(|| pick.iter().map(Option::is_some).collect());
            columns.push(Column {
                field_id: field_id as u16,
                validity,
                values,
            });
        }
        Block {
            series_id,
            timestamps,
            columns,
        }
    }

    fn value(&self, field: usize, row: usize) -> Option<Value> {
        let c = &self.cols[field];
        if !c.valid[row] {
            return None;
        }
        Some(match &c.data {
            ColData::F64(d) => Value::F64(d[row]),
            ColData::I64(d) => Value::I64(d[row]),
            ColData::Bool(d) => Value::Bool(d[row]),
            ColData::Str(d) => Value::Str(d[row].clone()),
            ColData::Histogram(d) => Value::Histogram(Box::new(d[row].clone())),
        })
    }
}

#[derive(Debug)]
struct SeriesHead {
    buffers: BTreeMap<i64, Buffer>,
    max_ts: i64,
}

/// Every unsealed point. Ordered maps keep I/O order deterministic for simulation.
#[derive(Debug, Default)]
pub(crate) struct Head {
    series: BTreeMap<SeriesId, SeriesHead>,
    rows: usize,
}

/// Seal triggers, in timestamp units.
#[derive(Debug, Clone, Copy)]
pub(crate) struct SealPolicy {
    pub(crate) precision: Precision,
    pub(crate) block_rows: usize,
    pub(crate) chunk_rows: usize,
    pub(crate) window: i64,
}

impl Head {
    pub(crate) fn rows(&self) -> usize {
        self.rows
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rows == 0
    }

    /// Adds a point; buffers that must seal now are appended to `seal`.
    pub(crate) fn insert(
        &mut self,
        series: SeriesId,
        ts: i64,
        values: &[Option<Value>],
        fields: &[FieldDef],
        policy: SealPolicy,
        seal: &mut Vec<(SeriesId, Buffer)>,
    ) {
        let sh = self.series.entry(series).or_insert_with(|| SeriesHead {
            buffers: BTreeMap::new(),
            max_ts: i64::MIN,
        });
        let advanced = ts > sh.max_ts;
        sh.max_ts = sh.max_ts.max(ts);
        let horizon = sh.max_ts.saturating_sub(policy.window);
        let hour = hour_of(ts, policy.precision);
        let buf = sh
            .buffers
            .entry(hour)
            .or_insert_with(|| Buffer::new(fields, hour_end(hour, policy.precision) <= horizon));
        buf.push(ts, values);
        self.rows += 1;
        if buf.ts.len() >= policy.chunk_rows && buf.len() < policy.block_rows {
            self.rows -= buf.freeze();
        }
        if (buf.len() >= policy.block_rows || buf.bytes() >= MAX_BUFFER_BYTES)
            && let Some(b) = sh.buffers.remove(&hour)
        {
            self.rows -= b.len();
            seal.push((series, b));
        }
        if advanced {
            let due: Vec<i64> = sh
                .buffers
                .iter()
                .take_while(|(h, _)| hour_end(**h, policy.precision) <= horizon)
                .filter(|(_, b)| !b.late)
                .map(|(h, _)| *h)
                .collect();
            for h in due {
                if let Some(b) = sh.buffers.remove(&h) {
                    self.rows -= b.len();
                    seal.push((series, b));
                }
            }
        }
    }

    /// Appends columns for new fields to every buffer of these series.
    pub(crate) fn add_columns(&mut self, series: &[SeriesId], fields: &[FieldDef]) {
        for id in series {
            if let Some(sh) = self.series.get_mut(id) {
                sh.buffers.values_mut().for_each(|b| b.add_columns(fields));
            }
        }
    }

    /// Removes every buffer, in (series, hour) order.
    pub(crate) fn drain(&mut self) -> Vec<(SeriesId, Buffer)> {
        let mut out = Vec::new();
        for (id, sh) in std::mem::take(&mut self.series) {
            out.extend(sh.buffers.into_values().map(|b| (id, b)));
        }
        self.rows = 0;
        out
    }

    /// Estimated memory of every buffer.
    pub(crate) fn bytes(&self) -> usize {
        self.series
            .values()
            .flat_map(|sh| sh.buffers.values())
            .map(Buffer::bytes)
            .sum()
    }

    /// Appends the rows of `series` with `t0 <= ts <= t1` to `out` (unordered).
    pub(crate) fn scan(
        &self,
        series: SeriesId,
        t0: i64,
        t1: i64,
        out: &mut Vec<Row>,
    ) -> Result<(), FormatError> {
        let Some(sh) = self.series.get(&series) else {
            return Ok(());
        };
        for b in sh.buffers.values() {
            let thawed;
            let b = if b.frozen.is_empty() {
                b
            } else {
                thawed = b.thaw()?;
                &thawed
            };
            for (i, &ts) in b.ts.iter().enumerate() {
                if (t0..=t1).contains(&ts) {
                    out.push(Row {
                        ts,
                        values: (0..b.cols.len()).map(|f| b.value(f, i)).collect(),
                    });
                }
            }
        }
        Ok(())
    }
}
