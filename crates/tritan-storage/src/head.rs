//! Head buffers: unsealed points, per series and per hour, in columnar form.
//!
//! A point goes to the buffer of its series and hour, so a block never spans an hour (or a day
//! partition) and rollups and resampling align with blocks. Points may arrive in any order;
//! a buffer is sorted when it seals. A buffer seals when it is full, when the series' newest
//! point is more than the reorder window past the buffer's hour, or at a checkpoint. A buffer
//! created for an hour already behind the window is "late": it collects stragglers and seals
//! only when full or at a checkpoint, so late data does not produce a stream of tiny blocks.

use crate::catalog::FieldDef;
use crate::db::Row;
use crate::time::{hour_end, hour_of};
use crate::{ColumnType, Precision, SeriesId, Value};
use std::collections::BTreeMap;
use tritan_format::{Block, Column, Values};

/// A buffer seals past this many bytes even if it has fewer than `block_rows` rows, so
/// encoded blocks stay far below the format's size limit.
const MAX_BUFFER_BYTES: usize = 16 << 20;

#[derive(Debug)]
enum ColData {
    F64(Vec<f64>),
    I64(Vec<i64>),
    Bool(Vec<bool>),
    Str(Vec<String>),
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
    bytes: usize,
    late: bool,
}

impl Buffer {
    fn new(fields: &[FieldDef], late: bool) -> Self {
        let cols = fields
            .iter()
            .map(|f| ColBuf {
                valid: Vec::new(),
                nulls: 0,
                data: match f.column_type {
                    ColumnType::F64 => ColData::F64(Vec::new()),
                    ColumnType::I64 => ColData::I64(Vec::new()),
                    ColumnType::Bool => ColData::Bool(Vec::new()),
                    ColumnType::Str => ColData::Str(Vec::new()),
                },
            })
            .collect();
        Buffer {
            ts: Vec::new(),
            cols,
            sorted: true,
            bytes: 0,
            late,
        }
    }

    pub(crate) fn len(&self) -> usize {
        self.ts.len()
    }

    /// Appends a row. `values` must match the fields (checked by the caller).
    fn push(&mut self, ts: i64, values: &[Option<Value>]) {
        if self.ts.last().is_some_and(|&last| ts < last) {
            self.sorted = false;
        }
        self.ts.push(ts);
        self.bytes += 8;
        for (c, v) in self.cols.iter_mut().zip(values) {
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
            }
        }
    }

    /// The buffer as a block, rows sorted by time (stable: equal timestamps keep arrival
    /// order). Fields that are null in every row are omitted.
    pub(crate) fn to_block(&self, series_id: SeriesId) -> Block {
        let n = self.ts.len();
        let perm: Vec<usize> = if self.sorted {
            (0..n).collect()
        } else {
            let mut p: Vec<usize> = (0..n).collect();
            p.sort_by_key(|&i| self.ts[i]);
            p
        };
        let timestamps = perm.iter().map(|&i| self.ts[i]).collect();
        let mut columns = Vec::new();
        for (field_id, c) in self.cols.iter().enumerate() {
            if c.nulls == n {
                continue;
            }
            let rows = || perm.iter().copied().filter(|&i| c.valid[i]);
            let values = match &c.data {
                ColData::F64(d) => Values::F64(rows().map(|i| d[i]).collect()),
                ColData::I64(d) => Values::I64(rows().map(|i| d[i]).collect()),
                ColData::Bool(d) => Values::Bool(rows().map(|i| d[i]).collect()),
                ColData::Str(d) => Values::Str(rows().map(|i| d[i].clone()).collect()),
            };
            let validity = (c.nulls > 0).then(|| perm.iter().map(|&i| c.valid[i]).collect());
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
        if buf.len() >= policy.block_rows || buf.bytes >= MAX_BUFFER_BYTES {
            if let Some(b) = sh.buffers.remove(&hour) {
                self.rows -= b.len();
                seal.push((series, b));
            }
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

    /// Removes every buffer, in (series, hour) order.
    pub(crate) fn drain(&mut self) -> Vec<(SeriesId, Buffer)> {
        let mut out = Vec::new();
        for (id, sh) in std::mem::take(&mut self.series) {
            out.extend(sh.buffers.into_values().map(|b| (id, b)));
        }
        self.rows = 0;
        out
    }

    /// Appends the rows of `series` with `t0 <= ts <= t1` to `out` (unordered).
    pub(crate) fn scan(&self, series: SeriesId, t0: i64, t1: i64, out: &mut Vec<Row>) {
        let Some(sh) = self.series.get(&series) else {
            return;
        };
        for b in sh.buffers.values() {
            for (i, &ts) in b.ts.iter().enumerate() {
                if (t0..=t1).contains(&ts) {
                    out.push(Row {
                        ts,
                        values: (0..b.cols.len()).map(|f| b.value(f, i)).collect(),
                    });
                }
            }
        }
    }
}
