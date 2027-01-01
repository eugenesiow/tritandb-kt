//! Query execution.

use crate::TEMPORALITY_TAG;
use crate::batch::{Array, RecordBatch, Rows};
use crate::window;
use crate::{
    Agg, AggKind, CmpOp, ColumnType, Error, Fill, GroupBy, Query, Result, Select, SeriesId, Value,
    Values, Window,
};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;
use tritan_format::io::{Clock, Io};
use tritan_format::{Block, FloatHistogram, Histogram, Stats, Summary};
use tritan_storage::{Db, IndexEntry, Row, Sources, TableDef};

/// Most buckets a filled aggregate may report per group.
const MAX_FILLED_BUCKETS: i64 = 10_000_000;

fn invalid(why: impl Into<String>) -> Error {
    Error::Invalid(why.into())
}

/// Runs `q` against `db`.
pub fn execute<I: Io, C: Clock>(db: &Db<I, C>, q: &Query) -> Result<Rows> {
    execute_with(db, q, &|| false)
}

/// Runs `q`, calling `cancel` before each series; once it returns true the query stops with
/// [`Error::Invalid`] ("query cancelled"), e.g. when the client has gone away.
pub fn execute_with<I: Io, C: Clock>(
    db: &Db<I, C>,
    q: &Query,
    cancel: &dyn Fn() -> bool,
) -> Result<Rows> {
    let batches = execute_map(db, q, cancel, &|b| b)?;
    Ok(Rows::new(batches))
}

/// Runs `q` and applies `f` to each batch, in batch order. For raw selects `f` runs on the
/// query's worker threads as each series is read, while its data is still in cache, and
/// nothing is kept but what `f` returns; aggregate queries are mapped once complete.
pub fn execute_map<I: Io, C: Clock, T: Send>(
    db: &Db<I, C>,
    q: &Query,
    cancel: &dyn Fn() -> bool,
    f: &(dyn Fn(RecordBatch) -> T + Sync),
) -> Result<Vec<T>> {
    let table = db
        .table(&q.table)
        .ok_or_else(|| invalid(format!("no table {:?}", q.table)))?
        .clone();
    let series = db.find_series(&q.table, &q.filters)?;
    let preds = predicates(&table, q)?;
    Ok(match &q.select {
        Select::Raw { fields, windows } => raw(
            db,
            &table,
            &series,
            q,
            fields.as_deref(),
            windows,
            &preds,
            cancel,
            f,
        )?,
        Select::Aggregate {
            bucket,
            aggs,
            group_by,
            fill,
        } => aggregate(
            db, &table, &series, q, *bucket, aggs, group_by, *fill, &preds, cancel,
        )?
        .into_iter()
        .map(f)
        .collect(),
    })
}

/// The columns a query returns (after the timestamp), with their types, as every batch of
/// [`execute`] names them; checks the query as `execute` would.
pub fn schema(table: &TableDef, select: &Select) -> Result<Vec<(String, ColumnType)>> {
    match select {
        Select::Raw { fields, windows } => {
            let mut out: Vec<(String, ColumnType)> = match fields {
                None => table
                    .fields
                    .iter()
                    .map(|f| (f.name.clone(), f.column_type))
                    .collect(),
                Some(names) => names
                    .iter()
                    .map(|n| resolve(table, n).map(|(_, t)| (n.clone(), t)))
                    .collect::<Result<_>>()?,
            };
            for w in windows {
                let (label, name) = match w {
                    Window::Sma { field, .. } => ("sma", field),
                    Window::Ema { field, .. } => ("ema", field),
                };
                let (_, ty) = resolve(table, name)?;
                if !matches!(ty, ColumnType::F64 | ColumnType::I64) {
                    return Err(invalid(format!(
                        "moving average of the {ty:?} field {name:?}"
                    )));
                }
                out.push((format!("{label}({name})"), ColumnType::F64));
            }
            Ok(out)
        }
        Select::Aggregate { aggs, .. } => {
            let mut out = Vec::new();
            for a in aggs {
                let (_, ty) = resolve(table, &a.field)?;
                out.extend(columns_of(a, ty));
            }
            Ok(out)
        }
    }
}

/// A resolved field filter: field id, operator, constant.
struct Pred {
    field: usize,
    op: CmpOp,
    value: Value,
}

/// The query's field filters, checked against the table.
fn predicates(table: &TableDef, q: &Query) -> Result<Vec<Pred>> {
    q.field_filters
        .iter()
        .map(|f| {
            let (field, ty) = resolve(table, &f.field)?;
            let ok = match (ty, &f.value) {
                (ColumnType::F64 | ColumnType::I64, Value::F64(_) | Value::I64(_)) => true,
                (ColumnType::Str, Value::Str(_)) => true,
                (ColumnType::Bool, Value::Bool(_)) => matches!(f.op, CmpOp::Eq | CmpOp::Ne),
                _ => false,
            };
            if !ok {
                return Err(invalid(format!(
                    "cannot compare the {ty:?} field {:?} with {:?} by {:?}",
                    f.field, f.value, f.op
                )));
            }
            Ok(Pred {
                field,
                op: f.op,
                value: f.value.clone(),
            })
        })
        .collect()
}

/// True if `v` passes `p` (null never does).
fn passes(p: &Pred, v: Option<&Value>) -> bool {
    use std::cmp::Ordering;
    let ord = match (v, &p.value) {
        (None, _) => return false,
        (Some(Value::I64(a)), Value::I64(b)) => Some(a.cmp(b)),
        (Some(Value::I64(a)), Value::F64(b)) => cmp_int_float(*a, *b),
        (Some(Value::F64(a)), Value::I64(b)) => cmp_int_float(*b, *a).map(Ordering::reverse),
        (Some(Value::F64(a)), Value::F64(b)) => a.partial_cmp(b),
        (Some(Value::Str(a)), Value::Str(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
        (Some(Value::Bool(a)), Value::Bool(b)) => Some(a.cmp(b)),
        _ => None,
    };
    match ord {
        None => p.op == CmpOp::Ne, // NaN: unordered
        Some(o) => match p.op {
            CmpOp::Eq => o == Ordering::Equal,
            CmpOp::Ne => o != Ordering::Equal,
            CmpOp::Lt => o == Ordering::Less,
            CmpOp::Le => o != Ordering::Greater,
            CmpOp::Gt => o == Ordering::Greater,
            CmpOp::Ge => o != Ordering::Less,
        },
    }
}

/// Compares an integer with a float exactly (`None` for NaN).
fn cmp_int_float(a: i64, b: f64) -> Option<std::cmp::Ordering> {
    use std::cmp::Ordering;
    if b.is_nan() {
        return None;
    }
    // Every i64 lies in [-2^63, 2^63); compare whole parts as i128, then the fraction.
    if b >= 9_223_372_036_854_775_808.0 {
        return Some(Ordering::Less);
    }
    if b < -9_223_372_036_854_775_808.0 {
        return Some(Ordering::Greater);
    }
    let whole = b.floor();
    #[allow(clippy::cast_possible_truncation)]
    let w = whole as i128; // exact: |whole| <= 2^63
    Some(match i128::from(a).cmp(&w) {
        Ordering::Equal if b > whole => Ordering::Less,
        o => o,
    })
}

fn cancelled() -> Error {
    invalid("query cancelled")
}

/// A field's id and type.
fn resolve(table: &TableDef, name: &str) -> Result<(usize, ColumnType)> {
    table
        .fields
        .iter()
        .position(|f| f.name == name)
        .map(|i| (i, table.fields[i].column_type))
        .ok_or_else(|| invalid(format!("no field {name:?} in table {:?}", table.name)))
}

/// A duration in timestamp units (at least 1).
fn units<I: Io, C: Clock>(db: &Db<I, C>, d: Duration) -> Result<i64> {
    let u = d.as_nanos() * db.precision().per_second() as u128 / 1_000_000_000;
    if u == 0 {
        return Err(invalid(format!("{d:?} is shorter than the timestamp unit")));
    }
    Ok(i64::try_from(u).unwrap_or(i64::MAX))
}

/// Which blocks of `src` can be used as they are: inside `[t0, t1]`, overlapping no other
/// block and no head point (so last-write-wins merging cannot change them), and, with
/// `same_bucket`, within one bucket.
fn standalone(
    src: &Sources,
    t0: i64,
    t1: i64,
    same_bucket: impl Fn(i64, i64) -> bool,
) -> Vec<bool> {
    let b = &src.blocks;
    let mut order: Vec<usize> = (0..b.len()).collect();
    order.sort_by_key(|&i| (b[i].meta.t_min, b[i].meta.t_max));
    let mut overlaps = vec![false; b.len()];
    let mut max_end = i64::MIN;
    for (k, &i) in order.iter().enumerate() {
        let m = &b[i].meta;
        // An earlier-starting block reaches into this one, or the next one starts inside it.
        if k > 0 && max_end >= m.t_min {
            overlaps[i] = true;
        }
        if order
            .get(k + 1)
            .is_some_and(|&j| b[j].meta.t_min <= m.t_max)
        {
            overlaps[i] = true;
        }
        max_end = max_end.max(m.t_max);
    }
    let head = &src.head;
    (0..b.len())
        .map(|i| {
            let m = &b[i].meta;
            let p = head.partition_point(|r| r.ts < m.t_min);
            let head_hit = head.get(p).is_some_and(|r| r.ts <= m.t_max);
            !overlaps[i]
                && !head_hit
                && m.t_min >= t0
                && m.t_max <= t1
                && same_bucket(m.t_min, m.t_max)
        })
        .collect()
}

// ---------------------------------------------------------------------------------------------
// Raw queries

#[allow(clippy::too_many_arguments)]
fn raw<I: Io, C: Clock, T: Send>(
    db: &Db<I, C>,
    table: &TableDef,
    series: &[SeriesId],
    q: &Query,
    fields: Option<&[String]>,
    windows: &[Window],
    preds: &[Pred],
    cancel: &dyn Fn() -> bool,
    f: &(dyn Fn(RecordBatch) -> T + Sync),
) -> Result<Vec<T>> {
    let projected: Vec<(usize, ColumnType)> = match fields {
        None => table
            .fields
            .iter()
            .enumerate()
            .map(|(i, f)| (i, f.column_type))
            .collect(),
        Some(names) => names
            .iter()
            .map(|n| resolve(table, n))
            .collect::<Result<_>>()?,
    };
    // Window inputs: (field, column in `needed`, length in units, is EMA).
    let mut needed = projected.clone();
    let mut wins = Vec::new();
    for w in windows {
        let (name, d, is_ema) = match w {
            Window::Sma { field, window } => (field, *window, false),
            Window::Ema { field, tau } => (field, *tau, true),
        };
        let (fid, ty) = resolve(table, name)?;
        if !matches!(ty, ColumnType::F64 | ColumnType::I64) {
            return Err(invalid(format!(
                "moving average of the {ty:?} field {name:?}"
            )));
        }
        let col = match needed.iter().position(|&(f, _)| f == fid) {
            Some(c) => c,
            None => {
                needed.push((fid, ty));
                needed.len() - 1
            }
        };
        let label = if is_ema { "ema" } else { "sma" };
        wins.push((format!("{label}({name})"), col, units(db, d)?, is_ema));
    }
    // Filter inputs: each predicate's column in `needed`.
    let pred_cols: Vec<usize> = preds
        .iter()
        .map(|p| match needed.iter().position(|&(f, _)| f == p.field) {
            Some(c) => c,
            None => {
                needed.push((p.field, table.fields[p.field].column_type));
                needed.len() - 1
            }
        })
        .collect();
    if q.t0 > q.t1 {
        return Ok(Vec::new());
    }
    let one = |s: SeriesId| -> Result<Option<RecordBatch>> {
        let (mut ts, mut arrays) = raw_series(db, s, &needed, q.t0, q.t1)?;
        if !preds.is_empty() {
            let keep: Vec<bool> = (0..ts.len())
                .map(|r| {
                    preds
                        .iter()
                        .zip(&pred_cols)
                        .all(|(p, &c)| passes(p, arrays[c].get(r).as_ref()))
                })
                .collect();
            let mut k = keep.iter();
            ts.retain(|_| k.next().copied().unwrap_or(false));
            for a in &mut arrays {
                *a = a.select(&keep);
            }
        }
        if ts.is_empty() {
            return Ok(None);
        }
        let mut names: Vec<String> = projected
            .iter()
            .map(|&(f, _)| table.fields[f].name.clone())
            .collect();
        let mut columns: Vec<Array> = arrays.drain(..projected.len()).collect();
        let inputs = arrays; // the extra window (and filter) inputs follow the projection
        for (name, col, len, is_ema) in &wins {
            let src = if *col < projected.len() {
                &columns[*col]
            } else {
                &inputs[col - projected.len()]
            };
            columns.push(moving(src, &ts, *len, *is_ema));
            names.push(name.clone());
        }
        Ok(Some(RecordBatch {
            series: Some(s),
            tags: db.series_def(s).map(|d| d.tags.clone()).unwrap_or_default(),
            ts,
            names,
            columns,
        }))
    };
    // Work estimate for the thread count: the first series' rows times the series and columns.
    let rows = series.first().map_or(0, |&s| {
        db.sources(s, q.t0, q.t1).map_or(0, |src| {
            src.blocks
                .iter()
                .map(|e| e.meta.n_rows as usize)
                .sum::<usize>()
                + src.head.len()
        })
    });
    let work = rows * needed.len().max(1) * series.len();
    let out = per_series(series, work, cancel, |s| Ok(one(s)?.map(f)))?;
    Ok(out.into_iter().flatten().collect())
}

/// Runs `f` on every series, in parallel when `work` (values to read, estimated) is large
/// enough, and returns the results in series order. The calling thread works too and is the only one that polls `cancel` (it
/// need not be `Sync`); the first error, or a cancel, stops the others.
fn per_series<T: Send>(
    series: &[SeriesId],
    work: usize,
    cancel: &dyn Fn() -> bool,
    f: impl Fn(SeriesId) -> Result<T> + Sync,
) -> Result<Vec<T>> {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering::Relaxed};
    let threads = threads()
        .min(series.len())
        .min(work / VALUES_PER_THREAD)
        .max(1);
    if threads == 1 {
        let mut out = Vec::with_capacity(series.len());
        for &s in series {
            if cancel() {
                return Err(cancelled());
            }
            out.push(f(s)?);
        }
        return Ok(out);
    }
    let next = AtomicUsize::new(0);
    let stop = AtomicBool::new(false);
    let work = |poll: &dyn Fn() -> bool| {
        let mut got = Vec::new();
        while !stop.load(Relaxed) {
            if poll() {
                stop.store(true, Relaxed);
                return (got, true);
            }
            let i = next.fetch_add(1, Relaxed);
            let Some(&s) = series.get(i) else { break };
            let r = f(s);
            if r.is_err() {
                stop.store(true, Relaxed);
            }
            got.push((i, r));
        }
        (got, false)
    };
    let (mut got, cancelled_) = std::thread::scope(|sc| {
        let handles: Vec<_> = (1..threads)
            .map(|_| sc.spawn(|| work(&|| false).0))
            .collect();
        let (mut got, c) = work(cancel);
        for h in handles {
            match h.join() {
                Ok(g) => got.extend(g),
                Err(p) => std::panic::resume_unwind(p),
            }
        }
        (got, c)
    });
    if cancelled_ {
        return Err(cancelled());
    }
    got.sort_unstable_by_key(|(i, _)| *i);
    got.into_iter().map(|(_, r)| r).collect()
}

/// Values a query thread should have to read, at least: below this, starting a thread costs
/// more than it saves (decoding this many takes a few hundred microseconds).
const VALUES_PER_THREAD: usize = 64 * 1024;

/// Threads for one query: the machine's parallelism, read once.
fn threads() -> usize {
    static N: std::sync::OnceLock<usize> = std::sync::OnceLock::new();
    *N.get_or_init(|| std::thread::available_parallelism().map_or(1, usize::from))
}

/// The points of one series: blocks that stand alone are copied column by column; the rest
/// is merged row by row (last write wins) and interleaved in time order.
fn raw_series<I: Io, C: Clock>(
    db: &Db<I, C>,
    s: SeriesId,
    fields: &[(usize, ColumnType)],
    t0: i64,
    t1: i64,
) -> Result<(Vec<i64>, Vec<Array>)> {
    let src = db.sources(s, t0, t1)?;
    // A block that overlaps no other data may cross the range's edges: `push_block` clips it.
    let alone = standalone(&src, i64::MIN, i64::MAX, |_, _| true);
    let mut direct: Vec<&IndexEntry> = Vec::new();
    let mut merged: Vec<IndexEntry> = Vec::new();
    for (e, &a) in src.blocks.iter().zip(&alone) {
        if a {
            direct.push(e);
        } else {
            merged.push(e.clone());
        }
    }
    direct.sort_by_key(|e| e.meta.t_min);
    let rows = db.merge_rows(s, &merged, src.head, t0, t1)?;
    // Sized from the index, so the columns are not regrown block by block.
    let cap = direct.iter().map(|e| e.meta.n_rows as usize).sum::<usize>() + rows.len();
    let mut ts = Vec::with_capacity(cap);
    let mut arrays: Vec<Array> = fields
        .iter()
        .map(|&(_, ty)| Array::with_capacity(ty, cap))
        .collect();
    let ids = field_ids(fields);
    let mut r = 0;
    for e in direct {
        while r < rows.len() && rows[r].ts < e.meta.t_min {
            push_row(&rows[r], fields, &mut ts, &mut arrays);
            r += 1;
        }
        let block = db.read_block_fields(e, &ids)?;
        push_block(&block, fields, t0, t1, &mut ts, &mut arrays);
    }
    for row in &rows[r..] {
        push_row(row, fields, &mut ts, &mut arrays);
    }
    Ok((ts, arrays))
}

fn push_row(row: &Row, fields: &[(usize, ColumnType)], ts: &mut Vec<i64>, arrays: &mut [Array]) {
    ts.push(row.ts);
    for (a, &(f, _)) in arrays.iter_mut().zip(fields) {
        a.push(row.values.get(f).cloned().flatten());
    }
}

/// The field ids of a projection, for reading only those columns of a block.
fn field_ids(fields: &[(usize, ColumnType)]) -> Vec<u16> {
    fields
        .iter()
        .filter_map(|&(f, _)| u16::try_from(f).ok())
        .collect()
}

fn push_block(
    block: &Arc<Block>,
    fields: &[(usize, ColumnType)],
    t0: i64,
    t1: i64,
    ts: &mut Vec<i64>,
    arrays: &mut [Array],
) {
    let lo = block.timestamps.partition_point(|&t| t < t0);
    let hi = block.timestamps.partition_point(|&t| t <= t1);
    ts.extend_from_slice(&block.timestamps[lo..hi]);
    for (a, &(f, _)) in arrays.iter_mut().zip(fields) {
        match block.columns.iter().find(|c| usize::from(c.field_id) == f) {
            Some(c) => a.extend_compact(&c.values, c.validity.as_deref(), lo, hi),
            None => a.push_nulls(hi - lo),
        }
    }
}

/// An SMA or EMA column over the non-null, non-NaN values of `src`.
fn moving(src: &Array, ts: &[i64], len: i64, is_ema: bool) -> Array {
    let (mut at, mut xs, mut rows) = (Vec::new(), Vec::new(), Vec::new());
    for (i, &t) in ts.iter().enumerate() {
        let x = match src.get(i) {
            Some(Value::F64(x)) if !x.is_nan() => x,
            Some(Value::I64(x)) => x as f64,
            _ => continue,
        };
        at.push(t);
        xs.push(x);
        rows.push(i);
    }
    let values = if is_ema {
        window::ema(&at, &xs, len)
    } else {
        window::sma(&at, &xs, len)
    };
    let mut out = Array::new(ColumnType::F64);
    let mut k = 0;
    for i in 0..ts.len() {
        if rows.get(k) == Some(&i) {
            out.push(Some(Value::F64(values[k])));
            k += 1;
        } else {
            out.push(None);
        }
    }
    out
}

// ---------------------------------------------------------------------------------------------
// Aggregates

/// Per bucket start, one summary per needed field.
type Buckets = BTreeMap<i64, Vec<Summary>>;

/// Per bucket, per histogram field read: the observations recorded in the bucket.
type HistBuckets = BTreeMap<i64, Vec<Option<FloatHistogram>>>;

/// A group of an aggregate query: its series (per-series grouping), its tags, its buckets.
type Group = (
    Option<SeriesId>,
    Vec<(String, String)>,
    Buckets,
    HistBuckets,
);

#[allow(clippy::too_many_arguments)]
fn aggregate<I: Io, C: Clock>(
    db: &Db<I, C>,
    table: &TableDef,
    series: &[SeriesId],
    q: &Query,
    bucket: Option<Duration>,
    aggs: &[Agg],
    group_by: &GroupBy,
    fill: Fill,
    preds: &[Pred],
    cancel: &dyn Fn() -> bool,
) -> Result<Vec<RecordBatch>> {
    let width = bucket.map(|d| units(db, d)).transpose()?;
    // The distinct fields the aggregates read, and each aggregate's index among them.
    let mut needed: Vec<(usize, ColumnType)> = Vec::new();
    let mut hist_fields: Vec<(usize, ColumnType)> = Vec::new();
    let mut plan = Vec::new();
    for a in aggs {
        let (fid, ty) = resolve(table, &a.field)?;
        let ok = match a.kind {
            AggKind::Count => true,
            k if k.is_histogram() => ty == ColumnType::Histogram,
            AggKind::First | AggKind::Last => {
                matches!(ty, ColumnType::F64 | ColumnType::I64 | ColumnType::Bool)
            }
            _ => matches!(ty, ColumnType::F64 | ColumnType::I64),
        };
        if !ok {
            return Err(invalid(format!(
                "{} of the {ty:?} field {:?}",
                a.kind.name(),
                a.field
            )));
        }
        if a.kind == AggKind::TimeWeightedAvg && *group_by != GroupBy::Series {
            return Err(invalid("time_weighted_avg needs one group per series"));
        }
        if a.kind == AggKind::Rate && width.is_none() && (q.t0 == i64::MIN || q.t1 == i64::MAX) {
            return Err(invalid("rate needs time_bucket or a bounded time range"));
        }
        // Histogram aggregates index the histogram fields; the others, the summarised ones.
        let list = if a.kind.is_histogram() {
            &mut hist_fields
        } else {
            &mut needed
        };
        let k = match list.iter().position(|&(f, _)| f == fid) {
            Some(k) => k,
            None => {
                list.push((fid, ty));
                list.len() - 1
            }
        };
        plan.push((a, k, ty));
    }
    let start_field = table
        .fields
        .iter()
        .position(|f| f.name == "start_time" && f.column_type == ColumnType::I64);
    if fill != Fill::None {
        let w = width.ok_or_else(|| invalid("fill needs a bucket"))?;
        if q.t0 == i64::MIN || q.t1 == i64::MAX {
            return Err(invalid("fill needs a bounded time range"));
        }
        if q.t0 <= q.t1
            && (bucket_of(q.t1, Some(w), 0) - bucket_of(q.t0, Some(w), 0)) / w >= MAX_FILLED_BUCKETS
        {
            return Err(invalid(format!(
                "fill would report over {MAX_FILLED_BUCKETS} buckets"
            )));
        }
    }
    if q.t0 > q.t1 {
        return Ok(Vec::new());
    }
    let counters = plan
        .iter()
        .any(|(a, ..)| matches!(a.kind, AggKind::Increase | AggKind::Rate));
    // Seconds per bucket, for rate.
    let per_second = db.precision().per_second() as f64;
    let span = match width {
        Some(w) => Some(w as f64 / per_second),
        None if q.t0 != i64::MIN && q.t1 != i64::MAX => {
            Some((q.t1 as f64 - q.t0 as f64 + 1.0) / per_second)
        }
        None => None,
    };
    let tags_of = |s: SeriesId| db.series_def(s).map(|d| d.tags.clone()).unwrap_or_default();
    // Groups: key -> (series if per series, tags, buckets).
    let mut groups: BTreeMap<Vec<String>, Group> = BTreeMap::new();
    for &s in series {
        if cancel() {
            return Err(cancelled());
        }
        let mut buckets = if needed.is_empty() {
            Buckets::new()
        } else {
            series_buckets(db, s, &needed, q.t0, q.t1, width, preds, counters)?
        };
        let tags = tags_of(s);
        let delta = tags
            .iter()
            .any(|(k, v)| k == TEMPORALITY_TAG && v == "delta");
        let hist = if hist_fields.is_empty() {
            HistBuckets::new()
        } else {
            let hf: Vec<usize> = hist_fields.iter().map(|&(f, _)| f).collect();
            let hw = HistWindow {
                t0: q.t0,
                t1: q.t1,
                width,
                start_field,
                delta,
            };
            hist_buckets(db, s, table, &hf, &hw, preds)?
        };
        if buckets.is_empty() && hist.is_empty() {
            continue;
        }
        if counters {
            counter_buckets(&mut buckets, delta);
        }
        match group_by {
            GroupBy::Series => {
                groups.insert(vec![format!("{s:020}")], (Some(s), tags, buckets, hist));
            }
            GroupBy::Tags(_) | GroupBy::All => {
                let keys: &[String] = match group_by {
                    GroupBy::Tags(k) => k,
                    _ => &[],
                };
                let values: Vec<String> = keys
                    .iter()
                    .map(|k| {
                        tags.iter()
                            .find(|(tk, _)| tk == k)
                            .map(|(_, v)| v.clone())
                            .unwrap_or_default()
                    })
                    .collect();
                let gtags = keys.iter().cloned().zip(values.iter().cloned()).collect();
                let g = groups
                    .entry(values)
                    .or_insert_with(|| (None, gtags, Buckets::new(), HistBuckets::new()));
                for (b, hs) in hist {
                    let acc =
                        g.3.entry(b)
                            .or_insert_with(|| vec![None; hist_fields.len()]);
                    for (a, h) in acc.iter_mut().zip(hs) {
                        match (a.as_mut(), h) {
                            (Some(a), Some(h)) => a.add(&h, 1.0),
                            (None, h) => *a = h,
                            (_, None) => {}
                        }
                    }
                }
                for (b, sums) in buckets {
                    let acc = g.2.entry(b).or_insert_with(|| {
                        needed.iter().map(|&(_, ty)| Summary::empty(ty)).collect()
                    });
                    for (a, s) in acc.iter_mut().zip(&sums) {
                        a.combine(s);
                    }
                }
            }
        }
    }
    groups
        .into_values()
        .map(|(series, tags, buckets, hist)| {
            emit(&plan, series, tags, &buckets, &hist, q, width, span, fill)
        })
        .collect()
}

/// Where histogram observations are counted: the range, the buckets, the table's
/// `start_time` field (OTLP reset times) and whether the series is a delta series.
struct HistWindow {
    t0: i64,
    t1: i64,
    width: Option<i64>,
    start_field: Option<usize>,
    delta: bool,
}

/// One series' histogram observations per bucket, for each of `fields`: a delta series' points
/// added up; a cumulative series' change from each point to the next (the later point alone
/// after a reset: a fall in count or a new reset time), counted in the later point's bucket.
/// Stale markers break the chain; the first point has nothing before it to differ from.
fn hist_buckets<I: Io, C: Clock>(
    db: &Db<I, C>,
    s: SeriesId,
    table: &TableDef,
    fields: &[usize],
    w: &HistWindow,
    preds: &[Pred],
) -> Result<HistBuckets> {
    // Columns: the histograms, then start_time, then the fields filters read.
    let mut read: Vec<(usize, ColumnType)> =
        fields.iter().map(|&f| (f, ColumnType::Histogram)).collect();
    let pos = |read: &mut Vec<(usize, ColumnType)>, f: usize| match read
        .iter()
        .position(|&(x, _)| x == f)
    {
        Some(i) => i,
        None => {
            read.push((f, table.fields[f].column_type));
            read.len() - 1
        }
    };
    let start_col = w.start_field.map(|f| pos(&mut read, f));
    let pred_cols: Vec<usize> = preds.iter().map(|p| pos(&mut read, p.field)).collect();
    let (ts, cols) = raw_series(db, s, &read, w.t0, w.t1)?;
    let mut out = HistBuckets::new();
    for (k, col) in cols.iter().take(fields.len()).enumerate() {
        let mut prev: Option<(Histogram, i64)> = None;
        for (i, &t) in ts.iter().enumerate() {
            if !preds
                .iter()
                .zip(&pred_cols)
                .all(|(p, &c)| passes(p, cols[c].get(i).as_ref()))
            {
                continue;
            }
            let Some(Value::Histogram(h)) = col.get(i) else {
                continue;
            };
            if h.is_stale() {
                prev = None;
                continue;
            }
            let start = match start_col.map(|c| cols[c].get(i)) {
                Some(Some(Value::I64(x))) => x,
                _ => 0,
            };
            let obs = if w.delta {
                Some(FloatHistogram::of(&h))
            } else {
                prev.as_ref().map(|(p, ps)| {
                    let mut x = FloatHistogram::of(&h);
                    let restarted = *ps != 0 && start != 0 && *ps != start;
                    if h.count >= p.count && !restarted {
                        x.add(&FloatHistogram::of(p), -1.0);
                    }
                    x
                })
            };
            if let Some(obs) = obs {
                let slot = &mut out
                    .entry(bucket_of(t, w.width, w.t0))
                    .or_insert_with(|| vec![None; fields.len()])[k];
                match slot {
                    Some(a) => a.add(&obs, 1.0),
                    None => *slot = Some(obs),
                }
            }
            prev = Some((*h, start));
        }
    }
    Ok(out)
}

/// The start of the bucket of `ts` (`t0` without buckets).
fn bucket_of(ts: i64, width: Option<i64>, t0: i64) -> i64 {
    match width {
        Some(w) => ts.div_euclid(w).saturating_mul(w),
        None => t0,
    }
}

/// One series' summaries per bucket, from time-ordered, non-overlapping pieces.
#[allow(clippy::too_many_arguments)]
fn series_buckets<I: Io, C: Clock>(
    db: &Db<I, C>,
    s: SeriesId,
    fields: &[(usize, ColumnType)],
    t0: i64,
    t1: i64,
    width: Option<i64>,
    preds: &[Pred],
    counters: bool,
) -> Result<Buckets> {
    let bucket = |ts: i64| bucket_of(ts, width, t0);
    let src = db.sources(s, t0, t1)?;
    // Field filters need every row: no block is summarised as a whole.
    let filtered = !preds.is_empty();
    let alone = match filtered {
        true => vec![false; src.blocks.len()],
        false => standalone(&src, t0, t1, |a, b| bucket(a) == bucket(b)),
    };
    // Version 1 blocks store no increase: counters decode them.
    let alone: Vec<bool> = alone
        .into_iter()
        .zip(&src.blocks)
        .map(|(a, e)| a && !(counters && e.meta.version < 2))
        .collect();
    // Blocks that overlap no other data but span buckets or the range's edge: decoded once and
    // summarised per bucket, column by column.
    let isolated = match filtered {
        true => vec![false; src.blocks.len()],
        false => standalone(&src, i64::MIN, i64::MAX, |_, _| true),
    };
    // (start, bucket, summaries)
    let mut pieces: Vec<(i64, i64, Vec<Summary>)> = Vec::new();
    let mut rest: Vec<IndexEntry> = Vec::new();
    let mut boundaries: Vec<i64> = Vec::new();
    for ((e, &a), &iso) in src.blocks.iter().zip(&alone).zip(&isolated) {
        if iso && !a {
            let block = db.read_block_fields(e, &field_ids(fields))?;
            block_pieces(&block, fields, t0, t1, bucket, &mut pieces);
            // Merged rows cannot lie on both sides of such a block within one bucket (it spans
            // buckets or the range's edge); the cut is a guard should that rule change.
            boundaries.push(e.meta.t_min);
        } else if a {
            let sums = fields
                .iter()
                .map(|&(f, ty)| {
                    e.meta
                        .columns
                        .iter()
                        .find(|c| usize::from(c.field_id) == f)
                        .map_or_else(|| Summary::empty(ty), |c| c.summary)
                })
                .collect();
            pieces.push((e.meta.t_min, bucket(e.meta.t_min), sums));
            boundaries.push(e.meta.t_min);
        } else {
            rest.push(e.clone());
        }
    }
    boundaries.sort_unstable();
    let mut rows = db.merge_rows(s, &rest, src.head, t0, t1)?;
    if filtered {
        rows.retain(|r| {
            preds
                .iter()
                .all(|p| passes(p, r.values.get(p.field).and_then(Option::as_ref)))
        });
    }
    // Cut the merged rows into runs within one bucket that no standalone block interrupts.
    let (mut start, mut cb) = (0, 0);
    for i in 0..=rows.len() {
        let cut = match rows.get(i) {
            None => true,
            Some(r) => {
                let mut crossed = false;
                while cb < boundaries.len() && boundaries[cb] < r.ts {
                    crossed = true;
                    cb += 1;
                }
                i > start && (crossed || bucket(r.ts) != bucket(rows[start].ts))
            }
        };
        if cut && i > start {
            let run = &rows[start..i];
            let sums = fields
                .iter()
                .map(|&(f, ty)| summarize(run, f, ty))
                .collect();
            pieces.push((run[0].ts, bucket(run[0].ts), sums));
            start = i;
        }
    }
    pieces.sort_by_key(|p| p.0);
    let mut out = Buckets::new();
    for (_, b, sums) in pieces {
        let acc = out
            .entry(b)
            .or_insert_with(|| fields.iter().map(|&(_, ty)| Summary::empty(ty)).collect());
        for (a, s) in acc.iter_mut().zip(&sums) {
            a.append(s);
        }
    }
    out.retain(|_, sums| sums.iter().any(|s| s.count > 0));
    Ok(out)
}

/// A counter's increase from `a` to the next value `b`: a fall is a restart from zero.
fn step(a: f64, b: f64) -> f64 {
    if b >= a { b - a } else { b }
}

/// One series' buckets, ready for increase and rate: a delta series' increase is its sum; a
/// cumulative series' bucket gains the step from the previous bucket's last value to its first.
fn counter_buckets(buckets: &mut Buckets, delta: bool) {
    let n = buckets.values().next().map_or(0, Vec::len);
    let mut prev: Vec<Option<f64>> = vec![None; n];
    for sums in buckets.values_mut() {
        for (s, p) in sums.iter_mut().zip(prev.iter_mut()) {
            if s.count == 0 {
                continue;
            }
            let (first, last, sum, increase) = match &mut s.stats {
                Stats::F64 {
                    first,
                    last,
                    sum,
                    increase,
                    ..
                } => (*first, *last, *sum, increase),
                Stats::I64 {
                    first,
                    last,
                    sum,
                    increase,
                    ..
                } => (*first as f64, *last as f64, *sum as f64, increase),
                _ => continue,
            };
            if delta {
                *increase = sum;
                continue;
            }
            if let Some(a) = *p
                && !first.is_nan()
            {
                *increase += step(a, first);
            }
            *p = (!last.is_nan()).then_some(last);
        }
    }
}

/// Appends the pieces of `block` in `[t0, t1]`: one per bucket, summarised per field straight
/// from the columns.
fn block_pieces(
    block: &Block,
    fields: &[(usize, ColumnType)],
    t0: i64,
    t1: i64,
    bucket: impl Fn(i64) -> i64,
    pieces: &mut Vec<(i64, i64, Vec<Summary>)>,
) {
    let ts = &block.timestamps;
    let (lo, hi) = (
        ts.partition_point(|&t| t < t0),
        ts.partition_point(|&t| t <= t1),
    );
    // Runs of rows in one bucket (`bucket` is monotone, so each run is contiguous).
    let mut runs = Vec::new();
    let mut a = lo;
    while a < hi {
        let b = bucket(ts[a]);
        let end = a + ts[a..hi].partition_point(|&t| bucket(t) == b);
        runs.push((a, end, b));
        a = end;
    }
    let mut sums: Vec<Vec<Summary>> = runs
        .iter()
        .map(|_| Vec::with_capacity(fields.len()))
        .collect();
    for &(f, ty) in fields {
        let col = block.columns.iter().find(|c| usize::from(c.field_id) == f);
        let Some(col) = col else {
            sums.iter_mut().for_each(|s| s.push(Summary::empty(ty)));
            continue;
        };
        match &col.validity {
            None => {
                for (s, &(a, b, _)) in sums.iter_mut().zip(&runs) {
                    s.push(Summary::compute(&ts[a..b], &slice(&col.values, a..b)));
                }
            }
            Some(valid) => {
                // Index of row `lo` among the stored (valid) values.
                let mut k = valid[..lo].iter().filter(|&&v| v).count();
                for (s, &(a, b, _)) in sums.iter_mut().zip(&runs) {
                    let vts: Vec<i64> = (a..b).filter(|&i| valid[i]).map(|i| ts[i]).collect();
                    s.push(Summary::compute(
                        &vts,
                        &slice(&col.values, k..k + vts.len()),
                    ));
                    k += vts.len();
                }
            }
        }
    }
    for ((a, _, b), s) in runs.into_iter().zip(sums) {
        pieces.push((ts[a], b, s));
    }
}

/// A copy of `values[r]`.
fn slice(values: &Values, r: std::ops::Range<usize>) -> Values {
    match values {
        Values::F64(v) => Values::F64(v[r].to_vec()),
        Values::I64(v) => Values::I64(v[r].to_vec()),
        Values::Bool(v) => Values::Bool(v[r].to_vec()),
        Values::Str(v) => Values::Str(v[r].to_vec()),
        Values::Histogram(v) => Values::Histogram(v[r].to_vec()),
    }
}

/// The summary of field `f` over merged rows.
fn summarize(rows: &[Row], f: usize, ty: ColumnType) -> Summary {
    let mut ts = Vec::new();
    macro_rules! collect {
        ($variant:ident, $values:ident) => {{
            let mut v = Vec::new();
            for r in rows {
                if let Some(Some(Value::$variant(x))) = r.values.get(f) {
                    ts.push(r.ts);
                    v.push(x.clone());
                }
            }
            Values::$values(v)
        }};
    }
    let values = match ty {
        ColumnType::F64 => collect!(F64, F64),
        ColumnType::I64 => collect!(I64, I64),
        ColumnType::Bool => collect!(Bool, Bool),
        ColumnType::Str => collect!(Str, Str),
        ColumnType::Histogram => {
            let mut v = Vec::new();
            for r in rows {
                if let Some(Some(Value::Histogram(x))) = r.values.get(f) {
                    ts.push(r.ts);
                    v.push((**x).clone());
                }
            }
            Values::Histogram(v)
        }
    };
    Summary::compute(&ts, &values)
}

/// Output column names and types of one aggregate.
fn columns_of(a: &Agg, ty: ColumnType) -> Vec<(String, ColumnType)> {
    let f = &a.field;
    let one = |kind: &str, t| vec![(format!("{kind}({f})"), t)];
    match a.kind {
        AggKind::Count => one("count", ColumnType::I64),
        AggKind::HistogramQuantile(q) => {
            vec![(format!("histogram_quantile({}, {f})", q.0), ColumnType::F64)]
        }
        AggKind::HistogramFraction(lo, hi) => vec![(
            format!("histogram_fraction({}, {}, {f})", lo.0, hi.0),
            ColumnType::F64,
        )],
        AggKind::HistogramCount | AggKind::HistogramSum | AggKind::HistogramAvg => {
            one(a.kind.name(), ColumnType::F64)
        }
        AggKind::Avg | AggKind::TimeWeightedAvg | AggKind::Increase | AggKind::Rate => {
            one(a.kind.name(), ColumnType::F64)
        }
        AggKind::Sum | AggKind::Min | AggKind::Max | AggKind::First | AggKind::Last => {
            one(a.kind.name(), ty)
        }
        AggKind::M4 => ["first", "last", "min", "max"]
            .iter()
            .map(|k| (format!("{k}({f})"), ty))
            .chain(
                ["time_first", "time_last", "time_min", "time_max"]
                    .iter()
                    .map(|k| (format!("{k}({f})"), ColumnType::I64)),
            )
            .collect(),
    }
}

/// The values of one aggregate for one bucket (one per output column).
fn values_of(kind: AggKind, s: &Summary, span: Option<f64>) -> Result<Vec<Option<Value>>> {
    let none = s.count == 0;
    let per_second = |x: f64| span.filter(|&d| d > 0.0).map(|d| Value::F64(x / d));
    let ts = |t: i64| (!none).then_some(Value::I64(t));
    let span = s.t_last.wrapping_sub(s.t_first) as u64 as f64;
    Ok(match (kind, s.stats) {
        (AggKind::Count, _) => vec![Some(Value::I64(i64::from(s.count)))],
        (
            _,
            Stats::F64 {
                nans,
                sum,
                min,
                max,
                first,
                last,
                t_min,
                t_max,
                integral,
                increase,
            },
        ) => {
            let real = s.count - nans;
            let f = |x: f64| (!none).then_some(Value::F64(x));
            let finite = |x: f64| (!x.is_nan()).then_some(Value::F64(x));
            match kind {
                AggKind::Sum => vec![(real > 0).then_some(Value::F64(sum))],
                AggKind::Avg => vec![(real > 0).then(|| Value::F64(sum / f64::from(real)))],
                AggKind::Min => vec![finite(min)],
                AggKind::Max => vec![finite(max)],
                AggKind::First => vec![f(first)],
                AggKind::Last => vec![f(last)],
                AggKind::TimeWeightedAvg => {
                    vec![(real > 0 && span > 0.0).then(|| Value::F64(integral / span))]
                }
                AggKind::Increase => vec![(real > 0).then_some(Value::F64(increase))],
                AggKind::Rate => vec![(real > 0).then(|| per_second(increase)).flatten()],
                AggKind::M4 => vec![
                    f(first),
                    f(last),
                    finite(min),
                    finite(max),
                    ts(s.t_first),
                    ts(s.t_last),
                    (!min.is_nan()).then_some(Value::I64(t_min)),
                    (!max.is_nan()).then_some(Value::I64(t_max)),
                ],
                AggKind::Count
                | AggKind::HistogramCount
                | AggKind::HistogramSum
                | AggKind::HistogramAvg
                | AggKind::HistogramQuantile(_)
                | AggKind::HistogramFraction(..) => unreachable!(),
            }
        }
        (
            _,
            Stats::I64 {
                sum,
                min,
                max,
                first,
                last,
                t_min,
                t_max,
                integral,
                increase,
            },
        ) => {
            let i = |x: i64| (!none).then_some(Value::I64(x));
            match kind {
                AggKind::Sum if none => vec![None],
                AggKind::Sum => vec![Some(Value::I64(
                    i64::try_from(sum).map_err(|_| invalid("integer sum overflows i64"))?,
                ))],
                AggKind::Avg => vec![(!none).then(|| Value::F64(sum as f64 / f64::from(s.count)))],
                AggKind::Min => vec![i(min)],
                AggKind::Max => vec![i(max)],
                AggKind::First => vec![i(first)],
                AggKind::Last => vec![i(last)],
                AggKind::TimeWeightedAvg => {
                    vec![(!none && span > 0.0).then(|| Value::F64(integral / span))]
                }
                AggKind::Increase => vec![(!none).then_some(Value::F64(increase))],
                AggKind::Rate => vec![(!none).then(|| per_second(increase)).flatten()],
                AggKind::M4 => vec![
                    i(first),
                    i(last),
                    i(min),
                    i(max),
                    ts(s.t_first),
                    ts(s.t_last),
                    ts(t_min),
                    ts(t_max),
                ],
                AggKind::Count
                | AggKind::HistogramCount
                | AggKind::HistogramSum
                | AggKind::HistogramAvg
                | AggKind::HistogramQuantile(_)
                | AggKind::HistogramFraction(..) => unreachable!(),
            }
        }
        (AggKind::First, Stats::Bool { first, .. }) => vec![(!none).then_some(Value::Bool(first))],
        (AggKind::Last, Stats::Bool { last, .. }) => vec![(!none).then_some(Value::Bool(last))],
        (kind, _) => return Err(invalid(format!("{} is not defined here", kind.name()))),
    })
}

/// One group's batch.
#[allow(clippy::too_many_arguments)]
fn emit(
    plan: &[(&Agg, usize, ColumnType)],
    series: Option<SeriesId>,
    tags: Vec<(String, String)>,
    buckets: &Buckets,
    hist: &HistBuckets,
    q: &Query,
    width: Option<i64>,
    span: Option<f64>,
    fill: Fill,
) -> Result<RecordBatch> {
    let starts: Vec<i64> = match (fill, width) {
        (Fill::None, _) | (_, None) => buckets
            .keys()
            .chain(hist.keys())
            .copied()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect(),
        (_, Some(w)) => {
            let (b0, b1) = (bucket_of(q.t0, Some(w), 0), bucket_of(q.t1, Some(w), 0));
            let n = (b1 - b0) / w + 1;
            (0..n).map(|k| b0 + k * w).collect()
        }
    };
    let present: Vec<bool> = starts
        .iter()
        .map(|b| buckets.contains_key(b) || hist.contains_key(b))
        .collect();
    let (mut names, mut columns) = (Vec::new(), Vec::new());
    for &(a, k, ty) in plan {
        let cols = columns_of(a, ty);
        let mut arrays: Vec<Array> = cols.iter().map(|&(_, t)| Array::new(t)).collect();
        for b in &starts {
            if a.kind.is_histogram() {
                let h = hist.get(b).and_then(|hs| hs[k].as_ref());
                arrays[0].push(h.and_then(|h| hist_value(a.kind, h)));
                continue;
            }
            match buckets.get(b) {
                Some(sums) => {
                    for (arr, v) in arrays.iter_mut().zip(values_of(a.kind, &sums[k], span)?) {
                        arr.push(v);
                    }
                }
                None => arrays.iter_mut().for_each(|arr| arr.push(None)),
            }
        }
        for ((name, _), arr) in cols.into_iter().zip(arrays) {
            names.push(name);
            columns.push(fill_gaps(arr, &starts, &present, fill));
        }
    }
    Ok(RecordBatch {
        series,
        tags,
        ts: starts,
        names,
        columns,
    })
}

/// A histogram aggregate's value (null where it is undefined, such as a quantile of nothing).
fn hist_value(kind: AggKind, h: &FloatHistogram) -> Option<Value> {
    let x = match kind {
        AggKind::HistogramCount => h.count,
        AggKind::HistogramSum => h.sum,
        AggKind::HistogramAvg => h.sum / h.count,
        AggKind::HistogramQuantile(q) => h.quantile(q.0),
        AggKind::HistogramFraction(lo, hi) => h.fraction(lo.0, hi.0),
        _ => return None,
    };
    (!x.is_nan()).then_some(Value::F64(x))
}

/// Fills the rows of buckets without data.
fn fill_gaps(arr: Array, starts: &[i64], present: &[bool], fill: Fill) -> Array {
    if matches!(fill, Fill::None | Fill::Null) || present.iter().all(|&p| p) {
        return arr;
    }
    let n = starts.len();
    let mut out = Array::new(arr.values.column_type());
    match fill {
        Fill::Locf => {
            let mut prev = None;
            for (i, &here) in present.iter().enumerate() {
                let v = if here { arr.get(i) } else { prev.clone() };
                prev = v.clone();
                out.push(v);
            }
        }
        Fill::Linear => {
            let num = |i: usize| match arr.get(i) {
                Some(Value::F64(x)) if present[i] && !x.is_nan() => Some(x),
                _ => None,
            };
            let is_float = matches!(arr.values, Values::F64(_));
            // next[i]: the first bucket at or after i with a value.
            let mut next = vec![None; n + 1];
            for i in (0..n).rev() {
                next[i] = if num(i).is_some() {
                    Some(i)
                } else {
                    next[i + 1]
                };
            }
            let mut last: Option<usize> = None;
            for i in 0..n {
                if present[i] || !is_float {
                    out.push(if present[i] { arr.get(i) } else { None });
                    if num(i).is_some() {
                        last = Some(i);
                    }
                    continue;
                }
                let v = match (last, next[i]) {
                    (Some(a), Some(b)) => {
                        let (xa, xb) = (num(a).unwrap_or(0.0), num(b).unwrap_or(0.0));
                        let f = (starts[i] - starts[a]) as f64 / (starts[b] - starts[a]) as f64;
                        Some(Value::F64(xa + (xb - xa) * f))
                    }
                    _ => None,
                };
                out.push(v);
            }
        }
        Fill::None | Fill::Null => unreachable!(),
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cmp::Ordering::{Equal, Greater, Less};

    #[test]
    fn integers_compare_with_floats_exactly() {
        let big = 1_i64 << 53;
        // 2^53 + 1 is not a float: it is above 2^53 and below 2^53 + 2.
        assert_eq!(cmp_int_float(big + 1, big as f64), Some(Greater));
        assert_eq!(cmp_int_float(big + 1, (big + 2) as f64), Some(Less));
        assert_eq!(cmp_int_float(big, big as f64), Some(Equal));
        assert_eq!(cmp_int_float(3, 3.5), Some(Less));
        assert_eq!(cmp_int_float(4, 3.5), Some(Greater));
        assert_eq!(cmp_int_float(-3, -3.5), Some(Greater));
        assert_eq!(cmp_int_float(-4, -3.5), Some(Less));
        assert_eq!(
            cmp_int_float(i64::MAX, 9_223_372_036_854_775_808.0),
            Some(Less)
        );
        assert_eq!(
            cmp_int_float(i64::MIN, -9_223_372_036_854_775_808.0),
            Some(Equal)
        );
        assert_eq!(cmp_int_float(i64::MIN, -1e19), Some(Greater));
        assert_eq!(cmp_int_float(0, f64::INFINITY), Some(Less));
        assert_eq!(cmp_int_float(0, f64::NEG_INFINITY), Some(Greater));
        assert_eq!(cmp_int_float(0, f64::NAN), None);
    }

    #[test]
    fn null_and_nan_fail() {
        let p = |op, value| Pred {
            field: 0,
            op,
            value,
        };
        assert!(!passes(&p(CmpOp::Ne, Value::F64(1.0)), None));
        assert!(passes(
            &p(CmpOp::Ne, Value::F64(1.0)),
            Some(&Value::F64(f64::NAN))
        ));
        assert!(!passes(
            &p(CmpOp::Ge, Value::F64(1.0)),
            Some(&Value::F64(f64::NAN))
        ));
        assert!(passes(
            &p(CmpOp::Gt, Value::F64(90.0)),
            Some(&Value::I64(91))
        ));
        assert!(!passes(
            &p(CmpOp::Gt, Value::I64(91)),
            Some(&Value::F64(91.0))
        ));
        assert!(passes(
            &p(CmpOp::Lt, Value::Str("b".into())),
            Some(&Value::Str("a".into()))
        ));
    }
}
