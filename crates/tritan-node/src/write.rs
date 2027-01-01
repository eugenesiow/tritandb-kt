//! Writes: the point-by-point writer, columnar writes from typed arrays, and Arrow IPC.

use crate::result::{Param, i64_of};
use crate::{Job, engine_err, fail, invalid, job};
use napi::bindgen_prelude::*;
use napi_derive::napi;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, MutexGuard};
use tritan::{ColumnSlice, ColumnType, FieldColumn, Value};
use tritan_server::arrow::{ArrowColumn, ArrowType, read};
use tritan_sql::handle::Shared;
use tritan_sql::ingest::{convert_ts, ensure_schema, type_name};
use tritan_sql::timefmt::parse_rfc3339;

/// Largest integer a JS number holds exactly.
const SAFE: f64 = 9_007_199_254_740_991.0;

/// A time: a bigint in database units, or an RFC 3339 string.
fn time_of(t: Either<BigInt, String>, per_second: i64) -> Result<i64> {
    match t {
        Either::A(b) => i64_of(&b),
        Either::B(s) => parse_time(&s, per_second),
    }
}

fn parse_time(s: &str, per_second: i64) -> Result<i64> {
    parse_rfc3339(s, per_second).ok_or_else(|| invalid(format!("not an RFC 3339 time: {s:?}")))
}

/// A value for a field of type `ty`: a JS number may fill an i64 field when it is a safe
/// integer; a histogram field takes the histogram's JSON (JavaScript sends objects as JSON
/// text); otherwise the types must agree.
fn field_value(name: &str, ty: ColumnType, p: Param) -> Result<Value> {
    let v = crate::result::value_of(p)?;
    Ok(match (ty, v) {
        (ColumnType::Histogram, Value::Str(s)) => Value::from(
            tritan_sql::histogram_from_json(&s)
                .map_err(|e| invalid(format!("field {name:?}: {e}")))?,
        ),
        (ColumnType::I64, Value::F64(x)) => {
            if x.fract() != 0.0 || x.abs() > SAFE {
                return Err(invalid(format!(
                    "field {name:?} is i64: {x} is not a safe integer (pass a bigint)"
                )));
            }
            Value::I64(x as i64)
        }
        (ty, v) if v.column_type() == ty => v,
        (ty, v) => {
            return Err(invalid(format!(
                "field {name:?} is {}, got {}",
                type_name(ty),
                type_name(v.column_type())
            )));
        }
    })
}

struct State {
    w: tritan::Writer,
    /// Field name -> (position, type), per table, as last read from the catalog.
    fields: HashMap<String, HashMap<String, (usize, ColumnType)>>,
}

fn fields_of(sh: &Shared, table: &str) -> Result<HashMap<String, (usize, ColumnType)>> {
    let def = sh
        .db
        .table(table)
        .map_err(engine_err)?
        .ok_or_else(|| invalid(format!("no table {table:?}")))?;
    Ok(def
        .fields
        .into_iter()
        .enumerate()
        .map(|(i, f)| (f.name, (i, f.column_type)))
        .collect())
}

/// Buffers points and commits them as one atomic batch (wrapped by `Writer` in JavaScript).
#[napi]
pub struct NativeWriter {
    sh: Arc<Shared>,
    state: Arc<Mutex<State>>,
}

impl NativeWriter {
    pub(crate) fn new(sh: Arc<Shared>) -> NativeWriter {
        let w = sh.db.writer();
        NativeWriter {
            sh,
            state: Arc::new(Mutex::new(State {
                w,
                fields: HashMap::new(),
            })),
        }
    }
}

fn lock(m: &Mutex<State>) -> Result<MutexGuard<'_, State>> {
    m.lock()
        .map_err(|_| fail("TRITAN_INTERNAL", "writer lock poisoned"))
}

#[napi]
impl NativeWriter {
    /// Buffers a point. `time` is a bigint in database units or an RFC 3339 string; fields
    /// not given are null.
    #[napi]
    pub fn append(
        &self,
        table: String,
        tags: Option<HashMap<String, String>>,
        time: Either<BigInt, String>,
        fields: HashMap<String, Option<Param>>,
    ) -> Result<()> {
        let ts = time_of(time, self.sh.per_second())?;
        let mut st = lock(&self.state)?;
        let State { w, fields: known } = &mut *st;
        if !known.contains_key(&table) {
            known.insert(table.clone(), fields_of(&self.sh, &table)?);
        }
        let mut row: Vec<Option<Value>> = Vec::new();
        for (name, v) in fields {
            let mut at = known.get(&table).and_then(|p| p.get(&name)).copied();
            if at.is_none() {
                // Added since this writer looked?
                known.insert(table.clone(), fields_of(&self.sh, &table)?);
                at = known.get(&table).and_then(|p| p.get(&name)).copied();
            }
            let (at, ty) =
                at.ok_or_else(|| invalid(format!("table {table:?} has no field {name:?}")))?;
            if row.len() <= at {
                row.resize(at + 1, None);
            }
            row[at] = v.map(|p| field_value(&name, ty, p)).transpose()?;
        }
        let tags: Vec<(&str, &str)> = tags
            .iter()
            .flatten()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        w.append(&table, &tags, ts, &row).map_err(engine_err)
    }

    /// Commits the buffered points atomically and durably (as the database's sync mode says);
    /// resolves to the commit's log sequence number.
    #[napi]
    pub fn commit(&self) -> AsyncTask<Job<f64>> {
        let state = Arc::clone(&self.state);
        job(move || {
            let lsn = lock(&state)?.w.commit().map_err(engine_err)?;
            Ok(lsn as f64)
        })
    }

    /// Discards the buffered points.
    #[napi]
    pub fn rollback(&self) -> Result<()> {
        lock(&self.state)?.w.rollback();
        Ok(())
    }

    /// Points buffered.
    #[napi(getter)]
    pub fn length(&self) -> Result<u32> {
        Ok(u32::try_from(lock(&self.state)?.w.len()).unwrap_or(u32::MAX))
    }
}

/// One column of a columnar write; exactly one value field is set. `time` holds RFC 3339
/// strings for a time column given as text. `nulls` marks null rows with 1.
#[napi(object)]
pub struct Column {
    /// The column name.
    pub name: String,
    /// Floats.
    pub f64: Option<Float64Array>,
    /// Integers, or times in database units.
    pub i64: Option<BigInt64Array>,
    /// Booleans, 0 or 1.
    pub bool: Option<Uint8Array>,
    /// Strings.
    pub str: Option<Vec<String>>,
    /// Strings, dictionary-encoded: the distinct values...
    pub dict: Option<Vec<String>>,
    /// ...and each row's index into them.
    pub codes: Option<Uint32Array>,
    /// Times as RFC 3339 strings.
    pub time: Option<Vec<String>>,
    /// 1 where the row is null.
    pub nulls: Option<Uint8Array>,
}

/// A column's values, borrowed where the source allows.
enum Vals<'a> {
    F64(&'a [f64]),
    I64(&'a [i64]),
    Bool(Vec<bool>),
    Str(Vec<&'a str>),
}

impl Vals<'_> {
    fn len(&self) -> usize {
        match self {
            Vals::F64(v) => v.len(),
            Vals::I64(v) => v.len(),
            Vals::Bool(v) => v.len(),
            Vals::Str(v) => v.len(),
        }
    }

    fn column_type(&self) -> ColumnType {
        match self {
            Vals::F64(_) => ColumnType::F64,
            Vals::I64(_) => ColumnType::I64,
            Vals::Bool(_) => ColumnType::Bool,
            Vals::Str(_) => ColumnType::Str,
        }
    }

    fn slice(&self) -> ColumnSlice<'_> {
        match self {
            Vals::F64(v) => ColumnSlice::F64(v),
            Vals::I64(v) => ColumnSlice::I64(v),
            Vals::Bool(v) => ColumnSlice::Bool(v),
            Vals::Str(v) => ColumnSlice::Str(v),
        }
    }
}

/// A named column with optional validity (`true` = present).
struct Col<'a> {
    name: &'a str,
    vals: Vals<'a>,
    valid: Option<Vec<bool>>,
}

/// Buffers `cols` for `table` in `w`: `tags` name the tag columns (strings, no nulls), `ts` is
/// the time column (in database units), every other column is a field. Missing fields are
/// created first. The caller commits.
fn append(
    sh: &Shared,
    w: &mut tritan::Writer,
    table: &str,
    cols: &[Col<'_>],
    tags: &[String],
    ts: &[i64],
) -> Result<u32> {
    let n = ts.len();
    let mut tag_cols: Vec<(&str, &[&str])> = Vec::with_capacity(tags.len());
    for t in tags {
        let c = cols
            .iter()
            .find(|c| c.name == t)
            .ok_or_else(|| invalid(format!("no column {t:?} in the data")))?;
        if c.valid.as_ref().is_some_and(|v| v.iter().any(|ok| !ok)) {
            return Err(invalid(format!("tag column {t:?} has nulls")));
        }
        match &c.vals {
            Vals::Str(v) => tag_cols.push((t.as_str(), v.as_slice())),
            _ => return Err(invalid(format!("tag column {t:?} must hold strings"))),
        }
    }
    let fields: Vec<&Col<'_>> = cols
        .iter()
        .filter(|c| !tags.iter().any(|t| t == c.name))
        .collect();
    for c in &fields {
        if c.vals.len() != n || c.valid.as_ref().is_some_and(|v| v.len() != n) {
            return Err(invalid(format!(
                "column {:?} has {} rows, the time column {n}",
                c.name,
                c.vals.len()
            )));
        }
    }
    let want: Vec<(String, ColumnType)> = fields
        .iter()
        .map(|c| (c.name.to_owned(), c.vals.column_type()))
        .collect();
    ensure_schema(&sh.db, &[(table.to_owned(), want)]).map_err(engine_err)?;
    let field_cols: Vec<FieldColumn<'_>> = fields
        .iter()
        .map(|c| FieldColumn {
            name: c.name,
            values: c.vals.slice(),
            validity: c.valid.as_deref(),
        })
        .collect();
    tritan_sql::ingest::append_columns(&sh.db, w, table, &tag_cols, ts, &field_cols)
        .map_err(engine_err)?;
    u32::try_from(n).map_err(|_| invalid("too many rows for one write"))
}

pub(crate) fn write_columns(
    sh: &Arc<Shared>,
    table: String,
    columns: Vec<Column>,
    tags: Vec<String>,
    time: String,
) -> Result<AsyncTask<Job<u32>>> {
    let sh = Arc::clone(sh);
    Ok(job(move || {
        let ps = sh.per_second();
        let t = columns
            .iter()
            .find(|c| c.name == time)
            .ok_or_else(|| invalid(format!("no column {time:?} in the data")))?;
        if t.nulls.as_ref().is_some_and(|v| v.iter().any(|&x| x != 0)) {
            return Err(invalid(format!("time column {time:?} has nulls")));
        }
        let parsed: Vec<i64>;
        let ts: &[i64] = match (&t.i64, &t.time) {
            (Some(v), _) => v,
            (None, Some(s)) => {
                parsed = s.iter().map(|x| parse_time(x, ps)).collect::<Result<_>>()?;
                &parsed
            }
            _ => {
                return Err(invalid(format!(
                    "time column {time:?}: expected times (bigints, numbers, Dates or strings)"
                )));
            }
        };
        let mut cols = Vec::with_capacity(columns.len());
        for c in columns.iter().filter(|c| c.name != time) {
            let vals = if let Some(v) = &c.f64 {
                Vals::F64(v)
            } else if let Some(v) = &c.i64 {
                Vals::I64(v)
            } else if let Some(v) = &c.bool {
                Vals::Bool(v.iter().map(|&x| x != 0).collect())
            } else if let Some(v) = &c.str {
                Vals::Str(v.iter().map(String::as_str).collect())
            } else if let (Some(d), Some(codes)) = (&c.dict, &c.codes) {
                Vals::Str(
                    codes
                        .iter()
                        .map(|&i| {
                            d.get(i as usize).map(String::as_str).ok_or_else(|| {
                                invalid(format!("column {:?}: bad dictionary code", c.name))
                            })
                        })
                        .collect::<Result<_>>()?,
                )
            } else {
                return Err(invalid(format!("column {:?} has no values", c.name)));
            };
            let valid = c
                .nulls
                .as_ref()
                .filter(|v| v.iter().any(|&x| x != 0))
                .map(|v| v.iter().map(|&x| x == 0).collect());
            cols.push(Col {
                name: &c.name,
                vals,
                valid,
            });
        }
        let mut w = sh.db.writer();
        let n = append(&sh, &mut w, &table, &cols, &tags, ts)?;
        w.commit().map_err(engine_err)?;
        Ok(n)
    }))
}

pub(crate) fn write_ipc(
    sh: &Arc<Shared>,
    table: String,
    data: Uint8Array,
    tags: Vec<String>,
    time: String,
) -> AsyncTask<Job<u32>> {
    let sh = Arc::clone(sh);
    job(move || {
        let ps = sh.per_second();
        let (fields, batches) = read::stream(&data).ok_or_else(|| {
            invalid(
                "not an Arrow IPC stream this version reads (int64, float64, bool, utf8 and \
                 UTC timestamp columns, without compression or dictionaries)",
            )
        })?;
        let t_at = fields
            .iter()
            .position(|f| f.0 == time)
            .ok_or_else(|| invalid(format!("no column {time:?} in the data")))?;
        let mut w = sh.db.writer();
        let mut total = 0u32;
        let mut done = false;
        for batch in &batches {
            let ts: Vec<i64> = match (&fields[t_at].1, &batch[t_at]) {
                (ArrowType::Timestamp(from), ArrowColumn::I64(v, ok)) => {
                    if ok.iter().any(|x| !x) {
                        return Err(invalid(format!("time column {time:?} has nulls")));
                    }
                    v.iter()
                        .map(|&t| {
                            convert_ts(t, *from, ps)
                                .ok_or_else(|| invalid("timestamp out of range"))
                        })
                        .collect::<Result<_>>()?
                }
                (ArrowType::Int64, ArrowColumn::I64(v, _)) => v.clone(),
                _ => {
                    return Err(invalid(format!(
                        "time column {time:?}: expected int64 (database units) or a UTC timestamp"
                    )));
                }
            };
            let cols: Vec<Col<'_>> = fields
                .iter()
                .zip(batch)
                .enumerate()
                .filter(|(i, _)| *i != t_at)
                .map(|(_, (f, c))| {
                    let (vals, ok) = match c {
                        ArrowColumn::F64(v, ok) => (Vals::F64(v), ok),
                        ArrowColumn::I64(v, ok) => (Vals::I64(v), ok),
                        ArrowColumn::Bool(v, ok) => (Vals::Bool(v.clone()), ok),
                        ArrowColumn::Str(v, ok) => {
                            (Vals::Str(v.iter().map(String::as_str).collect()), ok)
                        }
                    };
                    Col {
                        name: &f.0,
                        vals,
                        valid: ok.iter().any(|x| !x).then(|| ok.clone()),
                    }
                })
                .collect();
            total = total.saturating_add(append(&sh, &mut w, &table, &cols, &tags, &ts)?);
            done = true;
        }
        if !done {
            // An empty stream still creates the table's fields.
            let cols: Vec<Col<'_>> = fields
                .iter()
                .enumerate()
                .filter(|(i, _)| *i != t_at)
                .map(|(_, f)| Col {
                    name: &f.0,
                    vals: match f.1 {
                        ArrowType::Float64 => Vals::F64(&[]),
                        ArrowType::Bool => Vals::Bool(Vec::new()),
                        ArrowType::Utf8 => Vals::Str(Vec::new()),
                        _ => Vals::I64(&[]),
                    },
                    valid: None,
                })
                .collect();
            append(&sh, &mut w, &table, &cols, &tags, &[])?;
        }
        w.commit().map_err(engine_err)?;
        Ok(total)
    })
}
