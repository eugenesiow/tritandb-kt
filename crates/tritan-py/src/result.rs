//! Query results as Arrow record batches, handed to Python through the Arrow PyCapsule stream
//! protocol.
//!
//! A result is one flat table, as the server's SQL output (`/api/v1/sql?format=arrow`): the
//! time column (`timestamp[unit, tz=UTC]`, the database's unit), tag columns (strings), then
//! fields or aggregates; groups are concatenated, in batches of up to 65,536 rows. Results own
//! their buffers, so they outlive `Db.close()`.

use crate::{InternalError, Shared, SqlError, convert, detached, engine_err, table_info};
use arrow_array::ffi::FFI_ArrowSchema;
use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::{
    ArrayRef, BooleanArray, Float64Array, Int64Array, RecordBatch, RecordBatchIterator,
    StringArray, TimestampMicrosecondArray, TimestampMillisecondArray, TimestampNanosecondArray,
    TimestampSecondArray,
};
use arrow_buffer::{BooleanBuffer, NullBuffer, ScalarBuffer};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use pyo3::exceptions::{PyImportError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyList, PyTuple};
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};
use tritan::{ColumnType, GroupBy, Precision, Select, Values};
use tritan_sql::{OutCol, Plan};

/// Rows per record batch, as the server.
const BATCH_ROWS: usize = 65_536;

fn unit(p: Precision) -> TimeUnit {
    match p {
        Precision::Seconds => TimeUnit::Second,
        Precision::Millis => TimeUnit::Millisecond,
        Precision::Micros => TimeUnit::Microsecond,
        Precision::Nanos => TimeUnit::Nanosecond,
    }
}

fn schema(cols: &[OutCol], unit: TimeUnit) -> SchemaRef {
    Arc::new(Schema::new(
        cols.iter()
            .map(|c| match c {
                OutCol::Time(n) => {
                    Field::new(n, DataType::Timestamp(unit, Some("UTC".into())), false)
                }
                OutCol::Tag { name, .. } => Field::new(name, DataType::Utf8, true),
                OutCol::Value { name, ty, .. } => Field::new(
                    name,
                    match ty {
                        ColumnType::F64 => DataType::Float64,
                        ColumnType::I64 => DataType::Int64,
                        ColumnType::Bool => DataType::Boolean,
                        ColumnType::Str => DataType::Utf8,
                    },
                    true,
                ),
            })
            .collect::<Vec<_>>(),
    ))
}

fn nulls(valid: Vec<bool>) -> Option<NullBuffer> {
    if valid.iter().all(|&v| v) {
        None
    } else {
        Some(NullBuffer::from(valid))
    }
}

/// One output column over the rows `chunk` (batch, row).
fn column(
    c: &OutCol,
    chunk: &[(usize, usize)],
    batches: &[tritan::RecordBatch],
    fixed_time: Option<i64>,
    unit: TimeUnit,
) -> ArrayRef {
    // Value at (batch, row) of engine column `index`, with its validity.
    fn pick<T: Copy + Default>(
        chunk: &[(usize, usize)],
        batches: &[tritan::RecordBatch],
        index: usize,
        get: impl Fn(&Values, usize) -> Option<T>,
    ) -> (Vec<T>, Option<NullBuffer>) {
        let mut vals = Vec::with_capacity(chunk.len());
        let mut valid = Vec::with_capacity(chunk.len());
        for &(b, r) in chunk {
            let got = batches[b].columns.get(index).and_then(|a| {
                let ok = a
                    .validity
                    .as_ref()
                    .is_none_or(|v| v.get(r).copied() == Some(true));
                if ok { get(&a.values, r) } else { None }
            });
            vals.push(got.unwrap_or_default());
            valid.push(got.is_some());
        }
        (vals, nulls(valid))
    }
    match c {
        OutCol::Time(_) => {
            let ts: ScalarBuffer<i64> = chunk
                .iter()
                .map(|&(b, r)| fixed_time.unwrap_or(batches[b].ts[r]))
                .collect();
            match unit {
                TimeUnit::Second => {
                    Arc::new(TimestampSecondArray::new(ts, None).with_timezone("UTC"))
                }
                TimeUnit::Millisecond => {
                    Arc::new(TimestampMillisecondArray::new(ts, None).with_timezone("UTC"))
                }
                TimeUnit::Microsecond => {
                    Arc::new(TimestampMicrosecondArray::new(ts, None).with_timezone("UTC"))
                }
                TimeUnit::Nanosecond => {
                    Arc::new(TimestampNanosecondArray::new(ts, None).with_timezone("UTC"))
                }
            }
        }
        OutCol::Tag { key, .. } => Arc::new(StringArray::from_iter(chunk.iter().map(|&(b, _)| {
            batches[b]
                .tags
                .iter()
                .find(|(k, _)| k == key)
                .map(|(_, v)| v.as_str())
        }))),
        OutCol::Value { index, ty, .. } => match ty {
            ColumnType::F64 => {
                let (v, n) = pick(chunk, batches, *index, |vals, r| match vals {
                    Values::F64(x) => x.get(r).copied(),
                    _ => None,
                });
                Arc::new(Float64Array::new(v.into(), n))
            }
            ColumnType::I64 => {
                let (v, n) = pick(chunk, batches, *index, |vals, r| match vals {
                    Values::I64(x) => x.get(r).copied(),
                    _ => None,
                });
                Arc::new(Int64Array::new(v.into(), n))
            }
            ColumnType::Bool => {
                let (v, n) = pick(chunk, batches, *index, |vals, r| match vals {
                    Values::Bool(x) => x.get(r).copied(),
                    _ => None,
                });
                Arc::new(BooleanArray::new(BooleanBuffer::from(v), n))
            }
            ColumnType::Str => Arc::new(StringArray::from_iter(chunk.iter().map(|&(b, r)| {
                let a = batches[b].columns.get(*index)?;
                if a.validity
                    .as_ref()
                    .is_some_and(|v| v.get(r).copied() != Some(true))
                {
                    return None;
                }
                match &a.values {
                    Values::Str(x) => x.get(r).map(String::as_str),
                    _ => None,
                }
            }))),
        },
    }
}

/// The plan's output as record batches.
fn build(plan: &Plan, batches: &[tritan::RecordBatch], unit: TimeUnit) -> PyResult<Table> {
    let rows = tritan_sql::row_order(plan, batches);
    let schema = schema(&plan.columns, unit);
    let mut out = Vec::with_capacity(rows.len().div_ceil(BATCH_ROWS));
    for chunk in rows.chunks(BATCH_ROWS) {
        let cols: Vec<ArrayRef> = plan
            .columns
            .iter()
            .map(|c| column(c, chunk, batches, plan.fixed_time, unit))
            .collect();
        out.push(
            RecordBatch::try_new(Arc::clone(&schema), cols)
                .map_err(|e| InternalError::new_err(e.to_string()))?,
        );
    }
    Ok(Table {
        schema,
        batches: out,
    })
}

struct Table {
    schema: SchemaRef,
    batches: Vec<RecordBatch>,
}

/// Runs the engine query with a cancel hook that checks for Ctrl-C every few calls (taking
/// the GIL briefly), then builds the output.
fn execute(py: Python<'_>, sh: &Shared, plan: &Plan) -> PyResult<Result> {
    let interrupted: Mutex<Option<PyErr>> = Mutex::new(None);
    let calls = AtomicU32::new(0);
    let cancel = || {
        if calls.fetch_add(1, Ordering::Relaxed) % 64 != 63 {
            return false;
        }
        match Python::attach(|py| py.check_signals()) {
            Ok(()) => false,
            Err(e) => {
                if let Ok(mut slot) = interrupted.lock() {
                    *slot = Some(e);
                }
                true
            }
        }
    };
    let table = detached(py, || {
        let rows = sh.db.query_with(&plan.query, &cancel);
        if let Some(e) = interrupted.lock().ok().and_then(|mut s| s.take()) {
            return Err(e);
        }
        let batches = rows.map_err(engine_err)?.collect();
        build(plan, &batches, unit(sh.precision))
    })?;
    let rows = table.batches.iter().map(RecordBatch::num_rows).sum();
    Ok(Result {
        schema: Arc::clone(&table.schema),
        rows,
        per_second: sh.per_second(),
        batches: Mutex::new(Some(table.batches)),
    })
}

fn now_units(per_second: i64) -> i64 {
    let ns = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    i64::try_from(ns / (1_000_000_000 / per_second.unsigned_abs() as u128)).unwrap_or(i64::MAX)
}

pub(crate) fn run_sql(
    py: Python<'_>,
    sh: &Shared,
    sql: &str,
    params: &tritan_sql::Params,
) -> PyResult<Result> {
    let ps = sh.per_second();
    let plan = detached(py, || {
        let table_of = |name: &str| table_info(&sh.db, name);
        tritan_sql::compile(sql, params, &table_of, ps, now_units(ps)).map_err(SqlError::new_err)
    })?;
    execute(py, sh, &plan)
}

/// Runs a builder query: output columns are time (unless it aggregates the whole range), the
/// groups' tag keys, then the query's columns.
pub(crate) fn run_query(py: Python<'_>, sh: &Shared, q: tritan::Query) -> PyResult<Result> {
    // A group's tags: the series' (per series), the grouping tags, or none (one group).
    let grouping = match &q.select {
        Select::Aggregate { group_by, .. } => group_by.clone(),
        Select::Raw { .. } => GroupBy::Series,
    };
    let (cols, keys) = detached(py, || {
        let cols = sh.db.schema(&q).map_err(engine_err)?;
        let keys: Vec<String> = match grouping {
            GroupBy::Series => sh
                .db
                .series_list(&q.table, &q.filters)
                .map_err(engine_err)?
                .into_iter()
                .flat_map(|(_, tags)| tags.into_iter().map(|(k, _)| k))
                .collect::<BTreeSet<String>>()
                .into_iter()
                .collect(),
            GroupBy::Tags(keys) => keys,
            GroupBy::All => Vec::new(),
        };
        Ok((cols, keys))
    })?;
    // An aggregate over the whole range has no time of its own (as in SQL).
    let timed = !matches!(&q.select, Select::Aggregate { bucket: None, .. });
    let mut columns = Vec::new();
    if timed {
        columns.push(OutCol::Time("time".into()));
    }
    columns.extend(keys.into_iter().map(|k| OutCol::Tag {
        name: k.clone(),
        key: k,
    }));
    columns.extend(
        cols.into_iter()
            .enumerate()
            .map(|(index, (name, ty))| OutCol::Value { name, index, ty }),
    );
    let plan = Plan {
        table: q.table.clone(),
        query: q,
        columns,
        order: None,
        limit: None,
        offset: 0,
        group_tags: Vec::new(),
        fixed_time: None,
    };
    execute(py, sh, &plan)
}

/// A query result: a one-shot stream of Arrow record batches. Hand it to any Arrow consumer
/// (`pyarrow.table(r)`, `polars.DataFrame(r)`), or call `to_arrow()`, `to_pandas()`,
/// `to_polars()` or `fetchall()`. Each of these consumes it.
#[pyclass(frozen, module = "tritan")]
pub(crate) struct Result {
    schema: SchemaRef,
    rows: usize,
    per_second: i64,
    batches: Mutex<Option<Vec<RecordBatch>>>,
}

impl Result {
    fn take(&self) -> PyResult<Vec<RecordBatch>> {
        self.batches
            .lock()
            .map_err(|_| InternalError::new_err("result lock poisoned"))?
            .take()
            .ok_or_else(|| PyValueError::new_err("this result has already been consumed"))
    }
}

fn optional<'py>(py: Python<'py>, module: &str, extra: &str) -> PyResult<Bound<'py, PyModule>> {
    py.import(module).map_err(|_| {
        PyImportError::new_err(format!(
            "{module} is not installed: pip install \"tritandb[{extra}]\""
        ))
    })
}

#[pymethods]
impl Result {
    /// Column names.
    #[getter]
    fn columns(&self) -> Vec<String> {
        self.schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    /// Number of rows (known before the result is consumed).
    fn __len__(&self) -> usize {
        self.rows
    }

    /// The schema as an Arrow PyCapsule (`arrow_schema`).
    fn __arrow_c_schema__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyCapsule>> {
        let ffi = FFI_ArrowSchema::try_from(self.schema.as_ref())
            .map_err(|e| InternalError::new_err(e.to_string()))?;
        PyCapsule::new_with_value(py, ffi, c"arrow_schema")
    }

    /// The rows as an Arrow PyCapsule stream (`arrow_array_stream`); consumes the result. A
    /// requested schema is not applied: consumers cast if they need to.
    #[pyo3(signature = (requested_schema=None))]
    fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyCapsule>> {
        let _ = requested_schema;
        let batches = self.take()?;
        let reader =
            RecordBatchIterator::new(batches.into_iter().map(Ok), Arc::clone(&self.schema));
        let stream = FFI_ArrowArrayStream::new(Box::new(reader));
        PyCapsule::new_with_value(py, stream, c"arrow_array_stream")
    }

    /// A `pyarrow.Table` (needs pyarrow).
    fn to_arrow<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let pa = optional(slf.py(), "pyarrow", "arrow")?;
        pa.getattr("RecordBatchReader")?
            .call_method1("from_stream", (slf,))?
            .call_method0("read_all")
    }

    /// A `pandas.DataFrame` (needs pandas and pyarrow).
    fn to_pandas<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        optional(slf.py(), "pandas", "pandas")?;
        Self::to_arrow(slf)?.call_method0("to_pandas")
    }

    /// A `polars.DataFrame` (needs polars).
    fn to_polars<'py>(slf: &Bound<'py, Self>) -> PyResult<Bound<'py, PyAny>> {
        let pl = optional(slf.py(), "polars", "polars")?;
        pl.getattr("DataFrame")?.call1((slf,))
    }

    /// Every row as a tuple (times as aware UTC datetimes, to the microsecond); no
    /// dependencies. Consumes the result.
    fn fetchall<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let batches = self.take()?;
        let out = PyList::empty(py);
        for b in &batches {
            let cols = b.columns();
            for r in 0..b.num_rows() {
                let mut row = Vec::with_capacity(cols.len());
                for c in cols {
                    row.push(cell(py, c.as_ref(), r, self.per_second)?);
                }
                out.append(PyTuple::new(py, row)?)?;
            }
        }
        Ok(out)
    }

    /// Iterates the rows as tuples (as `fetchall`); consumes the result.
    fn __iter__<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        Ok(self.fetchall(py)?.try_iter()?.into_any())
    }

    /// Test hook: the address of each column's first data buffer in the first batch (values,
    /// or offsets for strings), so tests can check that Arrow consumers did not copy.
    fn _value_addresses(&self) -> PyResult<Vec<usize>> {
        let batches = self
            .batches
            .lock()
            .map_err(|_| InternalError::new_err("result lock poisoned"))?;
        let first = batches.as_ref().and_then(|b| b.first());
        Ok(first.map_or_else(Vec::new, |b| {
            b.columns()
                .iter()
                .map(|c| {
                    c.to_data()
                        .buffers()
                        .first()
                        .map_or(0, |x| x.as_ptr() as usize)
                })
                .collect()
        }))
    }

    fn __repr__(&self) -> String {
        let state = match self.batches.lock() {
            Ok(b) if b.is_some() => "",
            _ => ", consumed",
        };
        format!(
            "tritan.Result(columns={:?}, rows={}{state})",
            self.columns(),
            self.rows
        )
    }
}

fn cell<'py>(
    py: Python<'py>,
    a: &dyn arrow_array::Array,
    r: usize,
    per_second: i64,
) -> PyResult<Bound<'py, PyAny>> {
    use arrow_array::cast::AsArray;
    use arrow_array::types::{
        Float64Type, Int64Type, TimestampMicrosecondType, TimestampMillisecondType,
        TimestampNanosecondType, TimestampSecondType,
    };
    if a.is_null(r) {
        return Ok(py.None().into_bound(py));
    }
    Ok(match a.data_type() {
        DataType::Float64 => a
            .as_primitive::<Float64Type>()
            .value(r)
            .into_pyobject(py)?
            .into_any(),
        DataType::Int64 => a
            .as_primitive::<Int64Type>()
            .value(r)
            .into_pyobject(py)?
            .into_any(),
        DataType::Boolean => a
            .as_boolean()
            .value(r)
            .into_pyobject(py)?
            .to_owned()
            .into_any(),
        DataType::Utf8 => a.as_string::<i32>().value(r).into_pyobject(py)?.into_any(),
        DataType::Timestamp(u, _) => {
            let t = match u {
                TimeUnit::Second => a.as_primitive::<TimestampSecondType>().value(r),
                TimeUnit::Millisecond => a.as_primitive::<TimestampMillisecondType>().value(r),
                TimeUnit::Microsecond => a.as_primitive::<TimestampMicrosecondType>().value(r),
                TimeUnit::Nanosecond => a.as_primitive::<TimestampNanosecondType>().value(r),
            };
            convert::to_datetime(py, t, per_second)?
        }
        other => {
            return Err(InternalError::new_err(format!(
                "unexpected column type {other}"
            )));
        }
    })
}
