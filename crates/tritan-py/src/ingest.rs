//! Writes: the point-by-point `Writer`, columnar Arrow streams (`Db.write`) and line protocol
//! (`Db.write_lp`).

use crate::{InternalError, InvalidError, Shared, convert, detached, engine_err};
use arrow_array::cast::AsArray;
use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::types::{
    Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type, TimestampMicrosecondType,
    TimestampMillisecondType, TimestampNanosecondType, TimestampSecondType, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{Array, RecordBatch};
use arrow_schema::{DataType, TimeUnit};
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyCapsule, PyDict, PyTuple};
use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use tritan::{ColumnSlice, ColumnType, FieldColumn, Value};
use tritan_sql::ingest::{convert_ts, ensure_schema};

/// A table's fields: name -> (position, type), empty if there is no such table.
fn positions(db: &tritan::Db, table: &str) -> PyResult<HashMap<String, (usize, ColumnType)>> {
    Ok(db
        .table(table)
        .map_err(engine_err)?
        .map(|d| d.fields)
        .unwrap_or_default()
        .into_iter()
        .enumerate()
        .map(|(i, f)| (f.name, (i, f.column_type)))
        .collect())
}

struct State {
    w: tritan::Writer,
    /// Field names -> (position, type), per table, as last read from the catalog.
    fields: HashMap<String, HashMap<String, (usize, ColumnType)>>,
}

/// Buffers points and commits them as one atomic batch. As a context manager, it commits on
/// success and rolls back on an exception. Use one writer per thread.
#[pyclass(frozen, module = "tritan")]
pub(crate) struct Writer {
    db: Arc<Shared>,
    state: Mutex<State>,
}

impl Writer {
    pub(crate) fn new(db: Arc<Shared>) -> Writer {
        let w = db.db.writer();
        Writer {
            db,
            state: Mutex::new(State {
                w,
                fields: HashMap::new(),
            }),
        }
    }

    fn lock(&self) -> PyResult<std::sync::MutexGuard<'_, State>> {
        self.state
            .lock()
            .map_err(|_| InternalError::new_err("writer lock poisoned"))
    }
}

#[pymethods]
impl Writer {
    /// Adds a point: `tags` maps tag keys to values, `time` is a timestamp, `fields` maps
    /// field names to values (missing fields are null).
    #[pyo3(signature = (table, tags=None, *, time, fields))]
    fn append(
        &self,
        table: &str,
        tags: Option<&Bound<'_, PyDict>>,
        time: &Bound<'_, PyAny>,
        fields: &Bound<'_, PyDict>,
    ) -> PyResult<()> {
        let ts = convert::time(time, self.db.per_second())?;
        let mut tag_pairs: Vec<(String, String)> = Vec::new();
        if let Some(t) = tags {
            for (k, v) in t.iter() {
                tag_pairs.push((
                    k.extract()?,
                    v.extract().map_err(|_| {
                        PyTypeError::new_err(format!("tag {k}: values must be strings"))
                    })?,
                ));
            }
        }
        let mut st = self.lock()?;
        let State { w, fields: known } = &mut *st;
        if !known.contains_key(table) {
            known.insert(table.to_owned(), positions(&self.db.db, table)?);
        }
        let mut row: Vec<Option<Value>> = Vec::new();
        for (k, v) in fields.iter() {
            let name: String = k.extract()?;
            let mut at = known.get(table).and_then(|p| p.get(&name)).copied();
            if at.is_none() {
                // Added since this writer looked?
                known.insert(table.to_owned(), positions(&self.db.db, table)?);
                at = known.get(table).and_then(|p| p.get(&name)).copied();
            }
            let (at, ty) = at.ok_or_else(|| {
                InvalidError::new_err(format!("table {table:?} has no field {name:?}"))
            })?;
            if row.len() <= at {
                row.resize(at + 1, None);
            }
            row[at] = if ty == ColumnType::Histogram {
                convert::histogram(&v)
                    .map_err(|e| InvalidError::new_err(format!("field {name:?}: {e}")))?
            } else {
                convert::value(&v)?
            };
        }
        let tags: Vec<(&str, &str)> = tag_pairs
            .iter()
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .collect();
        w.append(table, &tags, ts, &row).map_err(engine_err)
    }

    /// Commits the buffered points atomically and durably (as the database's sync mode
    /// says). Returns the commit's log sequence number.
    fn commit(&self, py: Python<'_>) -> PyResult<u64> {
        detached(py, || self.lock()?.w.commit().map_err(engine_err))
    }

    /// Discards the buffered points.
    fn rollback(&self) -> PyResult<()> {
        self.lock()?.w.rollback();
        Ok(())
    }

    /// Points buffered.
    fn __len__(&self) -> PyResult<usize> {
        Ok(self.lock()?.w.len())
    }

    fn __enter__(slf: Bound<'_, Self>) -> Bound<'_, Self> {
        slf
    }

    #[pyo3(signature = (exc_type, *_rest))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: &Bound<'_, PyAny>,
        _rest: &Bound<'_, PyTuple>,
    ) -> PyResult<bool> {
        if exc_type.is_none() {
            self.commit(py)?;
        } else {
            self.rollback()?;
        }
        Ok(false)
    }
}

/// Reads every batch of an object's Arrow PyCapsule stream.
fn read_stream(data: &Bound<'_, PyAny>) -> PyResult<Vec<RecordBatch>> {
    let capsule = data.call_method0("__arrow_c_stream__").map_err(|_| {
        PyTypeError::new_err(format!(
            "expected Arrow data (an object with __arrow_c_stream__: pyarrow, Polars, \
                 pandas 2.2+ or DuckDB), not {}",
            data.get_type()
                .name()
                .map_or_else(|_| "?".into(), |n| n.to_string())
        ))
    })?;
    let capsule = capsule.cast::<PyCapsule>()?;
    let ptr = capsule.pointer_checked(Some(c"arrow_array_stream"))?;
    // SAFETY: the capsule is named "arrow_array_stream", so by the Arrow PyCapsule protocol
    // it holds a valid `ArrowArrayStream`. `from_raw` moves the stream out and leaves a
    // released one behind, which the capsule's destructor then skips; the capsule is alive
    // for the call.
    #[allow(unsafe_code)]
    let reader =
        unsafe { RecordBatchStreamReader::from_raw(ptr.as_ptr().cast::<FFI_ArrowArrayStream>()) }
            .map_err(|e| InvalidError::new_err(e.to_string()))?;
    reader
        .map(|b| b.map_err(|e| InvalidError::new_err(e.to_string())))
        .collect()
}

fn field_type(name: &str, t: &DataType) -> PyResult<ColumnType> {
    Ok(match t {
        DataType::Float64 | DataType::Float32 => ColumnType::F64,
        DataType::Int8
        | DataType::Int16
        | DataType::Int32
        | DataType::Int64
        | DataType::UInt8
        | DataType::UInt16
        | DataType::UInt32
        | DataType::UInt64 => ColumnType::I64,
        DataType::Boolean => ColumnType::Bool,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => ColumnType::Str,
        other => {
            return Err(InvalidError::new_err(format!(
                "column {name:?}: type {other} is not supported (floats, integers, booleans \
                 and strings are; histograms go as JSON strings)"
            )));
        }
    })
}

/// A string column's values ("" where null).
fn strings<'a>(name: &str, a: &'a dyn Array) -> PyResult<Vec<&'a str>> {
    let n = a.len();
    Ok(match a.data_type() {
        DataType::Utf8 => {
            let s = a.as_string::<i32>();
            (0..n)
                .map(|i| if s.is_null(i) { "" } else { s.value(i) })
                .collect()
        }
        DataType::LargeUtf8 => {
            let s = a.as_string::<i64>();
            (0..n)
                .map(|i| if s.is_null(i) { "" } else { s.value(i) })
                .collect()
        }
        DataType::Utf8View => {
            let s = a.as_string_view();
            (0..n)
                .map(|i| if s.is_null(i) { "" } else { s.value(i) })
                .collect()
        }
        other => {
            return Err(InvalidError::new_err(format!(
                "column {name:?}: expected strings, got {other}"
            )));
        }
    })
}

/// A field column's values, borrowed where Arrow's layout is ours (64-bit numbers).
enum Owned<'a> {
    F64(Cow<'a, [f64]>),
    I64(Cow<'a, [i64]>),
    Bool(Vec<bool>),
    Str(Vec<&'a str>),
}

fn field_values<'a>(name: &str, a: &'a dyn Array) -> PyResult<Owned<'a>> {
    macro_rules! widen {
        ($t:ty) => {
            Owned::I64(Cow::Owned(
                a.as_primitive::<$t>()
                    .values()
                    .iter()
                    .map(|&x| i64::from(x))
                    .collect(),
            ))
        };
    }
    Ok(match a.data_type() {
        DataType::Float64 => Owned::F64(Cow::Borrowed(a.as_primitive::<Float64Type>().values())),
        DataType::Float32 => Owned::F64(Cow::Owned(
            a.as_primitive::<Float32Type>()
                .values()
                .iter()
                .map(|&x| f64::from(x))
                .collect(),
        )),
        DataType::Int64 => Owned::I64(Cow::Borrowed(a.as_primitive::<Int64Type>().values())),
        DataType::Int32 => widen!(Int32Type),
        DataType::Int16 => widen!(Int16Type),
        DataType::Int8 => widen!(Int8Type),
        DataType::UInt32 => widen!(UInt32Type),
        DataType::UInt16 => widen!(UInt16Type),
        DataType::UInt8 => widen!(UInt8Type),
        DataType::UInt64 => {
            let p = a.as_primitive::<UInt64Type>();
            let mut v = Vec::with_capacity(p.len());
            for i in 0..p.len() {
                let x = p.value(i);
                v.push(match i64::try_from(x) {
                    Ok(x) => x,
                    Err(_) if p.is_null(i) => 0,
                    Err(_) => {
                        return Err(InvalidError::new_err(format!(
                            "column {name:?}: {x} exceeds the i64 range"
                        )));
                    }
                });
            }
            Owned::I64(Cow::Owned(v))
        }
        DataType::Boolean => Owned::Bool(a.as_boolean().values().iter().collect()),
        _ => Owned::Str(strings(name, a)?),
    })
}

/// The time column in database units (`to` per second).
fn times(name: &str, a: &dyn Array, to: i64) -> PyResult<Vec<i64>> {
    if a.null_count() > 0 {
        return Err(InvalidError::new_err(format!(
            "time column {name:?} has nulls"
        )));
    }
    let (vals, from): (&[i64], i64) = match a.data_type() {
        DataType::Int64 => (a.as_primitive::<Int64Type>().values(), to),
        DataType::Timestamp(_, None) => {
            return Err(InvalidError::new_err(format!(
                "time column {name:?} has no time zone (naive timestamps are ambiguous): \
                 localize it to UTC first, e.g. tz_localize(\"UTC\") in pandas or \
                 replace_time_zone(\"UTC\") in Polars"
            )));
        }
        DataType::Timestamp(TimeUnit::Second, Some(_)) => {
            (a.as_primitive::<TimestampSecondType>().values(), 1)
        }
        DataType::Timestamp(TimeUnit::Millisecond, Some(_)) => {
            (a.as_primitive::<TimestampMillisecondType>().values(), 1_000)
        }
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => (
            a.as_primitive::<TimestampMicrosecondType>().values(),
            1_000_000,
        ),
        DataType::Timestamp(TimeUnit::Nanosecond, Some(_)) => (
            a.as_primitive::<TimestampNanosecondType>().values(),
            1_000_000_000,
        ),
        other => {
            return Err(InvalidError::new_err(format!(
                "time column {name:?}: expected int64 (database units) or a timestamp with a \
                 time zone, got {other}"
            )));
        }
    };
    if from == to {
        return Ok(vals.to_vec());
    }
    vals.iter()
        .map(|&t| {
            convert_ts(t, from, to).ok_or_else(|| InvalidError::new_err("timestamp out of range"))
        })
        .collect()
}

/// `Db.write`: the stream's rows in one commit.
pub(crate) fn write_arrow(
    py: Python<'_>,
    sh: &Shared,
    table: &str,
    data: &Bound<'_, PyAny>,
    tags: &[String],
    time: &str,
) -> PyResult<usize> {
    // Read under the GIL: a producer may be implemented in Python.
    let batches = read_stream(data)?;
    detached(py, || {
        let Some(first) = batches.first() else {
            return Ok(0);
        };
        let schema = first.schema();
        let col = |name: &str| {
            schema
                .index_of(name)
                .map_err(|_| InvalidError::new_err(format!("no column {name:?} in the data")))
        };
        let t_at = col(time)?;
        let tag_at: Vec<usize> = tags.iter().map(|t| col(t)).collect::<PyResult<_>>()?;
        let field_at: Vec<usize> = (0..schema.fields().len())
            .filter(|i| *i != t_at && !tag_at.contains(i))
            .collect();
        let want: Vec<(String, ColumnType)> = field_at
            .iter()
            .map(|&i| {
                let f = schema.field(i);
                Ok((f.name().clone(), field_type(f.name(), f.data_type())?))
            })
            .collect::<PyResult<_>>()?;
        ensure_schema(&sh.db, &[(table.to_owned(), want)]).map_err(engine_err)?;
        let mut w = sh.db.writer();
        let mut rows = 0;
        for b in &batches {
            let ts = times(time, b.column(t_at).as_ref(), sh.per_second())?;
            let mut tag_cols: Vec<Vec<&str>> = Vec::with_capacity(tag_at.len());
            for (&i, name) in tag_at.iter().zip(tags) {
                let c = b.column(i);
                if c.null_count() > 0 {
                    return Err(InvalidError::new_err(format!(
                        "tag column {name:?} has nulls"
                    )));
                }
                tag_cols.push(strings(name, c.as_ref())?);
            }
            let mut vals = Vec::with_capacity(field_at.len());
            for &i in &field_at {
                let c = b.column(i);
                let name = schema.field(i).name();
                let valid: Option<Vec<bool>> = c.nulls().map(|n| n.iter().collect());
                vals.push((name.as_str(), field_values(name, c.as_ref())?, valid));
            }
            let fields: Vec<FieldColumn<'_>> = vals
                .iter()
                .map(|(name, v, valid)| FieldColumn {
                    name,
                    values: match v {
                        Owned::F64(x) => ColumnSlice::F64(x),
                        Owned::I64(x) => ColumnSlice::I64(x),
                        Owned::Bool(x) => ColumnSlice::Bool(x),
                        Owned::Str(x) => ColumnSlice::Str(x),
                    },
                    validity: valid.as_deref(),
                })
                .collect();
            let tag_slices: Vec<(&str, &[&str])> = tags
                .iter()
                .zip(&tag_cols)
                .map(|(k, v)| (k.as_str(), v.as_slice()))
                .collect();
            tritan_sql::ingest::append_columns(&sh.db, &mut w, table, &tag_slices, &ts, &fields)
                .map_err(engine_err)?;
            rows += b.num_rows();
        }
        w.commit().map_err(engine_err)?;
        Ok(rows)
    })
}
