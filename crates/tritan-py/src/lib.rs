//! Python bindings for TritanDB: the `tritan._native` extension module behind the `tritandb`
//! package (import name `tritan`).
//!
//! Every call that does I/O or computation releases the GIL. Results are Arrow record batches
//! that leave through the Arrow PyCapsule stream protocol, so pyarrow, pandas and Polars take
//! them without a copy. Rust panics are caught at the boundary and raised as
//! `tritan.InternalError`.

mod convert;
mod ingest;
mod query;
mod result;

use pyo3::create_exception;
use pyo3::exceptions::PyException;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PyTuple};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, Weak};
use tritan::{ColumnType, Options, Precision, SyncMode, TagFilter};

// PEP 249 classes, so a later DB-API module reuses them unchanged.
create_exception!(tritan, Warning, PyException, "PEP 249 warning.");
create_exception!(
    tritan,
    Error,
    PyException,
    "Base class of TritanDB errors (PEP 249)."
);
create_exception!(tritan, InterfaceError, Error, "PEP 249 interface error.");
create_exception!(tritan, DatabaseError, Error, "PEP 249 database error.");
create_exception!(tritan, DataError, DatabaseError, "PEP 249 data error.");
create_exception!(
    tritan,
    OperationalError,
    DatabaseError,
    "PEP 249 operational error."
);
create_exception!(
    tritan,
    IntegrityError,
    DatabaseError,
    "PEP 249 integrity error."
);
create_exception!(
    tritan,
    InternalError,
    DatabaseError,
    "A bug: a panic caught at the boundary. Please report it."
);
create_exception!(
    tritan,
    ProgrammingError,
    DatabaseError,
    "PEP 249 programming error."
);
create_exception!(
    tritan,
    NotSupportedError,
    DatabaseError,
    "PEP 249 not-supported error."
);
// TritanDB's own classes.
create_exception!(
    tritan,
    InvalidError,
    ProgrammingError,
    "An invalid request: bad schema, type mismatch, retention floor..."
);
create_exception!(
    tritan,
    SqlError,
    InvalidError,
    "A query that does not parse or compile."
);
create_exception!(
    tritan,
    CorruptError,
    OperationalError,
    "Damaged data on disk."
);
create_exception!(
    tritan,
    IoError,
    OperationalError,
    "An operating-system I/O error."
);
create_exception!(
    tritan,
    PoisonedError,
    OperationalError,
    "An earlier write-path failure: close and reopen the database (its log is replayed)."
);
create_exception!(
    tritan,
    LockedError,
    OperationalError,
    "Another process has the database directory open."
);

/// An engine error as the matching Python exception.
pub(crate) fn engine_err(e: tritan::Error) -> PyErr {
    let msg = e.to_string();
    match e {
        tritan::Error::Io(_) => IoError::new_err(msg),
        tritan::Error::Corrupt(_) => CorruptError::new_err(msg),
        tritan::Error::Invalid(_) => InvalidError::new_err(msg),
        tritan::Error::Poisoned => PoisonedError::new_err(msg),
        tritan::Error::Locked(_) => LockedError::new_err(msg),
    }
}

/// Runs `f` with the GIL released, turning a panic into `InternalError`.
pub(crate) fn detached<T: Send>(
    py: Python<'_>,
    f: impl FnOnce() -> PyResult<T> + Send,
) -> PyResult<T> {
    py.detach(|| guarded(f))
}

/// Runs `f`, turning a panic into `InternalError`.
pub(crate) fn guarded<T>(f: impl FnOnce() -> PyResult<T>) -> PyResult<T> {
    std::panic::catch_unwind(std::panic::AssertUnwindSafe(f)).unwrap_or_else(|p| {
        let why = p
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "panic".to_owned());
        Err(InternalError::new_err(format!(
            "internal error (please report it): {why}"
        )))
    })
}

/// One open database, shared by every Python handle on its directory.
pub(crate) struct Shared {
    pub(crate) db: tritan::Db,
    path: PathBuf,
    pub(crate) precision: Precision,
    closed: AtomicBool,
}

impl Shared {
    pub(crate) fn per_second(&self) -> i64 {
        self.precision.per_second()
    }

    fn close(&self) -> tritan::Result<()> {
        if self.closed.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        self.db.close()
    }
}

impl Drop for Shared {
    fn drop(&mut self) {
        // The last handle went away without close(): checkpoint now. Losing this is harmless
        // (the next open replays the log), so an error is ignored.
        let _ = self.close();
    }
}

/// Open databases by canonical path: opening a directory twice in one process shares one
/// handle, because the engine's directory lock refuses a second one.
static OPEN: Mutex<Vec<(PathBuf, Weak<Shared>)>> = Mutex::new(Vec::new());

fn precision_of(s: &str) -> PyResult<Precision> {
    Ok(match s {
        "s" => Precision::Seconds,
        "ms" => Precision::Millis,
        "us" => Precision::Micros,
        "ns" => Precision::Nanos,
        _ => {
            return Err(InvalidError::new_err(format!(
                "precision {s:?}: expected \"s\", \"ms\", \"us\" or \"ns\""
            )));
        }
    })
}

fn precision_name(p: Precision) -> &'static str {
    match p {
        Precision::Seconds => "s",
        Precision::Millis => "ms",
        Precision::Micros => "us",
        Precision::Nanos => "ns",
    }
}

pub(crate) fn type_of(s: &str) -> PyResult<ColumnType> {
    Ok(match s {
        "f64" | "float" => ColumnType::F64,
        "i64" | "int" => ColumnType::I64,
        "bool" => ColumnType::Bool,
        "str" => ColumnType::Str,
        _ => {
            return Err(InvalidError::new_err(format!(
                "field type {s:?}: expected \"f64\", \"i64\", \"bool\" or \"str\""
            )));
        }
    })
}

pub(crate) fn type_name(t: ColumnType) -> &'static str {
    match t {
        ColumnType::F64 => "f64",
        ColumnType::I64 => "i64",
        ColumnType::Bool => "bool",
        ColumnType::Str => "str",
    }
}

/// Opens (or creates) the database in `path`.
///
/// `precision` ("s", "ms", "us" or "ns") applies when the database is created; opening an
/// existing one with another precision is an error. `sync` is "always", "never" or an interval
/// ("1s"): how often commits reach the disk. Opening a path that is already open in this
/// process returns a handle on the same database.
#[pyfunction]
#[pyo3(signature = (path, *, precision=None, sync=None, retention=None))]
fn connect(
    py: Python<'_>,
    path: PathBuf,
    precision: Option<&str>,
    sync: Option<&Bound<'_, PyAny>>,
    retention: Option<u32>,
) -> PyResult<Db> {
    let precision = precision.map(precision_of).transpose()?;
    let sync = match sync {
        None => None,
        Some(s) => Some(match s.extract::<&str>() {
            Ok("always") => SyncMode::Always,
            Ok("never") => SyncMode::Never,
            _ => SyncMode::Interval(convert::duration(s)?),
        }),
    };
    detached(py, move || {
        let mut open = OPEN
            .lock()
            .map_err(|_| InternalError::new_err("registry poisoned"))?;
        open.retain(|(_, w)| w.strong_count() > 0);
        if let Ok(canon) = std::fs::canonicalize(&path)
            && let Some(shared) = open
                .iter()
                .find(|(p, _)| *p == canon)
                .and_then(|(_, w)| w.upgrade())
                .filter(|s| !s.closed.load(Ordering::SeqCst))
        {
            if let Some(p) = precision
                && p != shared.precision
            {
                return Err(InvalidError::new_err(format!(
                    "{} is open with precision {:?}, not {:?}",
                    path.display(),
                    precision_name(shared.precision),
                    precision_name(p)
                )));
            }
            return Ok(Db { inner: shared });
        }
        let mut opts = Options::default();
        if let Some(p) = precision {
            opts.precision = p;
        }
        if let Some(s) = sync {
            opts.sync = s;
        }
        opts.retention_days = retention;
        let db = tritan::Db::open(&path, opts).map_err(engine_err)?;
        let actual = db.precision().map_err(engine_err)?;
        if let Some(p) = precision
            && p != actual
        {
            let _ = db.close();
            return Err(InvalidError::new_err(format!(
                "{} was created with precision {:?}, not {:?}",
                path.display(),
                precision_name(actual),
                precision_name(p)
            )));
        }
        let canon = std::fs::canonicalize(&path).map_err(|e| IoError::new_err(e.to_string()))?;
        let shared = Arc::new(Shared {
            db,
            path: canon.clone(),
            precision: actual,
            closed: AtomicBool::new(false),
        });
        open.push((canon, Arc::downgrade(&shared)));
        Ok(Db { inner: shared })
    })
}

/// A database. Share it freely across threads; queries run in parallel.
#[pyclass(frozen, module = "tritan")]
pub(crate) struct Db {
    pub(crate) inner: Arc<Shared>,
}

impl Db {
    fn db(&self) -> &tritan::Db {
        &self.inner.db
    }
}

fn fields_of(fields: &Bound<'_, PyDict>) -> PyResult<Vec<(String, ColumnType)>> {
    fields
        .iter()
        .map(|(k, v)| Ok((k.extract::<String>()?, type_of(v.extract::<&str>()?)?)))
        .collect()
}

#[pymethods]
impl Db {
    /// The directory, as opened.
    #[getter]
    fn path(&self) -> PathBuf {
        self.inner.path.clone()
    }

    /// Timestamp unit: "s", "ms", "us" or "ns".
    #[getter]
    fn precision(&self) -> &'static str {
        precision_name(self.inner.precision)
    }

    /// Creates a table: `fields` maps names to "f64", "i64", "bool" or "str", in order.
    fn create_table(&self, py: Python<'_>, name: &str, fields: &Bound<'_, PyDict>) -> PyResult<()> {
        let fields = fields_of(fields)?;
        detached(py, || {
            let defs: Vec<(&str, ColumnType)> =
                fields.iter().map(|(n, t)| (n.as_str(), *t)).collect();
            self.db().create_table(name, &defs).map_err(engine_err)
        })
    }

    /// Adds fields to a table (same form as `create_table`).
    fn add_fields(&self, py: Python<'_>, table: &str, fields: &Bound<'_, PyDict>) -> PyResult<()> {
        let fields = fields_of(fields)?;
        detached(py, || {
            let defs: Vec<(&str, ColumnType)> =
                fields.iter().map(|(n, t)| (n.as_str(), *t)).collect();
            self.db().add_fields(table, &defs).map_err(engine_err)
        })
    }

    /// The tables' names.
    fn tables(&self, py: Python<'_>) -> PyResult<Vec<String>> {
        detached(py, || {
            Ok(self
                .db()
                .tables()
                .map_err(engine_err)?
                .into_iter()
                .map(|t| t.name)
                .collect())
        })
    }

    /// A table's fields and their types, or None if there is no such table.
    fn table<'py>(&self, py: Python<'py>, name: &str) -> PyResult<Option<Bound<'py, PyDict>>> {
        let Some(def) = detached(py, || self.db().table(name).map_err(engine_err))? else {
            return Ok(None);
        };
        let d = PyDict::new(py);
        for f in def.fields {
            d.set_item(f.name, type_name(f.column_type))?;
        }
        Ok(Some(d))
    }

    /// The tag sets of a table's series, optionally filtered: `where` maps a tag to a value
    /// or a list of values.
    #[pyo3(signature = (table, r#where=None))]
    fn series<'py>(
        &self,
        py: Python<'py>,
        table: &str,
        r#where: Option<&Bound<'py, PyDict>>,
    ) -> PyResult<Bound<'py, PyList>> {
        let filters = match r#where {
            None => Vec::new(),
            Some(w) => query::tag_filters(w, false)?,
        };
        let found = detached(py, || {
            self.db().series_list(table, &filters).map_err(engine_err)
        })?;
        let out = PyList::empty(py);
        for (_, tags) in found {
            let d = PyDict::new(py);
            for (k, v) in tags {
                d.set_item(k, v)?;
            }
            out.append(d)?;
        }
        Ok(out)
    }

    /// A writer: buffers points and commits them atomically. As a context manager it commits
    /// on success and rolls back on an exception.
    fn writer(&self) -> ingest::Writer {
        ingest::Writer::new(Arc::clone(&self.inner))
    }

    /// Writes a table of rows in one atomic commit: `data` is anything with
    /// `__arrow_c_stream__` (pyarrow, Polars, pandas 2.2+, DuckDB). `tags` names its tag
    /// columns and `time` its time column (integers in database units, or time-zone-aware
    /// timestamps); every other column is a field. Missing tables and fields are created.
    /// Returns the number of rows.
    #[pyo3(signature = (table, data, *, tags=Vec::new(), time="time"))]
    fn write(
        &self,
        py: Python<'_>,
        table: &str,
        data: &Bound<'_, PyAny>,
        tags: Vec<String>,
        time: &str,
    ) -> PyResult<usize> {
        ingest::write_arrow(py, &self.inner, table, data, &tags, time)
    }

    /// Writes InfluxDB line protocol in one atomic commit, creating tables and fields as
    /// needed. `precision` is the timestamps' unit ("ns" by default, as in InfluxDB). Returns
    /// the number of points.
    #[pyo3(signature = (text, *, precision="ns"))]
    fn write_lp(&self, py: Python<'_>, text: &str, precision: &str) -> PyResult<usize> {
        let from = precision_of(precision)?.per_second();
        detached(py, || ingest::write_lp(&self.inner, text, from))
    }

    /// Runs a SQL query (the server's dialect). `params` binds `$name` placeholders (a dict)
    /// or `$1`, `$2`, ... (a list or tuple): values are never parsed as query text.
    #[pyo3(signature = (query, params=None))]
    fn sql(
        &self,
        py: Python<'_>,
        query: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<result::Result> {
        let params = match params {
            None => tritan_sql::Params::new(),
            Some(p) => convert::params(p, self.inner.per_second())?,
        };
        result::run_sql(py, &self.inner, query, &params)
    }

    /// Runs a query built with `tritan.Query`.
    fn query(&self, py: Python<'_>, q: &query::PyQuery) -> PyResult<result::Result> {
        let built = q.build(py, self.inner.per_second())?;
        result::run_query(py, &self.inner, built)
    }

    /// The newest point of each series of `table` (all fields, or those named).
    #[pyo3(signature = (table, fields=None))]
    fn latest(
        &self,
        py: Python<'_>,
        table: &str,
        fields: Option<Vec<String>>,
    ) -> PyResult<result::Result> {
        let fields = match fields {
            Some(f) => f,
            None => detached(py, || {
                Ok(self
                    .db()
                    .table(table)
                    .map_err(engine_err)?
                    .map(|t| t.fields.into_iter().map(|f| f.name).collect())
                    .unwrap_or_default())
            })?,
        };
        result::run_query(py, &self.inner, tritan::Query::latest(table, fields))
    }

    /// Makes every commit so far durable.
    fn sync(&self, py: Python<'_>) -> PyResult<()> {
        detached(py, || self.db().sync().map_err(engine_err))
    }

    /// Seals buffered points into segment files and trims the log.
    fn checkpoint(&self, py: Python<'_>) -> PyResult<()> {
        detached(py, || self.db().checkpoint().map_err(engine_err))
    }

    /// Compacts every closed day now; returns how many days were rewritten.
    fn compact(&self, py: Python<'_>) -> PyResult<u64> {
        detached(py, || self.db().compact().map_err(engine_err))
    }

    /// Drops whole days older than `time`.
    fn drop_before(&self, py: Python<'_>, time: &Bound<'_, PyAny>) -> PyResult<()> {
        let ts = convert::time(time, self.inner.per_second())?;
        detached(py, || self.db().drop_before(ts).map_err(engine_err))
    }

    /// Counters: tables, series, buffered rows and bytes, blocks, last log record.
    fn stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyDict>> {
        let s = detached(py, || self.db().stats().map_err(engine_err))?;
        let d = PyDict::new(py);
        d.set_item("tables", s.tables)?;
        d.set_item("series", s.series)?;
        d.set_item("head_rows", s.head_rows)?;
        d.set_item("head_bytes", s.head_bytes)?;
        d.set_item("blocks", s.blocks)?;
        d.set_item("last_lsn", s.last_lsn)?;
        Ok(d)
    }

    /// Checkpoints and closes the database, for every handle on it. Results already returned
    /// stay readable.
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        detached(py, || self.inner.close().map_err(engine_err))
    }

    fn __enter__(slf: Bound<'_, Self>) -> Bound<'_, Self> {
        slf
    }

    #[pyo3(signature = (*_args))]
    fn __exit__(&self, py: Python<'_>, _args: &Bound<'_, PyTuple>) -> PyResult<bool> {
        self.close(py)?;
        Ok(false)
    }

    fn __repr__(&self) -> String {
        format!(
            "tritan.Db({:?}, precision={:?})",
            self.inner.path.display().to_string(),
            precision_name(self.inner.precision)
        )
    }
}

/// The table's fields and its series' tag keys and values, for the SQL compiler.
pub(crate) fn table_info(db: &tritan::Db, name: &str) -> Result<tritan_sql::TableInfo, String> {
    let def = db
        .table(name)
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("no table {name:?}"))?;
    let mut tags: std::collections::BTreeMap<String, std::collections::BTreeSet<String>> =
        std::collections::BTreeMap::new();
    for (_, t) in db
        .series_list(name, &[] as &[TagFilter])
        .map_err(|e| e.to_string())?
    {
        for (k, v) in t {
            tags.entry(k).or_default().insert(v);
        }
    }
    Ok(tritan_sql::TableInfo {
        fields: def.fields,
        tags,
    })
}

#[pymodule]
fn _native(m: &Bound<'_, PyModule>) -> PyResult<()> {
    let py = m.py();
    m.add_function(wrap_pyfunction!(connect, m)?)?;
    m.add_class::<Db>()?;
    m.add_class::<ingest::Writer>()?;
    m.add_class::<result::Result>()?;
    m.add_class::<query::PyQuery>()?;
    m.add_class::<query::PyAgg>()?;
    query::register(m)?;
    for (name, ty) in [
        ("Warning", py.get_type::<Warning>()),
        ("Error", py.get_type::<Error>()),
        ("InterfaceError", py.get_type::<InterfaceError>()),
        ("DatabaseError", py.get_type::<DatabaseError>()),
        ("DataError", py.get_type::<DataError>()),
        ("OperationalError", py.get_type::<OperationalError>()),
        ("IntegrityError", py.get_type::<IntegrityError>()),
        ("InternalError", py.get_type::<InternalError>()),
        ("ProgrammingError", py.get_type::<ProgrammingError>()),
        ("NotSupportedError", py.get_type::<NotSupportedError>()),
        ("InvalidError", py.get_type::<InvalidError>()),
        ("SqlError", py.get_type::<SqlError>()),
        ("CorruptError", py.get_type::<CorruptError>()),
        ("IoError", py.get_type::<IoError>()),
        ("PoisonedError", py.get_type::<PoisonedError>()),
        ("LockedError", py.get_type::<LockedError>()),
    ] {
        m.add(name, ty)?;
    }
    Ok(())
}
