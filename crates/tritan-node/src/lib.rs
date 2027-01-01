//! Node.js bindings for TritanDB: the native half of the `tritandb` npm package.
//!
//! The public API is the JavaScript in `index.js`, which wraps these classes: it converts
//! times, builds queries, and turns this module's errors into `TritanError`s with a `code`.
//! Errors cross as `"<CODE>: <message>"`, because an async task can only reject with napi's own
//! statuses.
//!
//! Work that touches disk or runs a query is an `AsyncTask` on the libuv thread pool, so it
//! never blocks the event loop. A panic becomes a `TRITAN_INTERNAL` error.

mod builder;
mod result;
mod write;

use napi::bindgen_prelude::*;
use napi_derive::napi;
use std::collections::HashMap;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tritan::{ColumnType, SyncMode, TagFilter};
use tritan_sql::handle::{self, Shared};
use tritan_sql::timefmt::parse_duration;

pub(crate) use write::NativeWriter;

/// An error with one of the binding's codes.
pub(crate) fn fail(code: &str, msg: impl std::fmt::Display) -> Error {
    Error::new(Status::GenericFailure, format!("{code}: {msg}"))
}

/// `TRITAN_INVALID`.
pub(crate) fn invalid(msg: impl std::fmt::Display) -> Error {
    fail("TRITAN_INVALID", msg)
}

/// The code of an engine error.
pub(crate) fn engine_err(e: tritan::Error) -> Error {
    let code = match &e {
        tritan::Error::Io(_) => "TRITAN_IO",
        tritan::Error::Corrupt(_) => "TRITAN_CORRUPT",
        tritan::Error::Invalid(_) => "TRITAN_INVALID",
        tritan::Error::Poisoned => "TRITAN_POISONED",
        tritan::Error::Locked(_) => "TRITAN_LOCKED",
    };
    fail(code, e)
}

/// Runs `f`, turning a panic into `TRITAN_INTERNAL`.
pub(crate) fn guarded<T>(f: impl FnOnce() -> Result<T>) -> Result<T> {
    catch_unwind(AssertUnwindSafe(f)).unwrap_or_else(|p| {
        let why = p
            .downcast_ref::<&str>()
            .map(|s| (*s).to_owned())
            .or_else(|| p.downcast_ref::<String>().cloned())
            .unwrap_or_else(|| "panic".to_owned());
        Err(fail(
            "TRITAN_INTERNAL",
            format!("internal error (please report it): {why}"),
        ))
    })
}

type Work<T> = Box<dyn FnOnce() -> Result<T> + Send>;

/// A closure run on the libuv thread pool; its result resolves the Promise.
pub struct Job<T> {
    work: Option<Work<T>>,
}

impl<T: ToNapiValue + TypeName + Send + 'static> Task for Job<T> {
    type Output = T;
    type JsValue = T;

    fn compute(&mut self) -> Result<T> {
        let work = self
            .work
            .take()
            .ok_or_else(|| fail("TRITAN_INTERNAL", "job ran twice"))?;
        guarded(work)
    }

    fn resolve(&mut self, _env: Env, output: T) -> Result<T> {
        Ok(output)
    }
}

/// A Promise for `f`'s result, computed off the event loop.
pub(crate) fn job<T: ToNapiValue + TypeName + Send + 'static>(
    f: impl FnOnce() -> Result<T> + Send + 'static,
) -> AsyncTask<Job<T>> {
    AsyncTask::new(Job {
        work: Some(Box::new(f)),
    })
}

/// A duration string ("15m", "1h", "1 day").
pub(crate) fn duration(s: &str) -> Result<Duration> {
    let ns = parse_duration(s).ok_or_else(|| invalid(format!("not a duration: {s:?}")))?;
    let ns = u64::try_from(ns).map_err(|_| invalid("a duration must be positive"))?;
    Ok(Duration::from_nanos(ns))
}

fn type_of(s: &str) -> Result<ColumnType> {
    Ok(match s {
        "f64" | "float" => ColumnType::F64,
        "i64" | "int" => ColumnType::I64,
        "bool" => ColumnType::Bool,
        "str" | "string" => ColumnType::Str,
        "histogram" => ColumnType::Histogram,
        _ => {
            return Err(invalid(format!(
                "field type {s:?}: expected \"f64\", \"i64\", \"bool\", \"str\" or \"histogram\""
            )));
        }
    })
}

/// Field names and types, in the caller's order.
fn fields_of(names: Vec<String>, types: Vec<String>) -> Result<Vec<(String, ColumnType)>> {
    if names.len() != types.len() {
        return Err(invalid("field names and types differ in length"));
    }
    names
        .into_iter()
        .zip(types)
        .map(|(n, t)| Ok((n, type_of(&t)?)))
        .collect()
}

/// Options for `open`.
#[napi(object)]
pub struct OpenOptions {
    /// `"s"`, `"ms"` (the default for a new database), `"us"` or `"ns"`.
    pub precision: Option<String>,
    /// `"always"`, `"never"` or an interval such as `"1s"`.
    pub sync: Option<String>,
    /// Drop days older than this many days.
    pub retention_days: Option<u32>,
}

/// Test hook: where a typed array's data lives.
#[napi(js_name = "_addressOf")]
pub fn address_of(a: Either3<Float64Array, BigInt64Array, Uint8Array>) -> f64 {
    (match &a {
        Either3::A(x) => x.as_ptr() as usize,
        Either3::B(x) => x.as_ptr() as usize,
        Either3::C(x) => x.as_ptr() as usize,
    }) as f64
}

/// Opens (or creates) the database in `path`; a directory already open in this process
/// returns the same database.
#[napi]
pub fn open(path: String, options: Option<OpenOptions>) -> Result<AsyncTask<Job<NativeDb>>> {
    let o = options.unwrap_or(OpenOptions {
        precision: None,
        sync: None,
        retention_days: None,
    });
    let precision = o
        .precision
        .as_deref()
        .map(handle::precision_of)
        .transpose()
        .map_err(engine_err)?;
    let sync = match o.sync.as_deref() {
        None => None,
        Some("always") => Some(SyncMode::Always),
        Some("never") => Some(SyncMode::Never),
        Some(s) => Some(SyncMode::Interval(duration(s)?)),
    };
    let retention = o.retention_days;
    Ok(job(move || {
        handle::connect(&PathBuf::from(path), precision, sync, retention)
            .map(|inner| NativeDb { inner })
            .map_err(engine_err)
    }))
}

/// A field of a table.
#[napi(object)]
pub struct FieldInfo {
    /// Name.
    pub name: String,
    /// `"f64"`, `"i64"`, `"bool"` or `"str"`.
    pub r#type: String,
}

/// Storage statistics (counts as numbers; exact below 2^53).
#[napi(object)]
pub struct Stats {
    /// Tables in the catalog.
    pub tables: u32,
    /// Series in the catalog.
    pub series: f64,
    /// Unsealed points in memory.
    pub head_rows: f64,
    /// Estimated memory of the unsealed points.
    pub head_bytes: f64,
    /// Blocks in the index.
    pub blocks: f64,
    /// The last log record written.
    pub last_lsn: f64,
}

/// An open database (wrapped by `Db` in JavaScript).
#[napi]
pub struct NativeDb {
    pub(crate) inner: Arc<Shared>,
}

#[napi]
impl NativeDb {
    /// The canonical path.
    #[napi(getter)]
    pub fn path(&self) -> String {
        self.inner.path.display().to_string()
    }

    /// The timestamp unit: "s", "ms", "us" or "ns".
    #[napi(getter)]
    pub fn precision(&self) -> &'static str {
        handle::precision_name(self.inner.precision)
    }

    /// Creates a table with typed fields, in this order.
    #[napi]
    pub fn create_table(
        &self,
        name: String,
        names: Vec<String>,
        types: Vec<String>,
    ) -> Result<AsyncTask<Job<()>>> {
        let fields = fields_of(names, types)?;
        let sh = Arc::clone(&self.inner);
        Ok(job(move || {
            let f: Vec<(&str, ColumnType)> = fields.iter().map(|(n, t)| (n.as_str(), *t)).collect();
            sh.db.create_table(&name, &f).map_err(engine_err)
        }))
    }

    /// Adds fields to a table.
    #[napi]
    pub fn add_fields(
        &self,
        table: String,
        names: Vec<String>,
        types: Vec<String>,
    ) -> Result<AsyncTask<Job<()>>> {
        let fields = fields_of(names, types)?;
        let sh = Arc::clone(&self.inner);
        Ok(job(move || {
            let f: Vec<(&str, ColumnType)> = fields.iter().map(|(n, t)| (n.as_str(), *t)).collect();
            sh.db.add_fields(&table, &f).map_err(engine_err)
        }))
    }

    /// Table names, in creation order.
    #[napi]
    pub fn tables(&self) -> AsyncTask<Job<Vec<String>>> {
        let sh = Arc::clone(&self.inner);
        job(move || {
            Ok(sh
                .db
                .tables()
                .map_err(engine_err)?
                .into_iter()
                .map(|t| t.name)
                .collect())
        })
    }

    /// A table's fields, or null if there is no such table.
    #[napi]
    pub fn table(&self, name: String) -> AsyncTask<Job<Option<Vec<FieldInfo>>>> {
        let sh = Arc::clone(&self.inner);
        job(move || {
            Ok(sh.db.table(&name).map_err(engine_err)?.map(|t| {
                t.fields
                    .into_iter()
                    .map(|f| FieldInfo {
                        name: f.name,
                        r#type: tritan_sql::ingest::type_name(f.column_type).to_owned(),
                    })
                    .collect()
            }))
        })
    }

    /// The tags of each series of a table whose tags match `where` (key -> value).
    #[napi]
    pub fn series(
        &self,
        table: String,
        r#where: Option<HashMap<String, String>>,
    ) -> AsyncTask<Job<Vec<HashMap<String, String>>>> {
        let sh = Arc::clone(&self.inner);
        job(move || {
            let filters: Vec<TagFilter> = r#where
                .unwrap_or_default()
                .into_iter()
                .map(|(k, v)| TagFilter::Eq(k, v))
                .collect();
            Ok(sh
                .db
                .series_list(&table, &filters)
                .map_err(engine_err)?
                .into_iter()
                .map(|(_, tags)| tags.into_iter().collect())
                .collect())
        })
    }

    /// A writer: points buffer in memory until `commit`.
    #[napi]
    pub fn writer(&self) -> NativeWriter {
        NativeWriter::new(Arc::clone(&self.inner))
    }

    /// Columnar write in one commit (see `write::Columns`).
    #[napi]
    pub fn write_columns(
        &self,
        table: String,
        columns: Vec<write::Column>,
        tags: Vec<String>,
        time: String,
    ) -> Result<AsyncTask<Job<u32>>> {
        write::write_columns(&self.inner, table, columns, tags, time)
    }

    /// Writes an Arrow IPC stream in one commit.
    #[napi]
    pub fn write_ipc(
        &self,
        table: String,
        data: Uint8Array,
        tags: Vec<String>,
        time: String,
    ) -> AsyncTask<Job<u32>> {
        write::write_ipc(&self.inner, table, data, tags, time)
    }

    /// Writes line protocol in one commit; `precision` is the timestamps' unit.
    #[napi]
    pub fn write_lp(&self, text: String, precision: String) -> Result<AsyncTask<Job<u32>>> {
        let from = handle::precision_of(&precision)
            .map_err(engine_err)?
            .per_second();
        let sh = Arc::clone(&self.inner);
        Ok(job(move || {
            let n = tritan_sql::ingest::write_lp(&sh.db, text.as_bytes(), from, now_ns())
                .map_err(engine_err)?;
            u32::try_from(n).map_err(|_| invalid("too many points"))
        }))
    }

    /// Runs SQL with bound parameters (an array for `$1`..., an object for `$name`).
    #[napi]
    pub fn sql(
        &self,
        query: String,
        params: Option<Either<Vec<result::Param>, HashMap<String, result::Param>>>,
        signal: Option<AbortSignal>,
    ) -> Result<AsyncTask<result::QueryJob>> {
        result::sql(&self.inner, query, params, signal)
    }

    /// Runs a builder query, given as JSON steps (see `builder`).
    #[napi]
    pub fn query(
        &self,
        spec: String,
        signal: Option<AbortSignal>,
    ) -> Result<AsyncTask<result::QueryJob>> {
        let q = builder::build(&spec, self.inner.per_second())?;
        Ok(result::query(&self.inner, q, signal))
    }

    /// The last value of each field per series.
    #[napi]
    pub fn latest(
        &self,
        table: String,
        fields: Option<Vec<String>>,
        signal: Option<AbortSignal>,
    ) -> AsyncTask<result::QueryJob> {
        result::latest(&self.inner, table, fields, signal)
    }

    /// Makes every commit so far durable.
    #[napi]
    pub fn sync(&self) -> AsyncTask<Job<()>> {
        let sh = Arc::clone(&self.inner);
        job(move || sh.db.sync().map_err(engine_err))
    }

    /// Seals buffered points into segment files and trims the log.
    #[napi]
    pub fn checkpoint(&self) -> AsyncTask<Job<()>> {
        let sh = Arc::clone(&self.inner);
        job(move || sh.db.checkpoint().map_err(engine_err))
    }

    /// Compacts every closed day now; resolves to how many days were rewritten.
    #[napi]
    pub fn compact(&self) -> AsyncTask<Job<u32>> {
        let sh = Arc::clone(&self.inner);
        job(move || {
            let n = sh.db.compact().map_err(engine_err)?;
            Ok(u32::try_from(n).unwrap_or(u32::MAX))
        })
    }

    /// Drops whole days older than `time` (database units).
    #[napi]
    pub fn drop_before(&self, time: BigInt) -> Result<AsyncTask<Job<()>>> {
        let ts = result::i64_of(&time)?;
        let sh = Arc::clone(&self.inner);
        Ok(job(move || sh.db.drop_before(ts).map_err(engine_err)))
    }

    /// Storage statistics.
    #[napi]
    pub fn stats(&self) -> AsyncTask<Job<Stats>> {
        let sh = Arc::clone(&self.inner);
        job(move || {
            let s = sh.db.stats().map_err(engine_err)?;
            Ok(Stats {
                tables: s.tables,
                series: s.series as f64,
                head_rows: s.head_rows as f64,
                head_bytes: s.head_bytes as f64,
                blocks: s.blocks as f64,
                last_lsn: s.last_lsn as f64,
            })
        })
    }

    /// Checkpoints and closes the database, for every handle on it.
    #[napi]
    pub fn close(&self) -> AsyncTask<Job<()>> {
        let sh = Arc::clone(&self.inner);
        job(move || sh.close().map_err(engine_err))
    }
}

pub(crate) fn now_ns() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
}
