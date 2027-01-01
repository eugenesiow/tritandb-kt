//! Queries and their results.
//!
//! A query runs on the libuv pool; an `AbortSignal` stops it between series. The result keeps
//! the engine's batches, so it can be read more than once: as columns (numeric columns are
//! typed arrays over Rust memory, handed over without a copy) or as an Arrow IPC stream.

use crate::{Job, engine_err, fail, guarded, invalid};
use napi::bindgen_prelude::*;
use napi_derive::napi;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use tritan::{Query, RecordBatch, Value, Values};
use tritan_sql::handle::Shared;
use tritan_sql::{OutCol, Params, Plan};

/// A bound parameter: a string, a number (f64), a bigint (i64) or a boolean.
pub type Param = Either4<String, f64, BigInt, bool>;

/// A bigint as i64, refusing values out of range.
pub(crate) fn i64_of(b: &BigInt) -> Result<i64> {
    match b.get_i64() {
        (v, true) => Ok(v),
        _ => Err(invalid("bigint out of the 64-bit integer range")),
    }
}

pub(crate) fn value_of(p: Param) -> Result<Value> {
    Ok(match p {
        Either4::A(s) => Value::Str(s),
        Either4::B(x) => Value::F64(x),
        Either4::C(b) => Value::I64(i64_of(&b)?),
        Either4::D(b) => Value::Bool(b),
    })
}

fn params_of(p: Option<Either<Vec<Param>, HashMap<String, Param>>>) -> Result<Params> {
    let mut out = Params::new();
    match p {
        None => {}
        Some(Either::A(list)) => {
            for v in list {
                out = out.push(value_of(v)?);
            }
        }
        Some(Either::B(map)) => {
            for (k, v) in map {
                out = out.set(k, value_of(v)?);
            }
        }
    }
    Ok(out)
}

type Planner = Box<dyn FnOnce(&Shared) -> Result<Plan> + Send>;

/// A query on the libuv pool, cancelled when its signal aborts.
pub struct QueryJob {
    sh: Arc<Shared>,
    plan: Option<Planner>,
    aborted: Arc<AtomicBool>,
}

impl Task for QueryJob {
    type Output = NativeResult;
    type JsValue = NativeResult;

    fn compute(&mut self) -> Result<NativeResult> {
        let planner = self
            .plan
            .take()
            .ok_or_else(|| fail("TRITAN_INTERNAL", "query ran twice"))?;
        let sh = Arc::clone(&self.sh);
        let aborted = Arc::clone(&self.aborted);
        guarded(move || {
            let plan = planner(&sh)?;
            let cancel = || aborted.load(Ordering::Relaxed);
            let rows = sh.db.query_with(&plan.query, &cancel);
            if aborted.load(Ordering::Relaxed) {
                return Err(fail("ABORT_ERR", "the query was aborted"));
            }
            let batches: Vec<RecordBatch> = rows.map_err(engine_err)?.collect();
            Ok(NativeResult {
                order: tritan_sql::row_order(&plan, &batches),
                plan,
                batches,
                per_second: sh.per_second(),
            })
        })
    }

    fn resolve(&mut self, _env: Env, output: NativeResult) -> Result<NativeResult> {
        Ok(output)
    }
}

fn start(
    sh: &Arc<Shared>,
    plan: impl FnOnce(&Shared) -> Result<Plan> + Send + 'static,
    signal: Option<AbortSignal>,
) -> AsyncTask<QueryJob> {
    let aborted = Arc::new(AtomicBool::new(false));
    if let Some(s) = &signal {
        let flag = Arc::clone(&aborted);
        s.on_abort(move || flag.store(true, Ordering::Relaxed));
    }
    AsyncTask::with_optional_signal(
        QueryJob {
            sh: Arc::clone(sh),
            plan: Some(Box::new(plan)),
            aborted,
        },
        signal,
    )
}

pub(crate) fn sql(
    sh: &Arc<Shared>,
    query: String,
    params: Option<Either<Vec<Param>, HashMap<String, Param>>>,
    signal: Option<AbortSignal>,
) -> Result<AsyncTask<QueryJob>> {
    let params = params_of(params)?;
    Ok(start(
        sh,
        move |sh| {
            let ps = sh.per_second();
            let table_of = |name: &str| tritan_sql::table_info(&sh.db, name);
            tritan_sql::compile(&query, &params, &table_of, ps, now_units(ps))
                .map_err(|e| fail("TRITAN_SQL", e))
        },
        signal,
    ))
}

pub(crate) fn query(
    sh: &Arc<Shared>,
    q: Query,
    signal: Option<AbortSignal>,
) -> AsyncTask<QueryJob> {
    start(
        sh,
        move |sh| tritan_sql::query_plan(&sh.db, q).map_err(engine_err),
        signal,
    )
}

pub(crate) fn latest(
    sh: &Arc<Shared>,
    table: String,
    fields: Option<Vec<String>>,
    signal: Option<AbortSignal>,
) -> AsyncTask<QueryJob> {
    start(
        sh,
        move |sh| {
            let fields = match fields {
                Some(f) => f,
                None => sh
                    .db
                    .table(&table)
                    .map_err(engine_err)?
                    .map(|t| t.fields.into_iter().map(|f| f.name).collect())
                    .unwrap_or_default(),
            };
            tritan_sql::query_plan(&sh.db, Query::latest(table, fields)).map_err(engine_err)
        },
        signal,
    )
}

fn now_units(per_second: i64) -> i64 {
    tritan_sql::ingest::convert_ts(crate::now_ns(), 1_000_000_000, per_second).unwrap_or(0)
}

/// One column of a result. Exactly one of the value fields is set, by `kind`; `nulls` marks
/// null rows with 1 and is absent when there are none.
#[napi(object)]
pub struct ColumnData {
    /// The column name.
    pub name: String,
    /// `"timestamp"` (database units), `"str"`, `"f64"`, `"i64"` or `"bool"`.
    pub kind: String,
    /// f64 values.
    pub f64: Option<Float64Array>,
    /// i64 or timestamp values.
    pub i64: Option<BigInt64Array>,
    /// bool values, 0 or 1.
    pub bool: Option<Uint8Array>,
    /// String values (null where null).
    pub str: Option<Vec<Option<String>>>,
    /// Tag values, dictionary-encoded: the distinct values (null for a series without the
    /// tag)...
    pub dict: Option<Vec<Option<String>>>,
    /// ...and each row's index into them.
    pub codes: Option<Uint32Array>,
    /// 1 where the row is null.
    pub nulls: Option<Uint8Array>,
}

/// Column data with the addresses of its buffers (a test hook).
#[napi(object)]
pub struct ColumnsWithAddresses {
    /// The columns.
    pub columns: Vec<ColumnData>,
    /// Per column, the Rust buffer's address (0 for strings).
    pub addresses: Vec<f64>,
}

/// A query result (wrapped by `Result` in JavaScript).
#[napi]
pub struct NativeResult {
    plan: Plan,
    batches: Vec<RecordBatch>,
    order: Vec<(usize, usize)>,
    per_second: i64,
}

/// Runs of consecutive rows of one batch, so columns copy slices.
fn runs(order: &[(usize, usize)]) -> Vec<(usize, usize, usize)> {
    let mut out: Vec<(usize, usize, usize)> = Vec::new();
    for &(b, r) in order {
        match out.last_mut() {
            Some((lb, _, hi)) if *lb == b && *hi == r => *hi += 1,
            _ => out.push((b, r, r + 1)),
        }
    }
    out
}

/// Values and nulls gathered run by run.
struct Gather<T> {
    vals: Vec<T>,
    nulls: Vec<u8>,
    any_null: bool,
}

impl<T: Clone> Gather<T> {
    fn new(n: usize) -> Gather<T> {
        Gather {
            vals: Vec::with_capacity(n),
            nulls: Vec::with_capacity(n),
            any_null: false,
        }
    }

    fn run(&mut self, vals: &[T], validity: Option<&[bool]>) {
        self.vals.extend_from_slice(vals);
        match validity {
            None => self.nulls.resize(self.nulls.len() + vals.len(), 0),
            Some(v) => {
                self.any_null |= v.iter().any(|ok| !ok);
                self.nulls.extend(v.iter().map(|&ok| u8::from(!ok)));
            }
        }
    }

    fn repeat(&mut self, v: Option<T>, n: usize, fill: T) {
        self.any_null |= v.is_none() && n > 0;
        let null = u8::from(v.is_none());
        self.vals.extend(std::iter::repeat_n(v.unwrap_or(fill), n));
        self.nulls.extend(std::iter::repeat_n(null, n));
    }

    fn nulls(&mut self) -> Option<Uint8Array> {
        self.any_null
            .then(|| Uint8Array::new(std::mem::take(&mut self.nulls)))
    }
}

fn kind(c: &OutCol) -> &'static str {
    match c {
        OutCol::Time(_) => "timestamp",
        OutCol::Tag { .. } => "str",
        OutCol::Value { ty, .. } => tritan_sql::ingest::type_name(*ty),
    }
}

impl NativeResult {
    /// A column, and the address of the values buffer handed to JavaScript (0 for strings).
    fn column(&self, c: &OutCol) -> (ColumnData, usize) {
        let mut addr = 0usize;
        let n = self.order.len();
        let runs = runs(&self.order);
        let mut out = ColumnData {
            name: c.name().to_owned(),
            kind: kind(c).to_owned(),
            f64: None,
            i64: None,
            bool: None,
            str: None,
            dict: None,
            codes: None,
            nulls: None,
        };
        match c {
            OutCol::Time(_) => {
                let mut g = Gather::new(n);
                for &(b, lo, hi) in &runs {
                    match self.plan.fixed_time {
                        Some(t) => g.repeat(Some(t), hi - lo, 0),
                        None => g.run(&self.batches[b].ts[lo..hi], None),
                    }
                }
                addr = g.vals.as_ptr() as usize;
                out.i64 = Some(BigInt64Array::new(g.vals));
            }
            OutCol::Tag { key, .. } => {
                // A tag is constant over a run: one dictionary entry per distinct value.
                let mut dict: Vec<Option<String>> = Vec::new();
                let mut index: HashMap<Option<&str>, u32> = HashMap::new();
                let mut codes: Vec<u32> = Vec::with_capacity(n);
                for &(b, lo, hi) in &runs {
                    let tag = self.batches[b]
                        .tags
                        .iter()
                        .find(|(k, _)| k == key)
                        .map(|(_, v)| v.as_str());
                    let code = *index.entry(tag).or_insert_with(|| {
                        dict.push(tag.map(str::to_owned));
                        u32::try_from(dict.len() - 1).unwrap_or(u32::MAX)
                    });
                    codes.extend(std::iter::repeat_n(code, hi - lo));
                }
                out.dict = Some(dict);
                out.codes = Some(Uint32Array::new(codes));
            }
            OutCol::Value { index, ty, .. } => {
                let col = |b: usize| &self.batches[b].columns[*index];
                let valid =
                    |b: usize, lo: usize, hi: usize| col(b).validity.as_ref().map(|v| &v[lo..hi]);
                match ty {
                    tritan::ColumnType::F64 => {
                        let mut g = Gather::new(n);
                        for &(b, lo, hi) in &runs {
                            match &col(b).values {
                                Values::F64(v) => g.run(&v[lo..hi], valid(b, lo, hi)),
                                _ => g.repeat(None, hi - lo, 0.0),
                            }
                        }
                        out.nulls = g.nulls();
                        addr = g.vals.as_ptr() as usize;
                        out.f64 = Some(Float64Array::new(g.vals));
                    }
                    tritan::ColumnType::I64 => {
                        let mut g = Gather::new(n);
                        for &(b, lo, hi) in &runs {
                            match &col(b).values {
                                Values::I64(v) => g.run(&v[lo..hi], valid(b, lo, hi)),
                                _ => g.repeat(None, hi - lo, 0),
                            }
                        }
                        out.nulls = g.nulls();
                        addr = g.vals.as_ptr() as usize;
                        out.i64 = Some(BigInt64Array::new(g.vals));
                    }
                    tritan::ColumnType::Bool => {
                        let mut g = Gather::new(n);
                        for &(b, lo, hi) in &runs {
                            match &col(b).values {
                                Values::Bool(v) => {
                                    let bytes: Vec<u8> =
                                        v[lo..hi].iter().map(|&x| u8::from(x)).collect();
                                    g.run(&bytes, valid(b, lo, hi));
                                }
                                _ => g.repeat(None, hi - lo, 0),
                            }
                        }
                        out.nulls = g.nulls();
                        addr = g.vals.as_ptr() as usize;
                        out.bool = Some(Uint8Array::new(g.vals));
                    }
                    tritan::ColumnType::Str => {
                        let mut v: Vec<Option<String>> = Vec::with_capacity(n);
                        for &(b, lo, hi) in &runs {
                            match &col(b).values {
                                Values::Str(s) => {
                                    let ok = valid(b, lo, hi);
                                    v.extend(s[lo..hi].iter().enumerate().map(|(i, x)| {
                                        ok.is_none_or(|ok| ok[i]).then(|| x.clone())
                                    }));
                                }
                                _ => v.extend(std::iter::repeat_n(None, hi - lo)),
                            }
                        }
                        out.str = Some(v);
                    }
                    tritan::ColumnType::Histogram => {
                        let v = runs
                            .iter()
                            .flat_map(|&(b, lo, hi)| {
                                (lo..hi).map(move |r| match col(b).get(r) {
                                    Some(tritan::Value::Histogram(h)) => {
                                        Some(tritan_sql::histogram_json(&h))
                                    }
                                    _ => None,
                                })
                            })
                            .collect();
                        out.str = Some(v);
                    }
                }
            }
        }
        (out, addr)
    }
}

#[napi]
impl NativeResult {
    /// Column names, in order.
    #[napi(getter)]
    pub fn columns(&self) -> Vec<String> {
        self.plan
            .columns
            .iter()
            .map(|c| c.name().to_owned())
            .collect()
    }

    /// Column kinds, in order: "timestamp", "str", "f64", "i64" or "bool".
    #[napi(getter)]
    pub fn kinds(&self) -> Vec<&'static str> {
        self.plan.columns.iter().map(kind).collect()
    }

    /// Number of rows.
    #[napi(getter)]
    pub fn num_rows(&self) -> u32 {
        u32::try_from(self.order.len()).unwrap_or(u32::MAX)
    }

    /// Timestamp units per second.
    #[napi(getter)]
    pub fn per_second(&self) -> i64 {
        self.per_second
    }

    /// Every column's data.
    #[napi]
    pub fn column_data(&self) -> Vec<ColumnData> {
        self.plan.columns.iter().map(|c| self.column(c).0).collect()
    }

    /// Test hook: the column data plus, per column, the address of the Rust buffer its values
    /// were built in (0 for strings), to check that JavaScript receives it without a copy.
    #[napi(js_name = "_columnDataWithAddresses")]
    pub fn column_data_with_addresses(&self) -> ColumnsWithAddresses {
        let (columns, addresses) = self
            .plan
            .columns
            .iter()
            .map(|c| {
                let (d, a) = self.column(c);
                (d, a as f64)
            })
            .unzip();
        ColumnsWithAddresses { columns, addresses }
    }

    /// The result as an Arrow IPC stream, laid out as the server's `format=arrow`.
    #[napi]
    pub fn to_arrow_ipc(&self) -> Buffer {
        tritan_server::output::arrow_stream(&self.plan, &self.batches, self.per_second).into()
    }
}

/// So `Job<NativeResult>` and `AsyncTask` can carry results between threads.
#[allow(dead_code)]
fn assert_send() {
    fn send<T: Send>() {}
    send::<NativeResult>();
    send::<Job<NativeResult>>();
}
