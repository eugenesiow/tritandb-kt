//! TritanDB server: an HTTP/1.1 front end over the embedded database.
//!
//! Ingest:
//! - InfluxDB line protocol: `POST /write` (v1), `/api/v2/write` (v2) and
//!   `/api/v3/write_lp` (v3), with `precision` (`ns`/`n`, `us`/`u`, `ms`, `s`, `m`, `h`;
//!   v3 also `nanosecond`, `microsecond`, `millisecond`, `second`) and gzip bodies. Measurements
//!   become tables, tags become series tags and fields become typed columns, created on first
//!   write.
//!
//! Query:
//! - SQL ([`sql`] subset) on `GET|POST /api/v1/sql` and `/api/v3/query_sql` (InfluxDB 3), with
//!   `q` and `format` (`json`, `jsonl`, `csv`, `arrow`; or by `Accept`) as parameters, form
//!   fields, a JSON body (`{"q": ..., "format": ...}`) or, for `/api/v1/sql`, a plain-text
//!   body. Results stream in chunks of about 1 MB ([`output`]); a client that disconnects
//!   cancels the query.
//!
//! - Both query languages take bound parameters, as InfluxDB does: `params`, a JSON object of
//!   values by placeholder (`{"host": "a"}` for `$host`, `{"1": 5}` for `$1`) or an array of
//!   positional values, as a URL or form parameter or, for SQL, in the JSON body. Values are
//!   data, never query text ([`sql::Params`]).
//!
//! - InfluxQL ([`influx`]) on `GET|POST /query` (InfluxDB 1.x JSON, `epoch`, several
//!   statements, `SHOW` metadata) and, for one `SELECT`, `/api/v3/query_influxql` with the SQL
//!   endpoint's formats.
//!
//! OpenTelemetry: OTLP/HTTP metrics (protobuf or JSON) on `POST /v1/metrics`; see [`otlp`].
//!
//! Prometheus: remote write 1.0 and 2.0 on `POST /api/v1/write`, and the query API
//! (`/api/v1/query`, `query_range`, `series`, `labels`, `label/<name>/values`) over a PromQL
//! subset; see [`prom`].
//!
//! Operations: `GET /ping`, `/health`, `/metrics`; `POST /api/v1/admin/compact` (optional
//! `start` and `end`, Unix seconds or RFC 3339, to force closed days in that range) compacts
//! now and lists the days compacted. Day-close compaction otherwise runs on its own thread
//! ([`compact`]).
//!
//! The server is one process over one database directory. Connections are served one thread
//! each, up to a limit (then 503); writes go through a bounded queue to one writer thread
//! (then 429), see [`ingest`].

pub mod arrow;
pub mod compact;
pub mod http;
pub mod influx;
pub mod ingest;
pub use tritan_sql::json;
pub mod metrics;
pub mod otlp;
pub mod output;
pub mod prom;

// The SQL and InfluxQL compiler, line protocol and time helpers live in `tritan-sql`, shared
// with the language bindings.
pub use tritan_sql as sql;
pub use tritan_sql::{lp, timefmt};

use http::{Conn, ReadError, Request, Response};
use ingest::{Ingest, Points, WriteError};
use metrics::Metrics;
use std::io;
use std::net::{SocketAddr, TcpListener};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tritan::{Db, Precision};

/// Server settings.
#[derive(Debug, Clone)]
pub struct Config {
    /// Address to listen on.
    pub listen: SocketAddr,
    /// Most open connections; more are answered 503.
    pub max_connections: usize,
    /// Write requests queued before 429.
    pub queue: usize,
    /// Largest request body (after gzip), in bytes.
    pub max_body: usize,
    /// Idle time before a persistent connection is closed.
    pub idle_timeout: Duration,
    /// Compact closed days on a background thread, after each checkpoint and at this interval;
    /// `None` compacts only on request. Open the database with `CompactionMode::Manual` so
    /// that checkpoints do not also compact on the writer's thread.
    pub compaction_interval: Option<Duration>,
    /// OTLP naming and resource attributes.
    pub otlp: otlp::OtlpConfig,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            listen: SocketAddr::from(([127, 0, 0, 1], 8086)),
            max_connections: 512,
            queue: 64,
            max_body: 64 << 20,
            idle_timeout: Duration::from_secs(60),
            compaction_interval: Some(Duration::from_secs(300)),
            otlp: otlp::OtlpConfig::default(),
        }
    }
}

/// Shared state of the request handlers.
pub(crate) struct State {
    db: Db,
    ingest: Ingest,
    metrics: Arc<Metrics>,
    precision: Precision,
    max_body: usize,
    otlp: otlp::OtlpConfig,
}

/// A running server.
pub struct Server {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    accept: Option<JoinHandle<()>>,
    writer: Option<JoinHandle<()>>,
    compactor: Option<compact::Compactor>,
    db: Db,
}

impl Server {
    /// Binds and starts serving `db`.
    pub fn start(db: Db, cfg: Config) -> io::Result<Server> {
        let listener = TcpListener::bind(cfg.listen)?;
        let addr = listener.local_addr()?;
        let metrics = Arc::new(Metrics::default());
        let (ingest, writer) = Ingest::start(db.clone(), cfg.queue, Arc::clone(&metrics));
        let precision = db.precision().map_err(io::Error::other)?;
        let compactor = match cfg.compaction_interval {
            Some(every) => Some(compact::Compactor::start(
                db.clone(),
                every,
                Arc::clone(&metrics),
            )?),
            None => None,
        };
        let state = Arc::new(State {
            db: db.clone(),
            ingest,
            metrics,
            precision,
            max_body: cfg.max_body,
            otlp: cfg.otlp.clone(),
        });
        let stop = Arc::new(AtomicBool::new(false));
        let stop2 = Arc::clone(&stop);
        let accept = std::thread::Builder::new()
            .name("tritan-accept".into())
            .spawn(move || accept_loop(listener, state, cfg, stop2))?;
        Ok(Server {
            addr,
            stop,
            accept: Some(accept),
            writer: Some(writer),
            compactor,
            db,
        })
    }

    /// The bound address (useful with port 0).
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    /// Stops accepting and compacting, waits for the writer to drain, and closes the database
    /// (a checkpoint). Open connections are not waited for.
    pub fn shutdown(mut self) -> tritan::Result<()> {
        self.stop.store(true, Ordering::SeqCst);
        if let Some(c) = self.compactor.take() {
            c.stop(); // waits for a day being compacted
        }
        let _ = std::net::TcpStream::connect(self.addr); // wake the accept loop
        if let Some(h) = self.accept.take() {
            let _ = h.join();
        }
        // The accept loop held the last state (and so the last queue sender) it owned; handler
        // threads still running keep theirs until they finish.
        if let Some(h) = self.writer.take() {
            drop(h); // detached: it ends when every sender is gone
        }
        self.db.close()
    }
}

fn accept_loop(listener: TcpListener, state: Arc<State>, cfg: Config, stop: Arc<AtomicBool>) {
    for stream in listener.incoming() {
        if stop.load(Ordering::SeqCst) {
            break;
        }
        let Ok(stream) = stream else { continue };
        let m = &state.metrics;
        if m.http_open.load(Ordering::Relaxed) as usize >= cfg.max_connections {
            m.inc(&m.http_refused);
            let mut s = stream;
            let _ = Response::text(503, "too many connections\n").write_to(&mut s, false);
            continue;
        }
        m.inc(&m.http_open);
        let st = Arc::clone(&state);
        let (max_body, idle) = (cfg.max_body, cfg.idle_timeout);
        let spawned = std::thread::Builder::new()
            .name("tritan-conn".into())
            .spawn(move || {
                if let Ok(conn) = Conn::new(stream, max_body, idle) {
                    serve(conn, &st);
                }
                st.metrics.http_open.fetch_sub(1, Ordering::Relaxed);
            });
        if spawned.is_err() {
            state.metrics.http_open.fetch_sub(1, Ordering::Relaxed);
        }
    }
}

fn serve(mut conn: Conn, st: &State) {
    loop {
        let req = match conn.read_request() {
            Ok(r) => r,
            Err(ReadError::Bad(status, msg)) => {
                let _ = Response::text(status, msg + "\n").write_to(conn.stream(), false);
                return;
            }
            Err(ReadError::Closed | ReadError::Io(_)) => return,
        };
        st.metrics.inc(&st.metrics.http_requests);
        let keep = http::keep_alive(&req);
        match route(&req, st, &mut conn, keep) {
            Handled::Whole(resp) => {
                if resp.write_to(conn.stream(), keep).is_err() || !keep {
                    return;
                }
            }
            Handled::Streamed(ok) => {
                if !ok || !keep {
                    return;
                }
            }
        }
    }
}

/// How a request was answered.
enum Handled {
    /// A whole response, still to write.
    Whole(Response),
    /// Streamed already; false if the stream failed (the connection must close).
    Streamed(bool),
}

fn route(req: &Request, st: &State, conn: &mut Conn, keep: bool) -> Handled {
    match (req.method.as_str(), req.path.as_str()) {
        ("GET" | "POST", "/api/v1/sql" | "/api/v3/query_sql" | "/api/v3/query_influxql") => {
            sql_query(req, st, conn, keep)
        }
        ("GET" | "POST", "/query") => {
            let polls = std::cell::Cell::new(0u32);
            let cancel = || {
                polls.set(polls.get().wrapping_add(1));
                polls.get().is_multiple_of(16) && conn.peer_closed()
            };
            Handled::Whole(influx::query_v1(req, st, &cancel))
        }
        (_, p) if p.starts_with("/api/v1/") => {
            let polls = std::cell::Cell::new(0u32);
            let cancel = || {
                polls.set(polls.get().wrapping_add(1));
                polls.get().is_multiple_of(16) && conn.peer_closed()
            };
            match prom::route(req, st, &cancel) {
                Some(r) => Handled::Whole(r),
                None => Handled::Whole(route_whole(req, st)),
            }
        }
        _ => Handled::Whole(route_whole(req, st)),
    }
}

fn route_whole(req: &Request, st: &State) -> Response {
    let m = req.method.as_str();
    match (m, req.path.as_str()) {
        ("POST", "/write") => write_lp(req, st, Api::V1),
        ("POST", "/api/v2/write") => write_lp(req, st, Api::V2),
        ("POST", "/api/v3/write_lp") => write_lp(req, st, Api::V3),
        ("GET" | "HEAD", "/ping") => Response::empty(204)
            .with(
                "X-Influxdb-Version",
                "tritan-".to_owned() + env!("CARGO_PKG_VERSION"),
            )
            .with("X-Influxdb-Build", "TritanDB"),
        ("POST", "/v1/metrics" | "/api/v1/otlp/v1/metrics") => otlp::handle(req, st),
        (_, "/v1/metrics" | "/api/v1/otlp/v1/metrics") => {
            Response::text(405, "use POST\n").with("Allow", "POST")
        }
        ("GET" | "HEAD", "/health") => Response::json(200, r#"{"status":"pass"}"#),
        ("POST", "/api/v1/admin/compact") => admin_compact(req, st),
        (_, "/api/v1/admin/compact") => Response::text(405, "use POST\n").with("Allow", "POST"),
        ("GET", "/metrics") => Response::new(
            200,
            "text/plain; version=0.0.4; charset=utf-8",
            st.metrics.render(st.db.stats().ok()),
        ),
        (_, "/write" | "/api/v2/write" | "/api/v3/write_lp") => {
            Response::text(405, "use POST\n").with("Allow", "POST")
        }
        _ => Response::text(404, "not found\n"),
    }
}

/// `POST /api/v1/admin/compact`: compacts due days, quiet or not (or, with `start` and `end`,
/// every closed day in that range with more blocks than its rows need) and lists them.
fn admin_compact(req: &Request, st: &State) -> Response {
    let range = match (req.param("start"), req.param("end")) {
        (None, None) => tritan::Compaction::Now,
        (Some(a), Some(b)) => match (prom::parse_time(a), prom::parse_time(b)) {
            // Milliseconds to database units, widened to whole units.
            (Some(a), Some(b)) => {
                let per_s = i128::from(st.precision.per_second());
                let unit = |ms: i64, up: bool| {
                    let v = i128::from(ms) * per_s;
                    let v = if up { v + 999 } else { v };
                    i64::try_from(v.div_euclid(1000)).unwrap_or(if up {
                        i64::MAX
                    } else {
                        i64::MIN
                    })
                };
                tritan::Compaction::Range(unit(a, false), unit(b, true))
            }
            _ => return Response::text(400, "bad start or end\n"),
        },
        _ => return Response::text(400, "give both start and end, or neither\n"),
    };
    match compact::run(&st.db, range, &st.metrics, &AtomicBool::new(false)) {
        Ok(days) => {
            let days: Vec<String> = days
                .iter()
                .map(|&d| {
                    let date = timefmt::format_rfc3339(i64::from(d) * 86_400, 1);
                    json_str(&date[..10])
                })
                .collect();
            Response::json(
                200,
                format!(
                    r#"{{"status":"success","data":{{"days":[{}]}}}}"#,
                    days.join(",")
                ),
            )
        }
        Err(e) => Response::json(
            500,
            format!(
                r#"{{"status":"error","error":{}}}"#,
                json_str(&e.to_string())
            ),
        ),
    }
}

/// Which InfluxDB API a write came through (error bodies differ).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Api {
    V1,
    V2,
    V3,
}

fn write_error(api: Api, status: u16, msg: &str) -> Response {
    let msg = json_str(msg);
    let body = match api {
        Api::V1 => format!(r#"{{"error":{msg}}}"#),
        Api::V2 => {
            let code = match status {
                400 => "invalid",
                413 => "request too large",
                429 => "too many requests",
                _ => "internal error",
            };
            format!(r#"{{"code":"{code}","message":{msg}}}"#)
        }
        Api::V3 => format!(r#"{{"error":{msg}}}"#),
    };
    let r = Response::json(status, body);
    if status == 429 {
        r.with("Retry-After", "1")
    } else {
        r
    }
}

/// Units per second of a `precision` parameter.
fn precision_per_second(api: Api, p: Option<&str>) -> Option<i64> {
    Some(match p {
        None => 1_000_000_000,
        Some("ns" | "n") => 1_000_000_000,
        Some("us" | "u" | "µ") => 1_000_000,
        Some("ms") => 1_000,
        Some("s") => 1,
        Some("nanosecond") if api == Api::V3 => 1_000_000_000,
        Some("microsecond") if api == Api::V3 => 1_000_000,
        Some("millisecond") if api == Api::V3 => 1_000,
        Some("second") if api == Api::V3 => 1,
        Some("auto") if api == Api::V3 => 0, // by magnitude, below
        Some("m") if api == Api::V1 => -60,
        Some("h") if api == Api::V1 => -3600,
        _ => return None,
    })
}

/// Converts `ts` (in units with `per_second` per second, or `-n` seconds per unit) to the
/// database's units, flooring. `None` if out of range.
pub(crate) fn convert_ts(ts: i64, per_second: i64, db_per_second: i64) -> Option<i64> {
    let (num, den) = if per_second < 0 {
        (i128::from(-per_second) * i128::from(db_per_second), 1)
    } else {
        (i128::from(db_per_second), i128::from(per_second))
    };
    i64::try_from((i128::from(ts) * num).div_euclid(den)).ok()
}

/// v3's `auto` precision: by the magnitude of the timestamp (as InfluxDB 3 does).
fn auto_per_second(ts: i64) -> i64 {
    match ts.unsigned_abs() {
        0..5_000_000_000 => 1,
        5_000_000_000..5_000_000_000_000 => 1_000,
        5_000_000_000_000..5_000_000_000_000_000 => 1_000_000,
        _ => 1_000_000_000,
    }
}

pub(crate) fn now_ns() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| i64::try_from(d.as_nanos()).unwrap_or(i64::MAX))
}

fn write_lp(req: &Request, st: &State, api: Api) -> Response {
    let p = if api == Api::V3 {
        req.param("precision").or(Some("auto"))
    } else {
        req.param("precision")
    };
    let Some(per_second) = precision_per_second(api, p) else {
        return write_error(api, 400, &format!("bad precision {:?}", p.unwrap_or("")));
    };
    let db_ps = st.precision.per_second();
    let now = convert_ts(now_ns(), 1_000_000_000, db_ps).unwrap_or(0);
    let mut out = Points::new();
    let parsed = lp::parse_each(&req.body, |p| {
        let ts = match p.ts {
            None => now,
            Some(t) => {
                let ps = if per_second == 0 {
                    auto_per_second(t)
                } else {
                    per_second
                };
                convert_ts(t, ps, db_ps).ok_or("timestamp out of range")?
            }
        };
        out.push(
            &p.measurement,
            p.tags.iter().map(|(k, v)| (k.as_ref(), v.as_ref())),
            ts,
            p.fields.iter().map(|(k, v)| (k.as_ref(), v.clone())),
        );
        Ok(())
    });
    if let Err(e) = parsed {
        st.metrics.inc(&st.metrics.ingest_rejected_invalid);
        return write_error(api, 400, &e.to_string());
    }
    match st.ingest.write(out) {
        Ok(()) => Response::empty(204),
        Err(WriteError::Busy) => write_error(api, 429, "write queue full, retry later"),
        Err(WriteError::Invalid(m)) => write_error(api, 400, &m),
        Err(WriteError::Internal(m)) => write_error(api, 500, &m),
    }
}

pub(crate) use tritan_sql::table_info;

fn query_error(st: &State, status: u16, msg: &str) -> Handled {
    st.metrics.inc(&st.metrics.query_errors);
    Handled::Whole(Response::json(
        status,
        format!(r#"{{"error":{}}}"#, json_str(msg)),
    ))
}

/// Query parameters from a `params` value, as InfluxDB takes them: a JSON object of values by
/// placeholder name (`{"station": "KLAS"}` for `$station`, `{"1": 5}` for `$1`) or an array of
/// positional values. Values are strings, numbers or booleans.
pub(crate) fn query_params(v: Option<&json::Json>) -> Result<sql::Params, String> {
    let value = |name: &str, v: &json::Json| -> Result<tritan::Value, String> {
        Ok(match v {
            json::Json::Str(s) => tritan::Value::Str(s.clone()),
            json::Json::Int(i) => tritan::Value::I64(*i),
            json::Json::Num(x) => tritan::Value::F64(*x),
            json::Json::Bool(b) => tritan::Value::Bool(*b),
            _ => {
                return Err(format!(
                    "parameter {name}: expected a string, number or boolean"
                ));
            }
        })
    };
    let mut p = sql::Params::new();
    match v {
        None => {}
        Some(json::Json::Obj(m)) => {
            for (k, v) in m {
                p = p.set(k.clone(), value(k, v)?);
            }
        }
        Some(json::Json::Arr(a)) => {
            for (i, v) in a.iter().enumerate() {
                p = p.push(value(&format!("{}", i + 1), v)?);
            }
        }
        Some(_) => return Err("params must be a JSON object or array".into()),
    }
    Ok(p)
}

/// Parses a `params` request parameter (JSON text).
pub(crate) fn params_param(req: &Request) -> Result<sql::Params, String> {
    match req.param("params") {
        None => Ok(sql::Params::new()),
        Some(t) => query_params(Some(&json::parse(t).ok_or("params is not valid JSON")?)),
    }
}

/// The SQL text, format and parameters of a request.
fn sql_params(req: &Request) -> Result<(String, Option<String>, sql::Params), String> {
    let mut q = req.param("q").map(str::to_owned);
    let mut format = req.param("format").map(str::to_owned);
    let mut params = params_param(req)?;
    let ctype = req
        .header("content-type")
        .unwrap_or("")
        .to_ascii_lowercase();
    if req.method == "POST" && q.is_none() && !req.body.is_empty() {
        let body = std::str::from_utf8(&req.body).map_err(|_| "the body is not UTF-8")?;
        if ctype.starts_with("application/json") {
            let v = json::parse(body).ok_or("the body is not valid JSON")?;
            q = v.get("q").and_then(json::Json::as_str).map(str::to_owned);
            if params.is_empty() {
                params = query_params(v.get("params"))?;
            }
            if format.is_none() {
                format = v
                    .get("format")
                    .and_then(json::Json::as_str)
                    .map(str::to_owned);
            }
        } else if req.path == "/api/v1/sql"
            && !ctype.starts_with("application/x-www-form-urlencoded")
        {
            q = Some(body.to_owned());
        }
    }
    let q = q.ok_or("missing the query (parameter q)")?;
    Ok((q, format, params))
}

fn sql_query(req: &Request, st: &State, conn: &mut Conn, keep: bool) -> Handled {
    let (q, format, params) = match sql_params(req) {
        Ok(x) => x,
        Err(e) => return query_error(st, 400, &e),
    };
    let format = match format {
        Some(f) => match output::Format::parse(&f) {
            Some(f) => f,
            None => return query_error(st, 400, &format!("unknown format {f:?}")),
        },
        None => req
            .header("accept")
            .and_then(output::Format::from_accept)
            .unwrap_or(output::Format::Json),
    };
    let ps = st.precision.per_second();
    let now = convert_ts(now_ns(), 1_000_000_000, ps).unwrap_or(0);
    let db = &st.db;
    let table_of = |name: &str| table_info(db, name);
    let compiled = if req.path == "/api/v3/query_influxql" {
        match sql::compile_influxql(&q, &params, &table_of, ps, now) {
            Ok(sql::Statement::Select(p)) => Ok(*p),
            Ok(_) => Err("only SELECT is served here; use /query for SHOW".to_owned()),
            Err(e) => Err(e),
        }
    } else {
        sql::compile(&q, &params, &table_of, ps, now)
    };
    let plan = match compiled {
        Ok(p) => p,
        Err(e) => return query_error(st, 400, &e),
    };
    // Cancel when the client has gone away (checked every 16 series).
    let polls = std::cell::Cell::new(0u32);
    let cancel = || {
        polls.set(polls.get().wrapping_add(1));
        polls.get().is_multiple_of(16) && conn.peer_closed()
    };
    let batches = match db.query_with(&plan.query, &cancel) {
        Ok(rows) => rows.collect(),
        Err(tritan::Error::Invalid(e)) => return query_error(st, 400, &e),
        Err(e) => return query_error(st, 500, &e.to_string()),
    };
    st.metrics.inc(&st.metrics.queries);
    let ok = http::Chunked::start(conn.stream(), format.content_type(), keep)
        .and_then(|mut out| {
            output::write(format, &plan, &batches, ps, &mut out)?;
            out.finish()
        })
        .is_ok();
    Handled::Streamed(ok)
}

/// A JSON string literal.
pub fn json_str(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    push_json_str(&mut out, s);
    out
}

/// Appends `s` to `out` as a JSON string literal (see [`json_str`]).
pub fn push_json_str(out: &mut String, s: &str) {
    out.push('"');
    for c in s.chars() {
        match c {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}
