//! The Prometheus surface: remote write (1.0 and 2.0) and the HTTP query API.
//!
//! - `POST /api/v1/write`: snappy-compressed protobuf; the version is chosen by
//!   `Content-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request` (2.0) or
//!   otherwise 1.0. `__name__` becomes the table, other labels the tags, and the sample the
//!   float field `value`.
//! - `POST /api/v1/read`: remote read, sample responses (snappy, not compressed).
//! - `GET|POST /api/v1/query`, `/api/v1/query_range`: PromQL ([`parse`], [`eval`]).
//! - `/api/v1/series`, `/api/v1/labels`, `/api/v1/label/<name>/values`: from the catalog (the
//!   time range is not applied: every matching series is listed).
//! - `/api/v1/metadata`, `/api/v1/query_exemplars`, `/api/v1/status/buildinfo`: minimal
//!   answers, for clients such as Grafana that probe them.

pub mod eval;
pub mod parse;
pub mod remote;

use crate::http::{Request, Response};
use crate::ingest::{Points, WriteError};
use crate::lp::FieldValue;
use crate::timefmt::{parse_duration, parse_rfc3339};
use crate::{State, json_str};
use eval::{Ctx, Labels, Val};
use std::collections::BTreeSet;

/// Most steps a range query may have (as Prometheus).
const MAX_STEPS: i64 = 11_000;
/// Instant-selector lookback.
const LOOKBACK_MS: i64 = 300_000;

fn error(status: u16, kind: &str, msg: &str) -> Response {
    Response::json(
        status,
        format!(
            r#"{{"status":"error","errorType":"{kind}","error":{}}}"#,
            json_str(msg)
        ),
    )
}

fn success(data: &str) -> Response {
    Response::json(200, format!(r#"{{"status":"success","data":{data}}}"#))
}

/// A Prometheus time parameter (Unix seconds, possibly fractional, or RFC 3339) in ms.
pub(crate) fn parse_time(s: &str) -> Option<i64> {
    if let Ok(v) = s.parse::<f64>() {
        return v.is_finite().then(|| (v * 1000.0).round() as i64);
    }
    parse_rfc3339(s, 1000)
}

/// A step or duration parameter (seconds, or a duration like `15s`) in ms.
fn parse_step(s: &str) -> Option<i64> {
    if let Ok(v) = s.parse::<f64>() {
        return (v.is_finite() && v > 0.0).then(|| (v * 1000.0).round() as i64);
    }
    parse_duration(s).map(|ns| (ns / 1_000_000) as i64)
}

fn fmt_value(v: f64) -> String {
    if v.is_nan() {
        "NaN".into()
    } else if v == f64::INFINITY {
        "+Inf".into()
    } else if v == f64::NEG_INFINITY {
        "-Inf".into()
    } else {
        format!("{v}")
    }
}

fn fmt_time(ms: i64) -> String {
    format!("{}", ms as f64 / 1000.0)
}

/// Appends a sample value as Prometheus writes it (`NaN`, `+Inf`, `-Inf` or the shortest form).
fn push_value(out: &mut String, v: f64) {
    use std::fmt::Write;
    if v.is_nan() {
        out.push_str("NaN");
    } else if v == f64::INFINITY {
        out.push_str("+Inf");
    } else if v == f64::NEG_INFINITY {
        out.push_str("-Inf");
    } else {
        let _ = write!(out, "{v}");
    }
}

/// Appends a time in seconds, as [`fmt_time`] writes it.
fn push_time(out: &mut String, ms: i64) {
    use std::fmt::Write;
    let _ = write!(out, "{}", ms as f64 / 1000.0);
}

/// Appends a label set as a JSON object, as [`labels_json`] writes it.
fn push_labels(out: &mut String, l: &Labels) {
    out.push('{');
    for (i, (k, v)) in l.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        crate::push_json_str(out, k);
        out.push(':');
        crate::push_json_str(out, v);
    }
    out.push('}');
}

fn labels_json(l: &Labels) -> String {
    let parts: Vec<String> = l
        .iter()
        .map(|(k, v)| format!("{}:{}", json_str(k), json_str(v)))
        .collect();
    format!("{{{}}}", parts.join(","))
}

fn now_ms() -> i64 {
    crate::now_ns() / 1_000_000
}

/// Handles a Prometheus API path; `None` if the path is not one.
pub(crate) fn route(req: &Request, st: &State, cancel: &dyn Fn() -> bool) -> Option<Response> {
    let path = req.path.as_str();
    let get_or_post = req.method == "GET" || req.method == "POST";
    Some(match path {
        "/api/v1/write" if req.method == "POST" => remote_write(req, st),
        "/api/v1/read" if req.method == "POST" => remote_read(req, st, cancel),
        "/api/v1/query" if get_or_post => query(req, st, false, cancel),
        "/api/v1/query_range" if get_or_post => query(req, st, true, cancel),
        "/api/v1/series" if get_or_post => series(req, st),
        "/api/v1/labels" if get_or_post => labels(req, st),
        "/api/v1/metadata" => success("{}"),
        "/api/v1/query_exemplars" if get_or_post => success("[]"),
        "/api/v1/status/buildinfo" => success(&format!(
            r#"{{"version":{},"revision":"","branch":"","buildUser":"","buildDate":"","goVersion":""}}"#,
            json_str(env!("CARGO_PKG_VERSION"))
        )),
        p if p.starts_with("/api/v1/label/") && p.ends_with("/values") && req.method == "GET" => {
            let name = &p["/api/v1/label/".len()..p.len() - "/values".len()];
            label_values(req, st, name)
        }
        "/api/v1/write" => Response::text(405, "use POST\n").with("Allow", "POST"),
        _ => return None,
    })
}

fn remote_write(req: &Request, st: &State) -> Response {
    let v2 = req
        .header("content-type")
        .is_some_and(|t| t.contains("io.prometheus.write.v2.Request"));
    let raw = if req
        .header("content-encoding")
        .is_some_and(|e| e.eq_ignore_ascii_case("snappy"))
    {
        match remote::snappy_decode(&req.body, st.max_body) {
            Ok(b) => b,
            Err(e) => return Response::text(400, e + "\n"),
        }
    } else {
        req.body.clone()
    };
    let decoded = if v2 {
        remote::decode_v2(&raw)
    } else {
        remote::decode_v1(&raw)
    };
    let series = match decoded {
        Ok(s) => s,
        Err(e) => {
            st.metrics.inc(&st.metrics.ingest_rejected_invalid);
            return Response::text(400, e + "\n");
        }
    };
    let ps = st.precision.per_second();
    let mut points = Points::new();
    let (mut samples, mut histograms, mut skipped) = (0usize, 0usize, 0u64);
    for s in series {
        let mut name = None;
        let mut tags = Vec::with_capacity(s.labels.len());
        for (k, v) in s.labels {
            if k == "__name__" {
                name = Some(v);
            } else if !v.is_empty() {
                tags.push((k, v));
            }
        }
        let Some(table) = name.filter(|n| !n.is_empty()) else {
            st.metrics.inc(&st.metrics.ingest_rejected_invalid);
            return Response::text(400, "a series has no __name__ label\n");
        };
        for (t, v) in s.samples {
            let Some(ts) = crate::convert_ts(t, 1000, ps) else {
                return Response::text(400, "timestamp out of range\n");
            };
            points.push(
                &table,
                tags.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                ts,
                [("value", FieldValue::F64(v))],
            );
            samples += 1;
        }
        for h in s.histograms {
            let Some(ts) = crate::convert_ts(h.ts, 1000, ps) else {
                return Response::text(400, "timestamp out of range\n");
            };
            // Histograms that cannot be stored exactly are skipped, not fatal: failing the
            // request would make the sender drop its good samples too.
            let Ok(v) = h.value else {
                skipped += 1;
                continue;
            };
            let mut fields = vec![("value", FieldValue::Histogram(Box::new(v)))];
            if h.start != 0
                && let Some(s) = crate::convert_ts(h.start, 1000, ps)
            {
                fields.push(("start_time", FieldValue::I64(s)));
            }
            points.push(
                &table,
                tags.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                ts,
                fields,
            );
            histograms += 1;
        }
    }
    if skipped > 0 {
        st.metrics.add(&st.metrics.ingest_rejected_points, skipped);
    }
    match st.ingest.write(points) {
        Ok(()) => {
            let r = Response::empty(204);
            if v2 {
                r.with(
                    "X-Prometheus-Remote-Write-Samples-Written",
                    samples.to_string(),
                )
                .with(
                    "X-Prometheus-Remote-Write-Histograms-Written",
                    histograms.to_string(),
                )
                .with("X-Prometheus-Remote-Write-Exemplars-Written", "0")
            } else {
                r
            }
        }
        Err(WriteError::Busy) => {
            Response::text(429, "write queue full, retry later\n").with("Retry-After", "1")
        }
        Err(WriteError::Invalid(m)) => Response::text(400, m + "\n"),
        Err(WriteError::Internal(m)) => Response::text(500, m + "\n"),
    }
}

fn remote_read(req: &Request, st: &State, cancel: &dyn Fn() -> bool) -> Response {
    let raw = match remote::snappy_decode(&req.body, st.max_body) {
        Ok(b) => b,
        Err(e) => return Response::text(400, e + "\n"),
    };
    let (queries, accepted) = match remote::decode_read_request(&raw) {
        Ok(x) => x,
        Err(e) => return Response::text(400, e + "\n"),
    };
    if !accepted.is_empty() && !accepted.contains(&0) {
        return Response::text(400, "only the SAMPLES response type is supported\n");
    }
    let mut results = Vec::with_capacity(queries.len());
    for q in queries {
        let mut matchers = Vec::new();
        for (t, n, v) in q.matchers {
            let op = [
                parse::MatchOp::Eq,
                parse::MatchOp::Ne,
                parse::MatchOp::Re,
                parse::MatchOp::Nre,
            ][usize::from(t)];
            match parse::matcher(n, op, v) {
                Ok(m) => matchers.push(m),
                Err(e) => return Response::text(400, e + "\n"),
            }
        }
        let sel = parse::Selector {
            matchers,
            offset_ms: 0,
        };
        let ctx = Ctx {
            db: &st.db,
            per_second: st.precision.per_second(),
            start: q.start,
            step: 1,
            steps: 1,
            lookback: 0,
            cancel,
        };
        // Float series, then native histogram series; each metric is one or the other.
        let read = ctx.select(&sel, q.start, q.end).and_then(|floats| {
            let hists = ctx.select_histograms(&sel, q.start, q.end)?;
            Ok((floats, hists))
        });
        match read {
            Ok((floats, hists)) => {
                let mut series: Vec<remote::Series> = floats
                    .into_iter()
                    .map(|(labels, samples)| remote::Series {
                        labels,
                        samples: samples.pairs(),
                        histograms: Vec::new(),
                    })
                    .chain(hists.into_iter().map(|(labels, samples)| {
                        let hs = samples.hs.unwrap_or_default();
                        remote::Series {
                            labels,
                            samples: Vec::new(),
                            histograms: samples
                                .ts
                                .iter()
                                .zip(hs)
                                .map(|(&ts, h)| remote::HistSample {
                                    ts,
                                    start: 0,
                                    value: Ok(h),
                                })
                                .collect(),
                        }
                    }))
                    .collect();
                // Prometheus merges remote series in label order.
                series.sort_by(|a, b| a.labels.cmp(&b.labels));
                results.push(series);
            }
            Err(e) => return Response::text(422, e + "\n"),
        }
    }
    st.metrics.inc(&st.metrics.queries);
    Response::new(
        200,
        "application/x-protobuf",
        remote::snappy_frame(&remote::encode_read_response(&results)),
    )
    .with("Content-Encoding", "snappy")
}

fn query(req: &Request, st: &State, range: bool, cancel: &dyn Fn() -> bool) -> Response {
    let Some(q) = req.param("query") else {
        return error(400, "bad_data", "missing parameter query");
    };
    let (start, end, step) = if range {
        let (Some(s), Some(e), Some(step)) = (
            req.param("start").and_then(parse_time),
            req.param("end").and_then(parse_time),
            req.param("step").and_then(parse_step),
        ) else {
            return error(
                400,
                "bad_data",
                "start, end and step are required (Unix seconds or RFC 3339; step in seconds or a duration)",
            );
        };
        if e < s {
            return error(400, "bad_data", "end is before start");
        }
        if (e - s) / step >= MAX_STEPS {
            return error(
                400,
                "bad_data",
                "exceeded maximum resolution of 11,000 points per timeseries; try a larger step",
            );
        }
        (s, e, step)
    } else {
        let t = match req.param("time") {
            Some(t) => match parse_time(t) {
                Some(t) => t,
                None => return error(400, "bad_data", "bad time"),
            },
            None => now_ms(),
        };
        (t, t, 1)
    };
    let lookback = req
        .param("lookback_delta")
        .and_then(parse_step)
        .unwrap_or(LOOKBACK_MS);
    let expr = match parse::parse(q) {
        Ok(e) => e,
        Err(e) => {
            st.metrics.inc(&st.metrics.query_errors);
            return error(400, "bad_data", &e);
        }
    };
    let ctx = Ctx {
        db: &st.db,
        per_second: st.precision.per_second(),
        start,
        step,
        steps: ((end - start) / step + 1) as usize,
        lookback,
        cancel,
    };
    // Native histogram results, in Prometheus' `histogram`/`histograms` form.
    let hists = match ctx.hist_expr(&expr) {
        Ok(h) => h.unwrap_or_default(),
        Err(e) => {
            st.metrics.inc(&st.metrics.query_errors);
            return error(422, "execution", &e);
        }
    };
    let val = match ctx.eval(&expr).and_then(|v| match v {
        Val::Vector(v) => eval::finish(v).map(Val::Vector),
        v => Ok(v),
    }) {
        Ok(v) => v,
        Err(e) => {
            st.metrics.inc(&st.metrics.query_errors);
            return error(422, "execution", &e);
        }
    };
    st.metrics.inc(&st.metrics.queries);
    let t = |i: usize| start + step * i as i64;
    let data = match (val, range) {
        (Val::Scalar(v), false) => format!(
            r#"{{"resultType":"scalar","result":[{},"{}"]}}"#,
            fmt_time(start),
            fmt_value(v[0])
        ),
        (Val::Str(s), false) => format!(
            r#"{{"resultType":"string","result":[{},{}]}}"#,
            fmt_time(start),
            json_str(&s)
        ),
        (Val::Vector(v), false) => {
            let items: Vec<String> = v
                .iter()
                .filter_map(|s| {
                    s.values[0].map(|x| {
                        format!(
                            r#"{{"metric":{},"value":[{},"{}"]}}"#,
                            labels_json(&s.labels),
                            fmt_time(start),
                            fmt_value(x)
                        )
                    })
                })
                .collect();
            let items = items.into_iter().chain(hists.iter().filter_map(|h| {
                h.values[0].as_ref().map(|x| {
                    format!(
                        r#"{{"metric":{},"histogram":[{},{}]}}"#,
                        labels_json(&h.labels),
                        fmt_time(start),
                        x.to_prometheus_json(fmt_value)
                    )
                })
            }));
            format!(
                r#"{{"resultType":"vector","result":[{}]}}"#,
                items.collect::<Vec<_>>().join(",")
            )
        }
        (Val::Scalar(v), true) => {
            let pts: Vec<String> = v
                .iter()
                .enumerate()
                .map(|(i, x)| format!(r#"[{},"{}"]"#, fmt_time(t(i)), fmt_value(*x)))
                .collect();
            format!(
                r#"{{"resultType":"matrix","result":[{{"metric":{{}},"values":[{}]}}]}}"#,
                pts.join(",")
            )
        }
        (Val::Vector(v), true) => {
            // Each series straight into its own buffer, in parallel for large results.
            let items = eval::par_map(
                v,
                |s| 16 * s.values.len(), // formatting a value costs about 16 decoded ones
                |s| {
                    let mut out = String::with_capacity(64 + 32 * s.values.len());
                    out.push_str(r#"{"metric":"#);
                    push_labels(&mut out, &s.labels);
                    out.push_str(r#","values":["#);
                    let mut first = true;
                    for (i, x) in s.values.iter().enumerate() {
                        let Some(x) = x else { continue };
                        if !first {
                            out.push(',');
                        }
                        first = false;
                        out.push('[');
                        push_time(&mut out, t(i));
                        out.push_str(",\"");
                        push_value(&mut out, *x);
                        out.push_str("\"]");
                    }
                    out.push_str("]}");
                    out
                },
            );
            let mut data =
                String::with_capacity(48 + items.iter().map(|s| s.len() + 1).sum::<usize>());
            data.push_str(r#"{"resultType":"matrix","result":["#);
            let hist_items = hists
                .iter()
                .filter(|h| h.values.iter().any(Option::is_some))
                .map(|h| {
                    let pts: Vec<String> = h
                        .values
                        .iter()
                        .enumerate()
                        .filter_map(|(i, x)| {
                            x.as_ref().map(|x| {
                                format!("[{},{}]", fmt_time(t(i)), x.to_prometheus_json(fmt_value))
                            })
                        })
                        .collect();
                    format!(
                        r#"{{"metric":{},"histograms":[{}]}}"#,
                        labels_json(&h.labels),
                        pts.join(",")
                    )
                });
            for (i, s) in items.into_iter().chain(hist_items).enumerate() {
                if i > 0 {
                    data.push(',');
                }
                data.push_str(&s);
            }
            data.push_str("]}");
            data
        }
        (Val::Str(_), true) => {
            return error(
                400,
                "bad_data",
                "a range query must return a vector or a scalar",
            );
        }
    };
    success(&data)
}

/// Label sets of every series matching any `match[]` selector (all series without one).
fn matching_series(req: &Request, st: &State, required: bool) -> Result<Vec<Labels>, Response> {
    let selectors: Vec<&str> = req.params_named("match[]").collect();
    if selectors.is_empty() && required {
        return Err(error(400, "bad_data", "no match[] parameter provided"));
    }
    let mut sels = Vec::new();
    for s in &selectors {
        sels.push(parse::parse_selector(s).map_err(|e| error(400, "bad_data", &e))?);
    }
    let mut out: BTreeSet<Labels> = BTreeSet::new();
    let metrics = eval::metric_names(&st.db).map_err(|e| error(500, "internal", &e))?;
    for m in metrics {
        let series = st
            .db
            .series_list(&m.table, &[])
            .map_err(|e| error(500, "internal", &e.to_string()))?;
        for (_, tags) in series {
            let mut labels = tags;
            labels.push(("__name__".into(), m.name.clone()));
            if let Some((k, v)) = &m.label {
                labels.retain(|(n, _)| n != k);
                labels.push(((*k).into(), v.clone()));
            }
            labels.sort();
            let get = |k: &str| {
                labels
                    .iter()
                    .find(|(n, _)| n == k)
                    .map_or("", |(_, v)| v.as_str())
            };
            if sels.is_empty()
                || sels
                    .iter()
                    .any(|s| s.matchers.iter().all(|m| m.matches(get(&m.label))))
            {
                out.insert(labels);
            }
        }
    }
    Ok(out.into_iter().collect())
}

fn series(req: &Request, st: &State) -> Response {
    match matching_series(req, st, true) {
        Ok(v) => success(&format!(
            "[{}]",
            v.iter().map(labels_json).collect::<Vec<_>>().join(",")
        )),
        Err(r) => r,
    }
}

fn labels(req: &Request, st: &State) -> Response {
    match matching_series(req, st, false) {
        Ok(v) => {
            let names: BTreeSet<&str> = v
                .iter()
                .flat_map(|l| l.iter().map(|(k, _)| k.as_str()))
                .collect();
            success(&format!(
                "[{}]",
                names
                    .iter()
                    .map(|n| json_str(n))
                    .collect::<Vec<_>>()
                    .join(",")
            ))
        }
        Err(r) => r,
    }
}

fn label_values(req: &Request, st: &State, name: &str) -> Response {
    let name = crate::http::percent_decode(name, false).unwrap_or_default();
    match matching_series(req, st, false) {
        Ok(v) => {
            let vals: BTreeSet<&str> = v
                .iter()
                .filter_map(|l| l.iter().find(|(k, _)| *k == name).map(|(_, v)| v.as_str()))
                .collect();
            success(&format!(
                "[{}]",
                vals.iter()
                    .map(|n| json_str(n))
                    .collect::<Vec<_>>()
                    .join(",")
            ))
        }
        Err(r) => r,
    }
}
