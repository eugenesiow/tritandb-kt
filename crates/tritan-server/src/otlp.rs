//! OpenTelemetry metrics over HTTP (OTLP/HTTP): `POST /v1/metrics` (also
//! `/api/v1/otlp/v1/metrics`, Prometheus' path), with a protobuf or JSON
//! `ExportMetricsServiceRequest`, gzip allowed.
//!
//! Both temporalities are stored as sent, with no conversion state (wiki: otlp-metrics-design):
//! - Names follow Prometheus' default OTLP translation, so OTLP and remote-write data share
//!   tables and queries: `http.server.duration` in `s` becomes `http_server_duration_seconds`,
//!   monotonic sums gain `_total`, gauges in `1` gain `_ratio`, and attribute names become
//!   `[a-zA-Z0-9_]`. [`Translation::None`] keeps names as sent.
//! - Gauges and sums write the float field `value`. Sums and histograms also write
//!   `start_time` (database units), the stream's last reset.
//! - Delta sums and histograms carry the tag `__temporality__="delta"`, so they never mix with
//!   a cumulative stream of the same name; PromQL's `rate`, `increase` and `irate` sum them
//!   (see [`crate::prom::eval`]). Cumulative streams carry no extra tag: they are the
//!   Prometheus counters remote write also stores.
//! - Explicit-bucket histograms are one row per point: `count`, `sum`, `min`, `max` and a
//!   cumulative count per bucket in `le_<bound>` (`le_+Inf` is the count), which PromQL reads
//!   as `<name>_bucket{le="<bound>"}`. Summaries store `count`, `sum` and `quantile_<q>`, read
//!   as `<name>{quantile="<q>"}`.
//! - Exponential histograms are native histograms: one `value` field of the histogram type
//!   per point (plus `start_time`), in the OpenTelemetry bucket layout.
//! - Resources: `service.namespace`/`service.name` become the `job` tag and
//!   `service.instance.id` the `instance` tag; other resource attributes go to one
//!   `target_info` row per resource (value 1), unless listed in [`OtlpConfig::promote`].
//! - A point flagged "no recorded value" is written as Prometheus' stale marker.

use crate::ingest::Points;
use crate::json::{self, Json};
use crate::lp::FieldValue;
use crate::prom::remote::{Field, fields, pb_bytes, pb_varint, utf8};

/// How metric and attribute names are translated.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Translation {
    /// Prometheus' `UnderscoreEscapingWithSuffixes` (its default).
    #[default]
    Prometheus,
    /// Names kept as sent (Prometheus' `NoTranslation`).
    None,
}

/// OTLP settings.
#[derive(Debug, Clone, Default)]
pub struct OtlpConfig {
    /// Name translation.
    pub translation: Translation,
    /// Resource attributes that also become tags of every point (as sent, e.g.
    /// `k8s.namespace.name`).
    pub promote: Vec<String>,
}

/// The tag that marks delta streams.
pub const TEMPORALITY_TAG: &str = "__temporality__";

/// Prometheus' stale marker.
const STALE_NAN: u64 = 0x7ff0_0000_0000_0002;

/// One resource's metrics (scopes flattened).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Resource {
    /// Attributes, values as strings.
    pub attrs: Vec<(String, String)>,
    /// Metrics.
    pub metrics: Vec<Metric>,
}

/// A metric.
#[derive(Debug, Clone, PartialEq)]
pub struct Metric {
    /// Name, as sent.
    pub name: String,
    /// Unit (UCUM), as sent.
    pub unit: String,
    /// Points.
    pub data: Data,
}

/// A metric's kind and points.
#[derive(Debug, Clone, PartialEq)]
pub enum Data {
    /// Gauge.
    Gauge(Vec<Number>),
    /// Sum; `temporality` is 1 delta, 2 cumulative (0 unspecified, refused).
    Sum {
        /// Points.
        points: Vec<Number>,
        /// Temporality.
        temporality: u64,
        /// Monotonic.
        monotonic: bool,
    },
    /// Explicit-bucket histogram.
    Histogram {
        /// Points.
        points: Vec<Hist>,
        /// Temporality.
        temporality: u64,
    },
    /// Exponential histogram.
    Exponential {
        /// Points.
        points: Vec<Exp>,
        /// Temporality.
        temporality: u64,
    },
    /// Summary.
    Summary(Vec<Summ>),
    /// No data.
    Empty,
}

/// What every point has.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Point {
    /// Attributes.
    pub attrs: Vec<(String, String)>,
    /// Start time, Unix ns (0 if unset).
    pub start: u64,
    /// Time, Unix ns.
    pub time: u64,
    /// Flags (bit 0: no recorded value).
    pub flags: u32,
}

/// A gauge or sum point.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Number {
    /// Common fields.
    pub p: Point,
    /// The value (integers as floats).
    pub value: f64,
}

/// A histogram point.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Hist {
    /// Common fields.
    pub p: Point,
    /// Count.
    pub count: u64,
    /// Sum.
    pub sum: Option<f64>,
    /// Minimum.
    pub min: Option<f64>,
    /// Maximum.
    pub max: Option<f64>,
    /// Per-bucket (not cumulative) counts: one more than `bounds`, or none.
    pub buckets: Vec<u64>,
    /// Upper bounds, ascending.
    pub bounds: Vec<f64>,
}

/// An exponential histogram point.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Exp {
    /// Common fields.
    pub p: Point,
    /// Count.
    pub count: u64,
    /// Sum.
    pub sum: Option<f64>,
    /// Scale (as sent; checked on conversion).
    pub scale: i32,
    /// Zero bucket count.
    pub zero_count: u64,
    /// Zero bucket width.
    pub zero_threshold: f64,
    /// Positive buckets.
    pub positive: tritan::Buckets,
    /// Negative buckets.
    pub negative: tritan::Buckets,
    /// Minimum.
    pub min: Option<f64>,
    /// Maximum.
    pub max: Option<f64>,
}

/// A summary point.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Summ {
    /// Common fields.
    pub p: Point,
    /// Count.
    pub count: u64,
    /// Sum.
    pub sum: f64,
    /// (quantile, value).
    pub quantiles: Vec<(f64, f64)>,
}

// ---------------------------------------------------------------------------------------------
// Protobuf

fn f64_of(x: u64) -> f64 {
    f64::from_bits(x)
}

fn packed_fixed64(b: &[u8], out: &mut Vec<u64>) -> Result<(), String> {
    let (words, rest) = b.as_chunks::<8>();
    if !rest.is_empty() {
        return Err("protobuf: bad packed fixed64".into());
    }
    out.extend(words.iter().map(|w| u64::from_le_bytes(*w)));
    Ok(())
}

fn pb_any(b: &[u8]) -> Result<String, String> {
    let mut out = String::new();
    pb_any_into(b, &mut out, 0, false)?;
    Ok(out)
}

/// Renders an `AnyValue` as Prometheus does: scalars as text, arrays and maps as JSON
/// (`quoted` when nested), bytes as base64.
fn pb_any_into(b: &[u8], out: &mut String, depth: usize, quoted: bool) -> Result<(), String> {
    if depth > 16 {
        return Err("protobuf: attribute nested too deeply".into());
    }
    let text = |out: &mut String, s: &str| {
        if quoted {
            out.push_str(&crate::json_str(s));
        } else {
            out.push_str(s);
        }
    };
    for f in fields(b) {
        match f? {
            (1, Field::Bytes(x)) => text(out, &utf8(x)?),
            (2, Field::Varint(x)) => out.push_str(if x != 0 { "true" } else { "false" }),
            (3, Field::Varint(x)) => out.push_str(&(x as i64).to_string()),
            (4, Field::Fixed64(x)) => out.push_str(&fmt_f64(f64_of(x))),
            (5, Field::Bytes(arr)) => {
                out.push('[');
                let mut first = true;
                for f in fields(arr) {
                    if let (1, Field::Bytes(v)) = f? {
                        if !first {
                            out.push(',');
                        }
                        first = false;
                        pb_any_into(v, out, depth + 1, true)?;
                    }
                }
                out.push(']');
            }
            (6, Field::Bytes(kvs)) => {
                out.push('{');
                let mut first = true;
                for f in fields(kvs) {
                    if let (1, Field::Bytes(kv)) = f? {
                        let (mut k, mut v) = (String::new(), String::from("null"));
                        for f in fields(kv) {
                            match f? {
                                (1, Field::Bytes(x)) => k = utf8(x)?,
                                (2, Field::Bytes(x)) => {
                                    v.clear();
                                    pb_any_into(x, &mut v, depth + 1, true)?;
                                }
                                _ => {}
                            }
                        }
                        if !first {
                            out.push(',');
                        }
                        first = false;
                        out.push_str(&crate::json_str(&k));
                        out.push(':');
                        out.push_str(&v);
                    }
                }
                out.push('}');
            }
            (7, Field::Bytes(x)) => text(out, &base64(x)),
            _ => {}
        }
    }
    Ok(())
}

fn pb_attrs(b: &[u8], out: &mut Vec<(String, String)>) -> Result<(), String> {
    let (mut k, mut v) = (String::new(), String::new());
    for f in fields(b) {
        match f? {
            (1, Field::Bytes(x)) => k = utf8(x)?,
            (2, Field::Bytes(x)) => v = pb_any(x)?,
            _ => {}
        }
    }
    out.push((k, v));
    Ok(())
}

fn pb_number(b: &[u8], attrs_field: u64) -> Result<Number, String> {
    let mut n = Number::default();
    for f in fields(b) {
        match f? {
            (k, Field::Bytes(x)) if k == attrs_field => pb_attrs(x, &mut n.p.attrs)?,
            (2, Field::Fixed64(x)) => n.p.start = x,
            (3, Field::Fixed64(x)) => n.p.time = x,
            (4, Field::Fixed64(x)) => n.value = f64_of(x),
            (6, Field::Fixed64(x)) => n.value = x as i64 as f64,
            (8, Field::Varint(x)) => n.p.flags = x as u32,
            _ => {}
        }
    }
    Ok(n)
}

fn pb_hist(b: &[u8]) -> Result<Hist, String> {
    let mut h = Hist::default();
    for f in fields(b) {
        match f? {
            (9, Field::Bytes(x)) => pb_attrs(x, &mut h.p.attrs)?,
            (2, Field::Fixed64(x)) => h.p.start = x,
            (3, Field::Fixed64(x)) => h.p.time = x,
            (4, Field::Fixed64(x)) => h.count = x,
            (5, Field::Fixed64(x)) => h.sum = Some(f64_of(x)),
            (6, Field::Bytes(x)) => packed_fixed64(x, &mut h.buckets)?,
            (6, Field::Fixed64(x)) => h.buckets.push(x),
            (7, Field::Bytes(x)) => {
                let mut v = Vec::new();
                packed_fixed64(x, &mut v)?;
                h.bounds.extend(v.into_iter().map(f64_of));
            }
            (7, Field::Fixed64(x)) => h.bounds.push(f64_of(x)),
            (10, Field::Varint(x)) => h.p.flags = x as u32,
            (11, Field::Fixed64(x)) => h.min = Some(f64_of(x)),
            (12, Field::Fixed64(x)) => h.max = Some(f64_of(x)),
            _ => {}
        }
    }
    Ok(h)
}

fn zigzag32(x: u64) -> Result<i32, String> {
    i32::try_from((x >> 1) as i64 ^ -((x & 1) as i64)).map_err(|_| "sint32 out of range".into())
}

/// Packed varints.
fn packed_varints(mut b: &[u8], out: &mut Vec<u64>) -> Result<(), String> {
    while !b.is_empty() {
        let mut v = 0u64;
        let mut shift = 0;
        loop {
            let (&byte, rest) = b.split_first().ok_or("truncated varint")?;
            b = rest;
            if shift == 63 && byte > 1 {
                return Err("varint too long".into());
            }
            v |= u64::from(byte & 0x7f) << shift;
            if byte & 0x80 == 0 {
                break;
            }
            shift += 7;
            if shift > 63 {
                return Err("varint too long".into());
            }
        }
        out.push(v);
    }
    Ok(())
}

fn pb_buckets(b: &[u8]) -> Result<tritan::Buckets, String> {
    let mut out = tritan::Buckets::default();
    for f in fields(b) {
        match f? {
            (1, Field::Varint(x)) => out.offset = zigzag32(x)?,
            (2, Field::Bytes(x)) => packed_varints(x, &mut out.counts)?,
            (2, Field::Varint(x)) => out.counts.push(x),
            _ => {}
        }
    }
    Ok(out)
}

fn pb_exp(b: &[u8]) -> Result<Exp, String> {
    let mut e = Exp::default();
    for f in fields(b) {
        match f? {
            (1, Field::Bytes(x)) => pb_attrs(x, &mut e.p.attrs)?,
            (2, Field::Fixed64(x)) => e.p.start = x,
            (3, Field::Fixed64(x)) => e.p.time = x,
            (4, Field::Fixed64(x)) => e.count = x,
            (5, Field::Fixed64(x)) => e.sum = Some(f64_of(x)),
            (6, Field::Varint(x)) => e.scale = zigzag32(x)?,
            (7, Field::Fixed64(x)) => e.zero_count = x,
            (8, Field::Bytes(x)) => e.positive = pb_buckets(x)?,
            (9, Field::Bytes(x)) => e.negative = pb_buckets(x)?,
            (10, Field::Varint(x)) => e.p.flags = x as u32,
            (12, Field::Fixed64(x)) => e.min = Some(f64_of(x)),
            (13, Field::Fixed64(x)) => e.max = Some(f64_of(x)),
            (14, Field::Fixed64(x)) => e.zero_threshold = f64_of(x),
            _ => {}
        }
    }
    Ok(e)
}

fn pb_summary(b: &[u8]) -> Result<Summ, String> {
    let mut s = Summ::default();
    for f in fields(b) {
        match f? {
            (7, Field::Bytes(x)) => pb_attrs(x, &mut s.p.attrs)?,
            (2, Field::Fixed64(x)) => s.p.start = x,
            (3, Field::Fixed64(x)) => s.p.time = x,
            (4, Field::Fixed64(x)) => s.count = x,
            (5, Field::Fixed64(x)) => s.sum = f64_of(x),
            (6, Field::Bytes(x)) => {
                let (mut q, mut v) = (0.0, 0.0);
                for f in fields(x) {
                    match f? {
                        (1, Field::Fixed64(y)) => q = f64_of(y),
                        (2, Field::Fixed64(y)) => v = f64_of(y),
                        _ => {}
                    }
                }
                s.quantiles.push((q, v));
            }
            (8, Field::Varint(x)) => s.p.flags = x as u32,
            _ => {}
        }
    }
    Ok(s)
}

/// Decodes a Gauge/Sum/Histogram/ExponentialHistogram/Summary message body.
fn pb_data(kind: u64, b: &[u8]) -> Result<Data, String> {
    let (mut temporality, mut monotonic) = (0, false);
    let mut raw: Vec<&[u8]> = Vec::new();
    for f in fields(b) {
        match f? {
            (1, Field::Bytes(x)) => raw.push(x),
            (2, Field::Varint(x)) => temporality = x,
            (3, Field::Varint(x)) => monotonic = x != 0,
            _ => {}
        }
    }
    Ok(match kind {
        5 => Data::Gauge(
            raw.iter()
                .map(|x| pb_number(x, 7))
                .collect::<Result<_, _>>()?,
        ),
        7 => Data::Sum {
            points: raw
                .iter()
                .map(|x| pb_number(x, 7))
                .collect::<Result<_, _>>()?,
            temporality,
            monotonic,
        },
        9 => Data::Histogram {
            points: raw.iter().map(|x| pb_hist(x)).collect::<Result<_, _>>()?,
            temporality,
        },
        10 => Data::Exponential {
            points: raw.iter().map(|x| pb_exp(x)).collect::<Result<_, _>>()?,
            temporality,
        },
        _ => Data::Summary(
            raw.iter()
                .map(|x| pb_summary(x))
                .collect::<Result<_, _>>()?,
        ),
    })
}

fn pb_metric(b: &[u8]) -> Result<Metric, String> {
    let mut m = Metric {
        name: String::new(),
        unit: String::new(),
        data: Data::Empty,
    };
    for f in fields(b) {
        match f? {
            (1, Field::Bytes(x)) => m.name = utf8(x)?,
            (3, Field::Bytes(x)) => m.unit = utf8(x)?,
            (k @ (5 | 7 | 9 | 10 | 11), Field::Bytes(x)) => m.data = pb_data(k, x)?,
            _ => {}
        }
    }
    Ok(m)
}

/// Decodes a protobuf `ExportMetricsServiceRequest`.
pub fn decode_pb(b: &[u8]) -> Result<Vec<Resource>, String> {
    let mut out = Vec::new();
    for f in fields(b) {
        let (1, Field::Bytes(rm)) = f? else { continue };
        let mut r = Resource::default();
        for f in fields(rm) {
            match f? {
                (1, Field::Bytes(res)) => {
                    for f in fields(res) {
                        if let (1, Field::Bytes(kv)) = f? {
                            pb_attrs(kv, &mut r.attrs)?;
                        }
                    }
                }
                (2, Field::Bytes(sm)) => {
                    for f in fields(sm) {
                        if let (2, Field::Bytes(m)) = f? {
                            r.metrics.push(pb_metric(m)?);
                        }
                    }
                }
                _ => {}
            }
        }
        out.push(r);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------------------------
// JSON (OTLP/JSON: lowerCamelCase keys, 64-bit integers as strings or numbers, enums as
// integers)

fn j_arr<'a>(v: &'a Json, k: &str) -> &'a [Json] {
    match v.get(k) {
        Some(Json::Arr(a)) => a,
        _ => &[],
    }
}

fn j_u64(v: Option<&Json>) -> Result<u64, String> {
    match v {
        None | Some(Json::Null) => Ok(0),
        Some(Json::Int(i)) => u64::try_from(*i).map_err(|_| "negative integer".to_string()),
        Some(Json::Num(x)) if *x >= 0.0 && x.fract() == 0.0 && *x < 1.8e19 => Ok(*x as u64),
        Some(Json::Str(s)) => s.parse().map_err(|_| format!("bad integer {s:?}")),
        Some(_) => Err("expected an integer".into()),
    }
}

fn j_i64(v: Option<&Json>) -> Result<i64, String> {
    match v {
        None | Some(Json::Null) => Ok(0),
        Some(Json::Int(i)) => Ok(*i),
        Some(Json::Num(x)) if x.fract() == 0.0 && x.abs() < 9.2e18 => Ok(*x as i64),
        Some(Json::Str(s)) => s.parse().map_err(|_| format!("bad integer {s:?}")),
        Some(_) => Err("expected an integer".into()),
    }
}

fn j_f64(v: Option<&Json>) -> Result<Option<f64>, String> {
    match v {
        None | Some(Json::Null) => Ok(None),
        Some(Json::Int(i)) => Ok(Some(*i as f64)),
        Some(Json::Num(x)) => Ok(Some(*x)),
        Some(Json::Str(s)) => match s.as_str() {
            "NaN" => Ok(Some(f64::NAN)),
            "Infinity" => Ok(Some(f64::INFINITY)),
            "-Infinity" => Ok(Some(f64::NEG_INFINITY)),
            _ => s.parse().map(Some).map_err(|_| format!("bad number {s:?}")),
        },
        Some(_) => Err("expected a number".into()),
    }
}

fn j_any_into(v: &Json, out: &mut String, depth: usize, quoted: bool) -> Result<(), String> {
    if depth > 16 {
        return Err("attribute nested too deeply".into());
    }
    let Json::Obj(members) = v else {
        return Ok(());
    };
    for (k, x) in members {
        match (k.as_str(), x) {
            ("stringValue" | "bytesValue", Json::Str(s)) => {
                if quoted {
                    out.push_str(&crate::json_str(s));
                } else {
                    out.push_str(s);
                }
            }
            ("boolValue", Json::Bool(b)) => out.push_str(if *b { "true" } else { "false" }),
            ("intValue", x) => out.push_str(&j_i64(Some(x))?.to_string()),
            ("doubleValue", x) => out.push_str(&fmt_f64(j_f64(Some(x))?.unwrap_or(0.0))),
            ("arrayValue", a) => {
                out.push('[');
                for (i, e) in j_arr(a, "values").iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    j_any_into(e, out, depth + 1, true)?;
                }
                out.push(']');
            }
            ("kvlistValue", kvs) => {
                out.push('{');
                for (i, kv) in j_arr(kvs, "values").iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    out.push_str(&crate::json_str(
                        kv.get("key").and_then(Json::as_str).unwrap_or(""),
                    ));
                    out.push(':');
                    match kv.get("value") {
                        Some(v) => j_any_into(v, out, depth + 1, true)?,
                        None => out.push_str("null"),
                    }
                }
                out.push('}');
            }
            _ => {}
        }
    }
    Ok(())
}

fn j_attrs(v: &Json, k: &str) -> Result<Vec<(String, String)>, String> {
    let mut out = Vec::new();
    for kv in j_arr(v, k) {
        let key = kv
            .get("key")
            .and_then(Json::as_str)
            .unwrap_or("")
            .to_owned();
        let mut val = String::new();
        if let Some(x) = kv.get("value") {
            j_any_into(x, &mut val, 0, false)?;
        }
        out.push((key, val));
    }
    Ok(out)
}

fn j_point(v: &Json) -> Result<Point, String> {
    Ok(Point {
        attrs: j_attrs(v, "attributes")?,
        start: j_u64(v.get("startTimeUnixNano"))?,
        time: j_u64(v.get("timeUnixNano"))?,
        flags: u32::try_from(j_u64(v.get("flags"))?).unwrap_or(0),
    })
}

fn j_number(v: &Json) -> Result<Number, String> {
    let value = match (v.get("asDouble"), v.get("asInt")) {
        (Some(d), _) => j_f64(Some(d))?.unwrap_or(0.0),
        (None, Some(i)) => j_i64(Some(i))? as f64,
        (None, None) => 0.0,
    };
    Ok(Number {
        p: j_point(v)?,
        value,
    })
}

fn j_hist(v: &Json) -> Result<Hist, String> {
    Ok(Hist {
        p: j_point(v)?,
        count: j_u64(v.get("count"))?,
        sum: j_f64(v.get("sum"))?,
        min: j_f64(v.get("min"))?,
        max: j_f64(v.get("max"))?,
        buckets: j_arr(v, "bucketCounts")
            .iter()
            .map(|x| j_u64(Some(x)))
            .collect::<Result<_, _>>()?,
        bounds: j_arr(v, "explicitBounds")
            .iter()
            .map(|x| j_f64(Some(x)).map(|f| f.unwrap_or(0.0)))
            .collect::<Result<_, _>>()?,
    })
}

fn j_buckets(v: Option<&Json>) -> Result<tritan::Buckets, String> {
    let Some(v) = v else {
        return Ok(tritan::Buckets::default());
    };
    Ok(tritan::Buckets {
        offset: i32::try_from(j_i64(v.get("offset"))?).map_err(|_| "offset out of range")?,
        counts: j_arr(v, "bucketCounts")
            .iter()
            .map(|x| j_u64(Some(x)))
            .collect::<Result<_, _>>()?,
    })
}

fn j_exp(v: &Json) -> Result<Exp, String> {
    Ok(Exp {
        p: j_point(v)?,
        count: j_u64(v.get("count"))?,
        sum: j_f64(v.get("sum"))?,
        scale: i32::try_from(j_i64(v.get("scale"))?).map_err(|_| "scale out of range")?,
        zero_count: j_u64(v.get("zeroCount"))?,
        zero_threshold: j_f64(v.get("zeroThreshold"))?.unwrap_or(0.0),
        positive: j_buckets(v.get("positive"))?,
        negative: j_buckets(v.get("negative"))?,
        min: j_f64(v.get("min"))?,
        max: j_f64(v.get("max"))?,
    })
}

fn j_summary(v: &Json) -> Result<Summ, String> {
    let mut quantiles = Vec::new();
    for q in j_arr(v, "quantileValues") {
        quantiles.push((
            j_f64(q.get("quantile"))?.unwrap_or(0.0),
            j_f64(q.get("value"))?.unwrap_or(0.0),
        ));
    }
    Ok(Summ {
        p: j_point(v)?,
        count: j_u64(v.get("count"))?,
        sum: j_f64(v.get("sum"))?.unwrap_or(0.0),
        quantiles,
    })
}

fn j_metric(m: &Json) -> Result<Metric, String> {
    let s = |k: &str| m.get(k).and_then(Json::as_str).unwrap_or("").to_owned();
    let temporality = |d: &Json| j_u64(d.get("aggregationTemporality"));
    let data = if let Some(d) = m.get("gauge") {
        Data::Gauge(
            j_arr(d, "dataPoints")
                .iter()
                .map(j_number)
                .collect::<Result<_, _>>()?,
        )
    } else if let Some(d) = m.get("sum") {
        Data::Sum {
            points: j_arr(d, "dataPoints")
                .iter()
                .map(j_number)
                .collect::<Result<_, _>>()?,
            temporality: temporality(d)?,
            monotonic: matches!(d.get("isMonotonic"), Some(Json::Bool(true))),
        }
    } else if let Some(d) = m.get("histogram") {
        Data::Histogram {
            points: j_arr(d, "dataPoints")
                .iter()
                .map(j_hist)
                .collect::<Result<_, _>>()?,
            temporality: temporality(d)?,
        }
    } else if let Some(d) = m.get("exponentialHistogram") {
        Data::Exponential {
            points: j_arr(d, "dataPoints")
                .iter()
                .map(j_exp)
                .collect::<Result<_, _>>()?,
            temporality: temporality(d)?,
        }
    } else if let Some(d) = m.get("summary") {
        Data::Summary(
            j_arr(d, "dataPoints")
                .iter()
                .map(j_summary)
                .collect::<Result<_, _>>()?,
        )
    } else {
        Data::Empty
    };
    Ok(Metric {
        name: s("name"),
        unit: s("unit"),
        data,
    })
}

/// Decodes a JSON `ExportMetricsServiceRequest`.
pub fn decode_json(body: &[u8]) -> Result<Vec<Resource>, String> {
    let text = std::str::from_utf8(body).map_err(|_| "JSON: not UTF-8".to_string())?;
    let doc = json::parse(text).ok_or("JSON: malformed document")?;
    let mut out = Vec::new();
    for rm in j_arr(&doc, "resourceMetrics") {
        let mut r = Resource {
            attrs: match rm.get("resource") {
                Some(res) => j_attrs(res, "attributes")?,
                None => Vec::new(),
            },
            metrics: Vec::new(),
        };
        for sm in j_arr(rm, "scopeMetrics") {
            for m in j_arr(sm, "metrics") {
                r.metrics.push(j_metric(m)?);
            }
        }
        out.push(r);
    }
    Ok(out)
}

// ---------------------------------------------------------------------------------------------
// Names

fn unit_word(u: &str) -> Option<&'static str> {
    Some(match u {
        "d" => "days",
        "h" => "hours",
        "min" => "minutes",
        "s" => "seconds",
        "ms" => "milliseconds",
        "us" => "microseconds",
        "ns" => "nanoseconds",
        "By" => "bytes",
        "KiBy" => "kibibytes",
        "MiBy" => "mebibytes",
        "GiBy" => "gibibytes",
        "TiBy" => "tebibytes",
        "kBy" | "KBy" => "kilobytes",
        "MBy" => "megabytes",
        "GBy" => "gigabytes",
        "TBy" => "terabytes",
        "m" => "meters",
        "V" => "volts",
        "A" => "amperes",
        "J" => "joules",
        "W" => "watts",
        "g" => "grams",
        "Cel" => "celsius",
        "Hz" => "hertz",
        "1" => "",
        "%" => "percent",
        _ => return None,
    })
}

fn per_unit_word(u: &str) -> Option<&'static str> {
    Some(match u {
        "s" => "second",
        "m" => "minute",
        "h" => "hour",
        "d" => "day",
        "w" => "week",
        "mo" => "month",
        "y" => "year",
        _ => return None,
    })
}

/// Non-`[a-zA-Z0-9:]` runs become one `_`; one leading `_` is trimmed.
fn clean_unit(s: &str) -> String {
    let mut out = String::new();
    for c in s.chars() {
        if c.is_ascii_alphanumeric() || c == ':' {
            out.push(c);
        } else if !out.ends_with('_') {
            out.push('_');
        }
    }
    out.strip_prefix('_').map(str::to_owned).unwrap_or(out)
}

/// The kind of metric, for name suffixes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Gauge,
    Counter,
    Other,
}

/// Prometheus' metric name for an OTLP metric (otlptranslator's `normalizeName`).
fn metric_name(name: &str, unit: &str, kind: Kind) -> String {
    let mut tokens: Vec<String> = name
        .split(|c: char| !(c.is_ascii_alphanumeric() || c == ':'))
        .filter(|t| !t.is_empty())
        .map(str::to_owned)
        .collect();
    let (main, per) = match unit.split_once('/') {
        Some((a, b)) => (a.trim(), b.trim()),
        None => (unit.trim(), ""),
    };
    let word = |u: &str, map: fn(&str) -> Option<&'static str>| -> String {
        if u.is_empty() || u.contains(['{', '}']) {
            String::new()
        } else {
            clean_unit(map(u).unwrap_or(u))
        }
    };
    let mut main = word(main, unit_word);
    let mut per = word(per, per_unit_word);
    if !per.is_empty() {
        per = format!("per_{per}");
    }
    if tokens.contains(&main) {
        main.clear();
    }
    if !per.is_empty() {
        let p = per.trim_end_matches('_');
        if tokens.iter().any(|t| t == p) {
            per.clear();
        }
    }
    if !per.is_empty() {
        main = main.trim_end_matches('_').to_owned();
    }
    for u in [main, per] {
        if !u.is_empty() {
            tokens.push(u);
        }
    }
    if kind == Kind::Counter {
        tokens.retain(|t| t != "total");
        tokens.push("total".into());
    }
    if unit == "1" && kind == Kind::Gauge {
        tokens.retain(|t| t != "ratio");
        tokens.push("ratio".into());
    }
    let mut out = tokens.join("_");
    if out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert(0, '_');
    }
    out
}

/// Prometheus' label name: runs of characters outside `[a-zA-Z0-9]` become one `_`, and a
/// leading digit gains `key_`. `__reserved__` names keep their underscores.
fn label_name(s: &str) -> String {
    if s.len() >= 4 && s.starts_with("__") && s.ends_with("__") {
        return format!("__{}__", label_name(&s[2..s.len() - 2]));
    }
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        if c.is_ascii_alphanumeric() {
            out.push(c);
        } else if !out.ends_with('_') {
            out.push('_');
        }
    }
    if out.starts_with(|c: char| c.is_ascii_digit()) {
        out.insert_str(0, "key_");
    }
    out
}

/// A float as Prometheus writes `le` and `quantile` values (`0.25`, `+Inf`).
fn fmt_f64(x: f64) -> String {
    if x == f64::INFINITY {
        "+Inf".into()
    } else if x == f64::NEG_INFINITY {
        "-Inf".into()
    } else if x.is_nan() {
        "NaN".into()
    } else {
        format!("{x}")
    }
}

fn base64(b: &[u8]) -> String {
    const A: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(b.len().div_ceil(3) * 4);
    for c in b.chunks(3) {
        let n = c
            .iter()
            .enumerate()
            .fold(0u32, |n, (i, &x)| n | u32::from(x) << (16 - 8 * i));
        for i in 0..4 {
            out.push(if i <= c.len() {
                char::from(A[(n >> (18 - 6 * i) & 63) as usize])
            } else {
                '='
            });
        }
    }
    out
}

// ---------------------------------------------------------------------------------------------
// Points

/// The outcome of converting a request.
#[derive(Debug, Default)]
pub struct Converted {
    /// Points to write.
    pub points: Points,
    /// Data points refused.
    pub rejected: u64,
    /// Why (the first few reasons).
    pub reasons: Vec<String>,
}

impl Converted {
    fn reject(&mut self, n: u64, why: impl Into<String>) {
        if n == 0 {
            return;
        }
        self.rejected += n;
        let why = why.into();
        if self.reasons.len() < 4 && !self.reasons.contains(&why) {
            self.reasons.push(why);
        }
    }
}

/// Builds the points of a decoded request.
pub fn convert(resources: Vec<Resource>, cfg: &OtlpConfig, db_per_second: i64) -> Converted {
    let mut out = Converted::default();
    let prom = cfg.translation == Translation::Prometheus;
    let label = |s: &str| if prom { label_name(s) } else { s.to_owned() };
    for r in resources {
        let get = |k: &str| {
            r.attrs
                .iter()
                .find(|(n, _)| n == k)
                .map(|(_, v)| v.as_str())
        };
        let job = match (get("service.namespace"), get("service.name")) {
            (Some(ns), Some(n)) if !ns.is_empty() && !n.is_empty() => Some(format!("{ns}/{n}")),
            (_, Some(n)) if !n.is_empty() => Some(n.to_owned()),
            _ => None,
        };
        let instance = get("service.instance.id").filter(|v| !v.is_empty());
        // Tags every point of the resource has: job, instance and promoted attributes.
        let mut base: Vec<(String, String)> = Vec::new();
        for (k, v) in &r.attrs {
            if cfg.promote.iter().any(|p| p == k) && !v.is_empty() {
                base.push((label(k), v.clone()));
            }
        }
        base.retain(|(k, _)| k != "job" && k != "instance");
        if let Some(j) = &job {
            base.push(("job".into(), j.clone()));
        }
        if let Some(i) = instance {
            base.push(("instance".into(), i.to_owned()));
        }
        let mut latest: Option<i64> = None;
        for m in r.metrics {
            convert_metric(m, &base, &label, prom, db_per_second, &mut out, &mut latest);
        }
        // target_info: the resource's other attributes, once, at its latest point.
        if let (Some(ts), true) = (latest, job.is_some() || instance.is_some()) {
            let mut tags = base.clone();
            for (k, v) in &r.attrs {
                if v.is_empty()
                    || matches!(
                        k.as_str(),
                        "service.name" | "service.namespace" | "service.instance.id"
                    )
                {
                    continue;
                }
                let k = label(k);
                if !tags.iter().any(|(n, _)| *n == k) {
                    tags.push((k, v.clone()));
                }
            }
            out.points.push(
                "target_info",
                tags.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                ts,
                [("value", FieldValue::F64(1.0))],
            );
        }
    }
    out
}

/// A point's tags: its attributes, then the resource's where the point lacks them.
fn tags_of(
    attrs: &[(String, String)],
    base: &[(String, String)],
    label: &dyn Fn(&str) -> String,
    delta: bool,
) -> Vec<(String, String)> {
    let mut tags: Vec<(String, String)> = Vec::with_capacity(attrs.len() + base.len() + 1);
    for (k, v) in attrs {
        let k = label(k);
        if v.is_empty() || k == TEMPORALITY_TAG {
            continue;
        }
        match tags.iter_mut().find(|(n, _)| *n == k) {
            // Prometheus joins the values of attributes that collide once escaped.
            Some((_, old)) => {
                old.push(';');
                old.push_str(v);
            }
            None => tags.push((k, v.clone())),
        }
    }
    for (k, v) in base {
        if !tags.iter().any(|(n, _)| n == k) {
            tags.push((k.clone(), v.clone()));
        }
    }
    if delta {
        tags.push((TEMPORALITY_TAG.into(), "delta".into()));
    }
    tags
}

#[allow(clippy::too_many_arguments)]
fn convert_metric(
    m: Metric,
    base: &[(String, String)],
    label: &dyn Fn(&str) -> String,
    prom: bool,
    ps: i64,
    out: &mut Converted,
    latest: &mut Option<i64>,
) {
    let name_for = |kind: Kind| {
        if prom {
            metric_name(&m.name, &m.unit, kind)
        } else {
            m.name.clone()
        }
    };
    let ts = |ns: u64| -> Option<i64> {
        let ns = i64::try_from(ns).ok().filter(|&t| t > 0)?;
        crate::convert_ts(ns, 1_000_000_000, ps)
    };
    let start = |ns: u64| -> Option<i64> {
        let ns = i64::try_from(ns).ok().filter(|&t| t > 0)?;
        crate::convert_ts(ns, 1_000_000_000, ps)
    };
    let stale = f64::from_bits(STALE_NAN);
    let count = |d: &Data| -> u64 {
        (match d {
            Data::Gauge(p) | Data::Sum { points: p, .. } => p.len(),
            Data::Histogram { points, .. } => points.len(),
            Data::Exponential { points, .. } => points.len(),
            Data::Summary(p) => p.len(),
            Data::Empty => 0,
        }) as u64
    };
    if m.name.is_empty() {
        out.reject(count(&m.data), "a metric has no name");
        return;
    }
    let mut note = |t: i64| *latest = Some(latest.map_or(t, |l| l.max(t)));
    match m.data {
        Data::Empty => {}
        Data::Sum { temporality, .. }
        | Data::Histogram { temporality, .. }
        | Data::Exponential { temporality, .. }
            if temporality != 1 && temporality != 2 =>
        {
            let n = count(&m.data);
            out.reject(
                n,
                format!("{}: unspecified aggregation temporality", m.name),
            );
        }
        Data::Gauge(points) => {
            let name = name_for(Kind::Gauge);
            for n in points {
                let Some(t) = ts(n.p.time) else {
                    out.reject(1, "a point has no valid time");
                    continue;
                };
                note(t);
                let tags = tags_of(&n.p.attrs, base, label, false);
                let v = if n.p.flags & 1 != 0 { stale } else { n.value };
                out.points.push(
                    &name,
                    tags.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                    t,
                    [("value", FieldValue::F64(v))],
                );
            }
        }
        Data::Sum {
            points,
            temporality,
            monotonic,
        } => {
            let name = name_for(if monotonic {
                Kind::Counter
            } else {
                Kind::Other
            });
            let delta = temporality == 1;
            for n in points {
                let Some(t) = ts(n.p.time) else {
                    out.reject(1, "a point has no valid time");
                    continue;
                };
                note(t);
                let tags = tags_of(&n.p.attrs, base, label, delta);
                let v = if n.p.flags & 1 != 0 { stale } else { n.value };
                let mut fields = vec![("value", FieldValue::F64(v))];
                if let Some(s) = start(n.p.start) {
                    fields.push(("start_time", FieldValue::I64(s)));
                }
                out.points.push(
                    &name,
                    tags.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                    t,
                    fields,
                );
            }
        }
        Data::Histogram {
            points,
            temporality,
        } => {
            let name = name_for(Kind::Other);
            let delta = temporality == 1;
            for h in points {
                let Some(t) = ts(h.p.time) else {
                    out.reject(1, "a point has no valid time");
                    continue;
                };
                if !h.buckets.is_empty() && h.buckets.len() != h.bounds.len() + 1 {
                    out.reject(1, format!("{}: bucket counts do not match bounds", m.name));
                    continue;
                }
                note(t);
                let no_value = h.p.flags & 1 != 0;
                let val = |x: f64| FieldValue::F64(if no_value { stale } else { x });
                let mut fields: Vec<(String, FieldValue)> =
                    vec![("count".into(), val(h.count as f64))];
                if let Some(s) = h.sum {
                    fields.push(("sum".into(), val(s)));
                }
                if let Some(x) = h.min {
                    fields.push(("min".into(), val(x)));
                }
                if let Some(x) = h.max {
                    fields.push(("max".into(), val(x)));
                }
                if !h.buckets.is_empty() || no_value {
                    let mut acc = 0u64;
                    for (i, b) in h.bounds.iter().enumerate() {
                        acc = acc.saturating_add(h.buckets.get(i).copied().unwrap_or(0));
                        fields.push((format!("le_{}", fmt_f64(*b)), val(acc as f64)));
                    }
                    fields.push(("le_+Inf".into(), val(h.count as f64)));
                }
                if let Some(s) = start(h.p.start) {
                    fields.push(("start_time".into(), FieldValue::I64(s)));
                }
                let tags = tags_of(&h.p.attrs, base, label, delta);
                out.points.push(
                    &name,
                    tags.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                    t,
                    fields.iter().map(|(k, v)| (k.as_str(), v.clone())),
                );
            }
        }
        Data::Exponential {
            points,
            temporality,
        } => {
            let name = name_for(Kind::Other);
            let delta = temporality == 1;
            for e in points {
                let Some(t) = ts(e.p.time) else {
                    out.reject(1, "a point has no valid time");
                    continue;
                };
                let h = if e.p.flags & 1 != 0 {
                    tritan::Histogram::stale()
                } else {
                    tritan::Histogram {
                        scale: i8::try_from(e.scale).unwrap_or(i8::MAX),
                        count: e.count,
                        sum: e.sum.unwrap_or(f64::NAN),
                        min: e.min.unwrap_or(f64::NAN),
                        max: e.max.unwrap_or(f64::NAN),
                        zero_threshold: e.zero_threshold,
                        zero_count: e.zero_count,
                        positive: e.positive,
                        negative: e.negative,
                    }
                };
                if let Err(why) = h.validate() {
                    out.reject(1, format!("{}: {why}", m.name));
                    continue;
                }
                note(t);
                let mut fields = vec![("value", FieldValue::Histogram(Box::new(h)))];
                if let Some(s) = start(e.p.start) {
                    fields.push(("start_time", FieldValue::I64(s)));
                }
                let tags = tags_of(&e.p.attrs, base, label, delta);
                out.points.push(
                    &name,
                    tags.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                    t,
                    fields,
                );
            }
        }
        Data::Summary(points) => {
            let name = name_for(Kind::Other);
            for s in points {
                let Some(t) = ts(s.p.time) else {
                    out.reject(1, "a point has no valid time");
                    continue;
                };
                note(t);
                let no_value = s.p.flags & 1 != 0;
                let val = |x: f64| FieldValue::F64(if no_value { stale } else { x });
                let mut fields: Vec<(String, FieldValue)> = vec![
                    ("count".into(), val(s.count as f64)),
                    ("sum".into(), val(s.sum)),
                ];
                for (q, v) in &s.quantiles {
                    fields.push((format!("quantile_{}", fmt_f64(*q)), val(*v)));
                }
                if let Some(st) = start(s.p.start) {
                    fields.push(("start_time".into(), FieldValue::I64(st)));
                }
                let tags = tags_of(&s.p.attrs, base, label, false);
                out.points.push(
                    &name,
                    tags.iter().map(|(k, v)| (k.as_str(), v.as_str())),
                    t,
                    fields.iter().map(|(k, v)| (k.as_str(), v.clone())),
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Responses

/// An error response: a `google.rpc.Status` (gRPC `code`), in the request's encoding.
fn fail(json: bool, status: u16, code: u64, msg: &str) -> crate::http::Response {
    if json {
        crate::http::Response::json(
            status,
            format!(r#"{{"code":{code},"message":{}}}"#, crate::json_str(msg)),
        )
    } else {
        crate::http::Response::new(status, "application/x-protobuf", status_pb(code, msg))
    }
}

/// `POST /v1/metrics`.
pub(crate) fn handle(req: &crate::http::Request, st: &crate::State) -> crate::http::Response {
    use crate::http::Response;
    use crate::ingest::WriteError;
    let ct = req
        .header("content-type")
        .map(|t| {
            t.split(';')
                .next()
                .unwrap_or("")
                .trim()
                .to_ascii_lowercase()
        })
        .unwrap_or_default();
    let json = match ct.as_str() {
        "application/x-protobuf" => false,
        "application/json" => true,
        _ => {
            return Response::text(
                415,
                "use Content-Type application/x-protobuf or application/json\n",
            );
        }
    };
    let fail = |status: u16, code: u64, msg: &str| fail(json, status, code, msg);
    // gRPC status codes: 3 invalid argument, 8 resource exhausted, 13 internal.
    let decoded = if json {
        decode_json(&req.body)
    } else {
        decode_pb(&req.body)
    };
    let resources = match decoded {
        Ok(r) => r,
        Err(e) => {
            st.metrics.inc(&st.metrics.ingest_rejected_invalid);
            return fail(400, 3, &e);
        }
    };
    let c = convert(resources, &st.otlp, st.precision.per_second());
    let message = if c.rejected > 0 {
        format!(
            "{} data points refused: {}",
            c.rejected,
            c.reasons.join("; ")
        )
    } else {
        String::new()
    };
    match st.ingest.write(c.points) {
        Ok(()) => {
            st.metrics
                .add(&st.metrics.ingest_rejected_points, c.rejected);
            let body = if json {
                response_json(c.rejected, &message).into_bytes()
            } else {
                response_pb(c.rejected, &message)
            };
            let ct = if json {
                "application/json"
            } else {
                "application/x-protobuf"
            };
            Response::new(200, ct, body)
        }
        Err(WriteError::Busy) => {
            fail(429, 8, "write queue full, retry later").with("Retry-After", "1")
        }
        Err(WriteError::Invalid(m)) => fail(400, 3, &m),
        Err(WriteError::Internal(m)) => fail(500, 13, &m),
    }
}

/// A protobuf `ExportMetricsServiceResponse`: empty on full success.
pub fn response_pb(rejected: u64, message: &str) -> Vec<u8> {
    let mut out = Vec::new();
    if rejected > 0 || !message.is_empty() {
        let mut ps = Vec::new();
        if rejected > 0 {
            pb_varint(&mut ps, 1 << 3);
            pb_varint(&mut ps, rejected);
        }
        if !message.is_empty() {
            pb_bytes(&mut ps, 2, message.as_bytes());
        }
        pb_bytes(&mut out, 1, &ps);
    }
    out
}

/// A JSON `ExportMetricsServiceResponse`.
pub fn response_json(rejected: u64, message: &str) -> String {
    if rejected == 0 && message.is_empty() {
        return "{}".into();
    }
    format!(
        r#"{{"partialSuccess":{{"rejectedDataPoints":"{rejected}","errorMessage":{}}}}}"#,
        crate::json_str(message)
    )
}

/// A protobuf `google.rpc.Status` with a message, for error responses.
pub fn status_pb(code: u64, message: &str) -> Vec<u8> {
    let mut out = Vec::new();
    pb_varint(&mut out, 1 << 3);
    pb_varint(&mut out, code);
    pb_bytes(&mut out, 2, message.as_bytes());
    out
}

/// Decodes a protobuf `ExportMetricsServiceResponse` (for clients and tests):
/// (rejected data points, error message).
pub fn decode_response_pb(b: &[u8]) -> Result<(u64, String), String> {
    let (mut n, mut msg) = (0, String::new());
    for f in fields(b) {
        if let (1, Field::Bytes(ps)) = f? {
            for f in fields(ps) {
                match f? {
                    (1, Field::Varint(x)) => n = x,
                    (2, Field::Bytes(x)) => msg = utf8(x)?,
                    _ => {}
                }
            }
        }
    }
    Ok((n, msg))
}

// ---------------------------------------------------------------------------------------------
// Encoding (for clients, tests and benchmarks)

fn enc_attrs(out: &mut Vec<u8>, field: u64, attrs: &[(String, String)]) {
    for (k, v) in attrs {
        let mut any = Vec::new();
        pb_bytes(&mut any, 1, v.as_bytes());
        let mut kv = Vec::new();
        pb_bytes(&mut kv, 1, k.as_bytes());
        pb_bytes(&mut kv, 2, &any);
        pb_bytes(out, field, &kv);
    }
}

fn enc_fixed(out: &mut Vec<u8>, field: u64, x: u64) {
    pb_varint(out, field << 3 | 1);
    out.extend_from_slice(&x.to_le_bytes());
}

fn enc_point(out: &mut Vec<u8>, attrs_field: u64, flags_field: u64, p: &Point) {
    enc_attrs(out, attrs_field, &p.attrs);
    if p.start != 0 {
        enc_fixed(out, 2, p.start);
    }
    enc_fixed(out, 3, p.time);
    if p.flags != 0 {
        pb_varint(out, flags_field << 3);
        pb_varint(out, u64::from(p.flags));
    }
}

/// Encodes a protobuf `ExportMetricsServiceRequest` (string attributes only).
pub fn encode_pb(resources: &[Resource]) -> Vec<u8> {
    let mut out = Vec::new();
    for r in resources {
        let mut rm = Vec::new();
        let mut res = Vec::new();
        enc_attrs(&mut res, 1, &r.attrs);
        pb_bytes(&mut rm, 1, &res);
        let mut sm = Vec::new();
        for m in &r.metrics {
            let mut mb = Vec::new();
            pb_bytes(&mut mb, 1, m.name.as_bytes());
            if !m.unit.is_empty() {
                pb_bytes(&mut mb, 3, m.unit.as_bytes());
            }
            let number = |n: &Number| {
                let mut b = Vec::new();
                enc_point(&mut b, 7, 8, &n.p);
                enc_fixed(&mut b, 4, n.value.to_bits());
                b
            };
            let (kind, body) = match &m.data {
                Data::Gauge(ps) => {
                    let mut d = Vec::new();
                    for n in ps {
                        pb_bytes(&mut d, 1, &number(n));
                    }
                    (5, d)
                }
                Data::Sum {
                    points,
                    temporality,
                    monotonic,
                } => {
                    let mut d = Vec::new();
                    for n in points {
                        pb_bytes(&mut d, 1, &number(n));
                    }
                    pb_varint(&mut d, 2 << 3);
                    pb_varint(&mut d, *temporality);
                    pb_varint(&mut d, 3 << 3);
                    pb_varint(&mut d, u64::from(*monotonic));
                    (7, d)
                }
                Data::Histogram {
                    points,
                    temporality,
                } => {
                    let mut d = Vec::new();
                    for h in points {
                        let mut b = Vec::new();
                        enc_point(&mut b, 9, 10, &h.p);
                        enc_fixed(&mut b, 4, h.count);
                        if let Some(s) = h.sum {
                            enc_fixed(&mut b, 5, s.to_bits());
                        }
                        let packed: Vec<u8> =
                            h.buckets.iter().flat_map(|x| x.to_le_bytes()).collect();
                        if !packed.is_empty() {
                            pb_bytes(&mut b, 6, &packed);
                        }
                        let packed: Vec<u8> = h
                            .bounds
                            .iter()
                            .flat_map(|x| x.to_bits().to_le_bytes())
                            .collect();
                        if !packed.is_empty() {
                            pb_bytes(&mut b, 7, &packed);
                        }
                        if let Some(x) = h.min {
                            enc_fixed(&mut b, 11, x.to_bits());
                        }
                        if let Some(x) = h.max {
                            enc_fixed(&mut b, 12, x.to_bits());
                        }
                        pb_bytes(&mut d, 1, &b);
                    }
                    pb_varint(&mut d, 2 << 3);
                    pb_varint(&mut d, *temporality);
                    (9, d)
                }
                Data::Exponential {
                    points,
                    temporality,
                } => {
                    let mut d = Vec::new();
                    let side = |b: &tritan::Buckets| {
                        let mut out = Vec::new();
                        pb_varint(&mut out, 1 << 3);
                        pb_varint(&mut out, ((b.offset << 1) ^ (b.offset >> 31)) as u32 as u64);
                        let mut packed = Vec::new();
                        for &c in &b.counts {
                            pb_varint(&mut packed, c);
                        }
                        pb_bytes(&mut out, 2, &packed);
                        out
                    };
                    for e in points {
                        let mut b = Vec::new();
                        enc_point(&mut b, 1, 10, &e.p);
                        enc_fixed(&mut b, 4, e.count);
                        if let Some(s) = e.sum {
                            enc_fixed(&mut b, 5, s.to_bits());
                        }
                        pb_varint(&mut b, 6 << 3);
                        pb_varint(&mut b, ((e.scale << 1) ^ (e.scale >> 31)) as u32 as u64);
                        enc_fixed(&mut b, 7, e.zero_count);
                        pb_bytes(&mut b, 8, &side(&e.positive));
                        pb_bytes(&mut b, 9, &side(&e.negative));
                        if let Some(x) = e.min {
                            enc_fixed(&mut b, 12, x.to_bits());
                        }
                        if let Some(x) = e.max {
                            enc_fixed(&mut b, 13, x.to_bits());
                        }
                        enc_fixed(&mut b, 14, e.zero_threshold.to_bits());
                        pb_bytes(&mut d, 1, &b);
                    }
                    pb_varint(&mut d, 2 << 3);
                    pb_varint(&mut d, *temporality);
                    (10, d)
                }
                Data::Summary(ps) => {
                    let mut d = Vec::new();
                    for s in ps {
                        let mut b = Vec::new();
                        enc_point(&mut b, 7, 8, &s.p);
                        enc_fixed(&mut b, 4, s.count);
                        enc_fixed(&mut b, 5, s.sum.to_bits());
                        for (q, v) in &s.quantiles {
                            let mut qv = Vec::new();
                            enc_fixed(&mut qv, 1, q.to_bits());
                            enc_fixed(&mut qv, 2, v.to_bits());
                            pb_bytes(&mut b, 6, &qv);
                        }
                        pb_bytes(&mut d, 1, &b);
                    }
                    (11, d)
                }
                Data::Empty => (0, Vec::new()),
            };
            if kind != 0 {
                pb_bytes(&mut mb, kind, &body);
            }
            pb_bytes(&mut sm, 2, &mb);
        }
        pb_bytes(&mut rm, 2, &sm);
        pb_bytes(&mut out, 1, &rm);
    }
    out
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    #[test]
    fn names_follow_prometheus() {
        let cases = [
            (
                "http.server.duration",
                "s",
                Kind::Other,
                "http_server_duration_seconds",
            ),
            ("requests.count", "1", Kind::Counter, "requests_count_total"),
            ("memory.usage", "By", Kind::Gauge, "memory_usage_bytes"),
            ("cpu.utilization", "1", Kind::Gauge, "cpu_utilization_ratio"),
            (
                "request.sent",
                "By/s",
                Kind::Counter,
                "request_sent_bytes_per_second_total",
            ),
            (
                "http.requests",
                "{request}",
                Kind::Counter,
                "http_requests_total",
            ),
            (
                "queue.rate",
                "{item}/s",
                Kind::Gauge,
                "queue_rate_per_second",
            ),
            ("duration_seconds", "s", Kind::Other, "duration_seconds"),
            ("requests_total", "", Kind::Counter, "requests_total"),
            ("3d.render", "", Kind::Gauge, "_3d_render"),
            ("a..b__c", "", Kind::Gauge, "a_b_c"),
            ("weird", "m/s", Kind::Gauge, "weird_meters_per_second"),
            ("odd", "mo", Kind::Gauge, "odd_mo"),
        ];
        for (n, u, k, want) in cases {
            assert_eq!(metric_name(n, u, k), want, "{n} {u}");
        }
        assert_eq!(label_name("http.method"), "http_method");
        assert_eq!(label_name("label@with$symbols"), "label_with_symbols");
        assert_eq!(label_name("123invalid"), "key_123invalid");
        assert_eq!(label_name("a__b"), "a_b");
        assert_eq!(label_name("__reserved__"), "__reserved__");
        assert_eq!(label_name("_private"), "_private");
        assert_eq!(base64(b"hello"), "aGVsbG8=");
        assert_eq!(base64(b"hi!"), "aGkh");
        assert_eq!(fmt_f64(0.005), "0.005");
        assert_eq!(fmt_f64(1e21), "1000000000000000000000");
        assert_eq!(fmt_f64(f64::INFINITY), "+Inf");
    }

    fn point(attrs: &[(&str, &str)], start: u64, time: u64) -> Point {
        Point {
            attrs: attrs
                .iter()
                .map(|(k, v)| ((*k).into(), (*v).into()))
                .collect(),
            start,
            time,
            flags: 0,
        }
    }

    fn sample() -> Vec<Resource> {
        vec![Resource {
            attrs: vec![
                ("service.name".into(), "api".into()),
                ("service.namespace".into(), "shop".into()),
                ("service.instance.id".into(), "i-1".into()),
                ("host.name".into(), "h1".into()),
            ],
            metrics: vec![
                Metric {
                    name: "http.server.requests".into(),
                    unit: "{request}".into(),
                    data: Data::Sum {
                        points: vec![Number {
                            p: point(&[("http.method", "GET")], 1_000_000_000, 2_000_000_000),
                            value: 5.0,
                        }],
                        temporality: 1,
                        monotonic: true,
                    },
                },
                Metric {
                    name: "http.server.duration".into(),
                    unit: "s".into(),
                    data: Data::Histogram {
                        points: vec![Hist {
                            p: point(&[], 1_000_000_000, 2_000_000_000),
                            count: 6,
                            sum: Some(1.5),
                            min: Some(0.01),
                            max: Some(0.9),
                            buckets: vec![1, 2, 3],
                            bounds: vec![0.1, 0.5],
                        }],
                        temporality: 2,
                    },
                },
                Metric {
                    name: "rpc.latency".into(),
                    unit: "ms".into(),
                    data: Data::Summary(vec![Summ {
                        p: point(&[], 0, 2_000_000_000),
                        count: 3,
                        sum: 30.0,
                        quantiles: vec![(0.5, 9.0), (0.99, 20.0)],
                    }]),
                },
                Metric {
                    name: "temp".into(),
                    unit: "Cel".into(),
                    data: Data::Gauge(vec![Number {
                        p: point(&[("room", "a")], 0, 3_000_000_000),
                        value: 21.5,
                    }]),
                },
                Metric {
                    name: "latency.exp".into(),
                    unit: "s".into(),
                    data: Data::Exponential {
                        points: vec![Exp {
                            p: point(&[("route", "/a")], 1_000_000_000, 2_000_000_000),
                            count: 9,
                            sum: Some(4.5),
                            scale: -2,
                            zero_count: 1,
                            zero_threshold: 1e-9,
                            positive: tritan::Buckets {
                                offset: -3,
                                counts: vec![2, 0, 300],
                            },
                            negative: tritan::Buckets {
                                offset: 1,
                                counts: vec![1],
                            },
                            min: Some(-2.0),
                            max: None,
                        }],
                        temporality: 1,
                    },
                },
            ],
        }]
    }

    #[test]
    fn protobuf_round_trip() {
        let rs = sample();
        assert_eq!(decode_pb(&encode_pb(&rs)).unwrap(), rs);
        assert!(decode_pb(&[0x0a, 0x05, 1]).is_err());
    }

    #[test]
    fn json_matches_protobuf() {
        let doc = r#"{"resourceMetrics":[{"resource":{"attributes":[
            {"key":"service.name","value":{"stringValue":"api"}},
            {"key":"service.namespace","value":{"stringValue":"shop"}},
            {"key":"service.instance.id","value":{"stringValue":"i-1"}},
            {"key":"host.name","value":{"stringValue":"h1"}}]},
          "scopeMetrics":[{"scope":{"name":"x"},"metrics":[
            {"name":"http.server.requests","unit":"{request}","sum":{"aggregationTemporality":1,
             "isMonotonic":true,"dataPoints":[{"attributes":[{"key":"http.method",
             "value":{"stringValue":"GET"}}],"startTimeUnixNano":"1000000000",
             "timeUnixNano":"2000000000","asInt":"5"}]}},
            {"name":"http.server.duration","unit":"s","histogram":{"aggregationTemporality":2,
             "dataPoints":[{"startTimeUnixNano":1000000000,"timeUnixNano":"2000000000",
             "count":"6","sum":1.5,"min":0.01,"max":0.9,"bucketCounts":["1","2",3],
             "explicitBounds":[0.1,0.5]}]}},
            {"name":"rpc.latency","unit":"ms","summary":{"dataPoints":[{"timeUnixNano":
             "2000000000","count":"3","sum":30,"quantileValues":[{"quantile":0.5,"value":9},
             {"quantile":0.99,"value":20}]}]}},
            {"name":"temp","unit":"Cel","gauge":{"dataPoints":[{"attributes":[{"key":"room",
             "value":{"stringValue":"a"}}],"timeUnixNano":"3000000000","asDouble":21.5}]}},
            {"name":"latency.exp","unit":"s","exponentialHistogram":{"aggregationTemporality":1,
             "dataPoints":[{"attributes":[{"key":"route","value":{"stringValue":"/a"}}],
             "startTimeUnixNano":"1000000000","timeUnixNano":"2000000000","count":"9",
             "sum":4.5,"scale":-2,"zeroCount":"1","zeroThreshold":1e-9,
             "positive":{"offset":-3,"bucketCounts":["2",0,"300"]},
             "negative":{"offset":1,"bucketCounts":[1]},"min":-2}]}}
          ]}]}]}"#;
        assert_eq!(decode_json(doc.as_bytes()).unwrap(), sample());
        assert!(decode_json(b"{").is_err());
        assert!(
            decode_json(
                br#"{"resourceMetrics":[{"scopeMetrics":[{"metrics":[{"name":"x",
            "gauge":{"dataPoints":[{"timeUnixNano":"soon"}]}}]}]}]}"#
            )
            .is_err()
        );
    }

    #[test]
    fn attribute_values_render_as_prometheus_does() {
        let mut any = Vec::new();
        // An array [1, "a", true] inside a kvlist {"k": [...]}.
        let mut arr = Vec::new();
        let mut v = Vec::new();
        pb_varint(&mut v, 3 << 3);
        pb_varint(&mut v, 1);
        pb_bytes(&mut arr, 1, &v);
        let mut v = Vec::new();
        pb_bytes(&mut v, 1, b"a");
        pb_bytes(&mut arr, 1, &v);
        let mut v = Vec::new();
        pb_varint(&mut v, 2 << 3);
        pb_varint(&mut v, 1);
        pb_bytes(&mut arr, 1, &v);
        let mut arr_any = Vec::new();
        pb_bytes(&mut arr_any, 5, &arr);
        let mut kv = Vec::new();
        pb_bytes(&mut kv, 1, b"k");
        pb_bytes(&mut kv, 2, &arr_any);
        let mut kvl = Vec::new();
        pb_bytes(&mut kvl, 1, &kv);
        pb_bytes(&mut any, 6, &kvl);
        assert_eq!(pb_any(&any).unwrap(), r#"{"k":[1,"a",true]}"#);
        let mut b = Vec::new();
        pb_bytes(&mut b, 7, b"hi!");
        assert_eq!(pb_any(&b).unwrap(), "aGkh");
        let mut d = Vec::new();
        enc_fixed(&mut d, 4, 2.5f64.to_bits());
        assert_eq!(pb_any(&d).unwrap(), "2.5");
        let j = json::parse(r#"{"arrayValue":{"values":[{"intValue":"7"},{"stringValue":"x"}]}}"#)
            .unwrap();
        let mut s = String::new();
        j_any_into(&j, &mut s, 0, false).unwrap();
        assert_eq!(s, r#"[7,"x"]"#);
    }

    #[test]
    fn responses() {
        assert!(response_pb(0, "").is_empty());
        assert_eq!(
            decode_response_pb(&response_pb(3, "no")).unwrap(),
            (3, "no".into())
        );
        assert_eq!(response_json(0, ""), "{}");
        assert_eq!(
            response_json(2, "x"),
            r#"{"partialSuccess":{"rejectedDataPoints":"2","errorMessage":"x"}}"#
        );
    }
}
