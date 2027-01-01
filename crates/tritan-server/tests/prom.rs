//! Prometheus remote write and query API, with PromQL results checked by hand.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

mod common;

use common::TestServer;
use tritan_server::json::{self, Json};
use tritan_server::prom::remote::{
    HistSample, ReadQuery, Series, decode_read_response, encode_histogram, encode_read_request,
    encode_v1, snappy_decode, snappy_frame,
};

const T0: i64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z, ms

fn enc(s: &str) -> String {
    s.bytes()
        .map(|b| {
            if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
                (b as char).to_string()
            } else {
                format!("%{b:02X}")
            }
        })
        .collect()
}

fn remote_write(ts: &TestServer, series: &[Series]) -> common::Resp {
    ts.req(
        "POST",
        "/api/v1/write",
        &[
            ("Content-Encoding", "snappy"),
            ("Content-Type", "application/x-protobuf"),
            ("X-Prometheus-Remote-Write-Version", "0.1.0"),
        ],
        &snappy_frame(&encode_v1(series)),
    )
}

fn labels(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).into(), (*v).into()))
        .collect()
}

/// Two counters (`http_requests_total`, job api/web, +1 and +2 per second) sampled every 10 s
/// for 10 minutes, and a gauge `temp` for job api.
fn load(ts: &TestServer) {
    let mut series = Vec::new();
    for (job, per_s) in [("api", 1.0), ("web", 2.0)] {
        series.push(Series {
            labels: labels(&[
                ("__name__", "http_requests_total"),
                ("job", job),
                ("instance", "i1"),
            ]),
            samples: (0..=60)
                .map(|i| (T0 + i * 10_000, per_s * (i * 10) as f64))
                .collect(),
            ..Series::default()
        });
    }
    series.push(Series {
        labels: labels(&[("__name__", "temp"), ("job", "api"), ("instance", "i1")]),
        samples: (0..=60)
            .map(|i| (T0 + i * 10_000, 20.0 + (i % 3) as f64))
            .collect(),
        ..Series::default()
    });
    let r = remote_write(ts, &series);
    assert_eq!(r.status, 204, "{}", r.text());
}

/// Runs an instant query at `t` (ms); returns (labels as JSON, value).
fn instant(ts: &TestServer, q: &str, t: i64) -> Vec<(Json, f64)> {
    let r = ts.req(
        "GET",
        &format!("/api/v1/query?query={}&time={}", enc(q), t as f64 / 1000.0),
        &[],
        b"",
    );
    assert_eq!(r.status, 200, "{q}: {}", r.text());
    let v = json::parse(&r.text()).unwrap();
    assert_eq!(v.get("status").unwrap().as_str(), Some("success"));
    let data = v.get("data").unwrap();
    match (
        data.get("resultType").unwrap().as_str().unwrap(),
        data.get("result").unwrap(),
    ) {
        ("vector", Json::Arr(items)) => items
            .iter()
            .map(|it| {
                let Some(Json::Arr(pair)) = it.get("value") else {
                    panic!()
                };
                (
                    it.get("metric").unwrap().clone(),
                    pair[1].as_str().unwrap().parse().unwrap(),
                )
            })
            .collect(),
        ("scalar", Json::Arr(pair)) => {
            vec![(Json::Null, pair[1].as_str().unwrap().parse().unwrap())]
        }
        (t, _) => panic!("{t}"),
    }
}

fn label(m: &Json, k: &str) -> Option<String> {
    m.get(k).and_then(Json::as_str).map(str::to_owned)
}

fn by_job(v: &[(Json, f64)]) -> Vec<(String, f64)> {
    let mut out: Vec<(String, f64)> = v
        .iter()
        .map(|(m, x)| (label(m, "job").unwrap_or_default(), *x))
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-9 * b.abs().max(1.0)
}

#[test]
fn remote_write_and_selectors() {
    let ts = TestServer::new();
    load(&ts);
    let t = T0 + 300_000;
    let v = instant(&ts, "http_requests_total", t);
    assert_eq!(by_job(&v), [("api".into(), 300.0), ("web".into(), 600.0)]);
    assert_eq!(
        label(&v[0].0, "__name__").as_deref(),
        Some("http_requests_total")
    );
    let v = instant(&ts, r#"http_requests_total{job=~"a.*"}"#, t);
    assert_eq!(by_job(&v), [("api".into(), 300.0)]);
    let v = instant(&ts, r#"http_requests_total{job!="api", instance=""}"#, t);
    assert!(v.is_empty(), "instance=\"\" means no instance label");
    let v = instant(&ts, r#"{__name__=~"http_.*", job="web"}"#, t);
    assert_eq!(by_job(&v), [("web".into(), 600.0)]);
    // Lookback: 5 minutes past the last sample (t = 600 s), nothing.
    assert_eq!(instant(&ts, "temp", T0 + 600_000 + 299_000).len(), 1);
    assert!(instant(&ts, "temp", T0 + 600_000 + 300_000).is_empty());
    // Offset.
    let v = instant(&ts, "http_requests_total offset 1m", t);
    assert_eq!(by_job(&v), [("api".into(), 240.0), ("web".into(), 480.0)]);
    // Remote write 2.0 is accepted too (see the unit tests for its decoding); a bad body is 400.
    let r = ts.req(
        "POST",
        "/api/v1/write",
        &[("Content-Encoding", "snappy")],
        b"\xff\xff",
    );
    assert_eq!(r.status, 400);
    let r = remote_write(
        &ts,
        &[Series {
            labels: labels(&[("job", "x")]),
            samples: vec![(T0, 1.0)],
            ..Series::default()
        }],
    );
    assert_eq!(r.status, 400, "no __name__");
}

#[test]
fn functions_and_aggregations() {
    let ts = TestServer::new();
    load(&ts);
    let t = T0 + 300_000;
    // 6 samples in (240 s, 300 s] rising 10 per 10 s: rate 1/s and 2/s, extrapolated exactly.
    let v = by_job(&instant(&ts, "rate(http_requests_total[1m])", t));
    assert!(close(v[0].1, 1.0) && close(v[1].1, 2.0), "{v:?}");
    let v = by_job(&instant(&ts, "increase(http_requests_total[1m])", t));
    assert!(close(v[0].1, 60.0), "{v:?}");
    let v = by_job(&instant(&ts, "irate(http_requests_total[1m])", t));
    assert!(close(v[1].1, 2.0), "{v:?}");
    let v = instant(&ts, "sum(rate(http_requests_total[1m]))", t);
    assert!(close(v[0].1, 3.0), "{v:?}");
    assert_eq!(v[0].0, Json::Obj(vec![]));
    let v = instant(&ts, "sum by (instance) (rate(http_requests_total[1m]))", t);
    assert_eq!(label(&v[0].0, "instance").as_deref(), Some("i1"));
    assert!(label(&v[0].0, "job").is_none());
    let v = by_job(&instant(&ts, "max_over_time(temp[1m])", t));
    assert_eq!(v, [("api".into(), 22.0)]);
    let v = by_job(&instant(&ts, "avg_over_time(temp[30s])", t));
    // Samples at 280, 290, 300 s: i = 28, 29, 30 -> 21, 22, 20.
    assert!(close(v[0].1, 21.0), "{v:?}");
    let v = by_job(&instant(&ts, "count_over_time(temp[1m])", t));
    assert_eq!(v[0].1, 6.0);
    let v = instant(&ts, "topk(1, http_requests_total)", t);
    assert_eq!(by_job(&v), [("web".into(), 600.0)]);
    let v = instant(&ts, "count(http_requests_total)", t);
    assert_eq!(v[0].1, 2.0);
    let v = instant(&ts, "quantile(0.5, http_requests_total)", t);
    assert_eq!(v[0].1, 450.0);
    // Scalars and arithmetic.
    let v = instant(&ts, "2 * 3 + 1", t);
    assert_eq!(v[0].1, 7.0);
    let v = instant(&ts, "time()", t);
    assert_eq!(v[0].1, (t / 1000) as f64);
    let v = by_job(&instant(&ts, "http_requests_total / 100", t));
    assert_eq!(v, [("api".into(), 3.0), ("web".into(), 6.0)]);
    let v = instant(&ts, "http_requests_total / 100", t);
    assert!(
        label(&v[0].0, "__name__").is_none(),
        "arithmetic drops the name"
    );
    let v = instant(&ts, "abs(-temp)", t);
    assert_eq!(v[0].1, 20.0);
    let v = instant(&ts, "clamp_max(http_requests_total, 400)", t);
    assert_eq!(by_job(&v), [("api".into(), 300.0), ("web".into(), 400.0)]);
}

#[test]
fn binary_operators_and_matching() {
    let ts = TestServer::new();
    load(&ts);
    let t = T0 + 300_000;
    // Comparison filters keep the name; bool gives 0/1.
    let v = instant(&ts, "http_requests_total > 400", t);
    assert_eq!(by_job(&v), [("web".into(), 600.0)]);
    assert_eq!(
        label(&v[0].0, "__name__").as_deref(),
        Some("http_requests_total")
    );
    let v = instant(&ts, "http_requests_total > bool 400", t);
    assert_eq!(by_job(&v), [("api".into(), 0.0), ("web".into(), 1.0)]);
    // Vector/vector one-to-one on all labels but the name.
    let v = instant(
        &ts,
        "http_requests_total - http_requests_total offset 1m",
        t,
    );
    assert_eq!(by_job(&v), [("api".into(), 60.0), ("web".into(), 120.0)]);
    // on(): temp has only job=api.
    let v = instant(&ts, "http_requests_total * on(job, instance) temp", t);
    assert_eq!(by_job(&v), [("api".into(), 300.0 * 20.0)]);
    // Many-to-one needs group_left.
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/query?query={}&time={}",
            enc("http_requests_total + on(instance) temp"),
            t / 1000
        ),
        &[],
        b"",
    );
    assert_eq!(r.status, 422, "{}", r.text());
    let v = instant(&ts, "http_requests_total + on(instance) group_left temp", t);
    assert_eq!(by_job(&v), [("api".into(), 320.0), ("web".into(), 620.0)]);
    // Set operators.
    let v = instant(&ts, "http_requests_total and temp", t);
    assert_eq!(by_job(&v), [("api".into(), 300.0)]);
    let v = instant(&ts, "http_requests_total unless temp", t);
    assert_eq!(by_job(&v), [("web".into(), 600.0)]);
    let v = instant(&ts, "temp or http_requests_total", t);
    assert_eq!(v.len(), 2, "temp(api) plus the web counter");
    // absent.
    let v = instant(&ts, r#"absent(nope{job="x"})"#, t);
    assert_eq!(v[0].1, 1.0);
    assert_eq!(label(&v[0].0, "job").as_deref(), Some("x"));
    assert!(instant(&ts, "absent(temp)", t).is_empty());
}

#[test]
fn range_queries_metadata_and_errors() {
    let ts = TestServer::new();
    load(&ts);
    // A range query: 5 steps of 60 s; a form POST as Grafana sends.
    let body = format!(
        "query={}&start={}&end={}&step=60s",
        enc("rate(http_requests_total{job=\"api\"}[1m])"),
        T0 / 1000 + 60,
        T0 / 1000 + 300
    );
    let r = ts.req(
        "POST",
        "/api/v1/query_range",
        &[("Content-Type", "application/x-www-form-urlencoded")],
        body.as_bytes(),
    );
    assert_eq!(r.status, 200, "{}", r.text());
    let v = json::parse(&r.text()).unwrap();
    let data = v.get("data").unwrap();
    assert_eq!(data.get("resultType").unwrap().as_str(), Some("matrix"));
    let Json::Arr(result) = data.get("result").unwrap() else {
        panic!()
    };
    let Json::Arr(values) = result[0].get("values").unwrap() else {
        panic!()
    };
    assert_eq!(values.len(), 5);
    let Json::Arr(first) = &values[0] else {
        panic!()
    };
    assert_eq!(first[0], Json::Int(T0 / 1000 + 60));
    assert!(close(
        first[1].as_str().unwrap().parse::<f64>().unwrap(),
        1.0
    ));
    // Windows are left-open at every step: a sample exactly at t - 30s is outside.
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/query_range?query={}&start={}&end={}&step=60",
            enc("count_over_time(temp[30s])"),
            T0 / 1000 + 240,
            T0 / 1000 + 360
        ),
        &[],
        b"",
    );
    let v = json::parse(&r.text()).unwrap();
    let Json::Arr(result) = v.get("data").unwrap().get("result").unwrap() else {
        panic!()
    };
    let Json::Arr(values) = result[0].get("values").unwrap() else {
        panic!()
    };
    let counts: Vec<&str> = values
        .iter()
        .map(|p| match p {
            Json::Arr(p) => p[1].as_str().unwrap(),
            _ => panic!(),
        })
        .collect();
    assert_eq!(counts, ["3", "3", "3"]);
    // Lookback is left-open at every step too: the last sample (600 s) is gone at 900 s.
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/query_range?query=temp&start={}&end={}&step=100",
            T0 / 1000 + 800,
            T0 / 1000 + 900
        ),
        &[],
        b"",
    );
    let v = json::parse(&r.text()).unwrap();
    let Json::Arr(result) = v.get("data").unwrap().get("result").unwrap() else {
        panic!()
    };
    let Json::Arr(values) = result[0].get("values").unwrap() else {
        panic!()
    };
    assert_eq!(values.len(), 1);
    // RFC 3339 times.
    let r = ts.req("GET", "/api/v1/query_range?query=temp&start=2026-01-01T00:00:00Z&end=2026-01-01T00:10:00Z&step=300", &[], b"");
    assert_eq!(r.status, 200, "{}", r.text());
    // Metadata.
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/series?match[]={}",
            enc(r#"http_requests_total{job="web"}"#)
        ),
        &[],
        b"",
    );
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(
        json::parse(&r.text()).unwrap().get("data").unwrap(),
        &Json::Arr(vec![Json::Obj(vec![
            ("__name__".into(), Json::Str("http_requests_total".into())),
            ("instance".into(), Json::Str("i1".into())),
            ("job".into(), Json::Str("web".into())),
        ])])
    );
    let r = ts.req("GET", "/api/v1/labels", &[], b"");
    assert_eq!(
        json::parse(&r.text()).unwrap().get("data").unwrap(),
        &Json::Arr(
            ["__name__", "instance", "job"]
                .iter()
                .map(|s| Json::Str((*s).into()))
                .collect()
        )
    );
    let r = ts.req("GET", "/api/v1/label/__name__/values", &[], b"");
    assert_eq!(
        json::parse(&r.text()).unwrap().get("data").unwrap(),
        &Json::Arr(vec![
            Json::Str("http_requests_total".into()),
            Json::Str("temp".into())
        ])
    );
    let r = ts.req("GET", "/api/v1/label/job/values", &[], b"");
    assert_eq!(
        json::parse(&r.text()).unwrap().get("data").unwrap(),
        &Json::Arr(vec![Json::Str("api".into()), Json::Str("web".into())])
    );
    assert_eq!(
        ts.req("GET", "/api/v1/status/buildinfo", &[], b"").status,
        200
    );
    // Errors.
    for (path, status, kind) in [
        (
            format!("/api/v1/query?query={}", enc("sum(")),
            400,
            "bad_data",
        ),
        (
            format!("/api/v1/query?query={}", enc("rate(temp)")),
            422,
            "execution",
        ),
        (
            "/api/v1/query_range?query=temp&start=0&end=100000&step=1".to_owned(),
            400,
            "bad_data",
        ),
        ("/api/v1/query_range?query=temp".to_owned(), 400, "bad_data"),
        ("/api/v1/series".to_owned(), 400, "bad_data"),
    ] {
        let r = ts.req("GET", &path, &[], b"");
        assert_eq!(r.status, status, "{path}: {}", r.text());
        let v = json::parse(&r.text()).unwrap();
        assert_eq!(v.get("status").unwrap().as_str(), Some("error"));
        assert_eq!(v.get("errorType").unwrap().as_str(), Some(kind), "{path}");
    }
}

#[test]
fn line_protocol_metrics_are_table_underscore_field() {
    let ts = TestServer::new();
    // TSBS devops style.
    let mut body = String::new();
    for h in 0..3 {
        for m in 0..10 {
            body.push_str(&format!(
                "cpu,hostname=host_{h} usage_user={},usage_system=1 {}\n",
                h * 10 + m,
                (T0 + m * 60_000) * 1_000_000
            ));
        }
    }
    assert_eq!(ts.req("POST", "/write", &[], body.as_bytes()).status, 204);
    let t = T0 + 9 * 60_000;
    let v = instant(
        &ts,
        "max(max_over_time(cpu_usage_user{hostname=~'host_1|host_2'}[5m])) by (hostname)",
        t,
    );
    let mut got: Vec<(String, f64)> = v
        .iter()
        .map(|(m, x)| (label(m, "hostname").unwrap(), *x))
        .collect();
    got.sort_by(|a, b| a.0.cmp(&b.0));
    assert_eq!(got, [("host_1".into(), 19.0), ("host_2".into(), 29.0)]);
    let r = ts.req("GET", "/api/v1/label/__name__/values", &[], b"");
    assert_eq!(
        json::parse(&r.text()).unwrap().get("data").unwrap(),
        &Json::Arr(vec![
            Json::Str("cpu_usage_system".into()),
            Json::Str("cpu_usage_user".into())
        ])
    );
}

#[test]
fn remote_read_returns_samples() {
    let ts = TestServer::new();
    load(&ts);
    let q = ReadQuery {
        start: T0 + 100_000,
        end: T0 + 120_000,
        matchers: vec![
            (0, "__name__".into(), "http_requests_total".into()),
            (2, "job".into(), "a.i".into()),
        ],
    };
    let r = ts.req(
        "POST",
        "/api/v1/read",
        &[
            ("Content-Encoding", "snappy"),
            ("Content-Type", "application/x-protobuf"),
        ],
        &snappy_frame(&encode_read_request(&[q])),
    );
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.header("Content-Encoding"), Some("snappy"));
    let res = decode_read_response(&snappy_decode(&r.body, 1 << 20).unwrap()).unwrap();
    assert_eq!(res.len(), 1);
    assert_eq!(res[0].len(), 1);
    assert_eq!(
        res[0][0].labels,
        labels(&[
            ("__name__", "http_requests_total"),
            ("instance", "i1"),
            ("job", "api")
        ])
    );
    assert_eq!(
        res[0][0].samples,
        [
            (T0 + 100_000, 100.0),
            (T0 + 110_000, 110.0),
            (T0 + 120_000, 120.0)
        ]
    );
}

#[test]
fn metric_names_are_dropped_at_the_end() {
    let ts = TestServer::new();
    load(&ts);
    let t = T0 + 300_000;
    let names = |v: &[(Json, f64)]| -> Vec<Option<String>> {
        let mut n: Vec<Option<String>> = v.iter().map(|(m, _)| label(m, "__name__")).collect();
        n.sort();
        n
    };
    // `by (__name__)` sees the names of series a function has marked (as TSBS queries do).
    let v = instant(
        &ts,
        r#"max(max_over_time({__name__=~"http_requests_total|temp", job="api"}[1m])) by (__name__)"#,
        t,
    );
    assert_eq!(
        names(&v),
        [Some("http_requests_total".into()), Some("temp".into())]
    );
    // Functions, arithmetic and unary minus still drop the name; a filter keeps it.
    for q in [
        "rate(http_requests_total[1m])",
        "http_requests_total * 2",
        "-temp",
        "sum by (job) (temp)",
    ] {
        assert_eq!(
            names(&instant(&ts, q, t)),
            vec![None; instant(&ts, q, t).len()],
            "{q}"
        );
        assert!(!instant(&ts, q, t).is_empty(), "{q}");
    }
    assert_eq!(names(&instant(&ts, "temp > 0", t)), [Some("temp".into())]);
    // Two series that become one label set once the name goes: refused, as in Prometheus.
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/query?query={}&time={}",
            enc(r#"max_over_time({__name__=~"http_requests_total|temp", job="api"}[1m])"#),
            t as f64 / 1000.0
        ),
        &[],
        b"",
    );
    assert_eq!(r.status, 422, "{}", r.text());
    assert!(r.text().contains("same labelset"), "{}", r.text());
}

#[test]
fn selectors_match_series_missing_a_label() {
    let ts = TestServer::new();
    let s = |inst: Option<&str>, v: f64| {
        let mut l = vec![("__name__", "up"), ("job", "j")];
        if let Some(i) = inst {
            l.push(("instance", i));
        }
        Series {
            labels: labels(&l),
            samples: vec![(T0, v)],
            ..Series::default()
        }
    };
    let r = remote_write(&ts, &[s(Some("i1"), 1.0), s(Some("i2"), 2.0), s(None, 3.0)]);
    assert_eq!(r.status, 204, "{}", r.text());
    let sum = |q: &str| -> f64 { instant(&ts, q, T0).iter().map(|(_, x)| x).sum() };
    // A missing label has the value "": these must reach the series without `instance`.
    assert_eq!(sum(r#"up{instance=~"i1|"}"#), 4.0);
    assert_eq!(sum(r#"up{instance=""}"#), 3.0);
    assert_eq!(sum(r#"up{instance!="i2"}"#), 4.0);
    assert_eq!(sum(r#"up{instance=~"i.*"}"#), 3.0);
    assert_eq!(sum(r#"{__name__="up", job="j"}"#), 6.0);
}

fn varint(out: &mut Vec<u8>, mut v: u64) {
    while v >= 0x80 {
        out.push(v as u8 | 0x80);
        v >>= 7;
    }
    out.push(v as u8);
}

fn field_bytes(out: &mut Vec<u8>, field: u64, b: &[u8]) {
    varint(out, field << 3 | 2);
    varint(out, b.len() as u64);
    out.extend_from_slice(b);
}

fn native(count: u64) -> tritan::Histogram {
    tritan::Histogram {
        scale: 1,
        count,
        sum: count as f64 * 0.5,
        min: f64::NAN,
        max: f64::NAN,
        zero_threshold: 0.0,
        zero_count: 0,
        positive: tritan::Buckets {
            offset: 2,
            counts: vec![count - 1, 1],
        },
        negative: tritan::Buckets::default(),
    }
}

fn sql_csv(ts: &TestServer, q: &str) -> String {
    ts.req(
        "GET",
        &format!("/api/v1/sql?format=csv&q={}", enc(q)),
        &[],
        b"",
    )
    .text()
}

#[test]
fn native_histograms_over_remote_write() {
    let ts = TestServer::new();
    // 1.0: histograms next to float samples.
    let s = Series {
        labels: labels(&[("__name__", "rpc_seconds"), ("job", "v1")]),
        histograms: (1..=3)
            .map(|i| HistSample {
                ts: T0 + i * 15_000,
                start: 0,
                value: Ok(native(i as u64 * 10)),
            })
            .collect(),
        ..Series::default()
    };
    let r = remote_write(&ts, &[s]);
    assert_eq!(r.status, 204, "{}", r.text());
    // 2.0: two histograms with a start time, and a custom-bucket one that is skipped.
    let mut series = Vec::new();
    let mut refs = Vec::new();
    for r in [1, 2, 3, 4] {
        varint(&mut refs, r);
    }
    field_bytes(&mut series, 1, &refs);
    for i in 1..=2 {
        field_bytes(
            &mut series,
            3,
            &encode_histogram(T0 + i * 15_000, T0 - 1000, &native(5)),
        );
    }
    let mut custom = Vec::new();
    varint(&mut custom, 4 << 3);
    varint(&mut custom, 105); // zigzag(-53)
    varint(&mut custom, 15 << 3);
    varint(&mut custom, (T0 + 45_000) as u64);
    field_bytes(&mut series, 3, &custom);
    let mut req = Vec::new();
    for sym in ["", "__name__", "rpc_seconds", "job", "v2"] {
        field_bytes(&mut req, 4, sym.as_bytes());
    }
    field_bytes(&mut req, 5, &series);
    let r = ts.req(
        "POST",
        "/api/v1/write",
        &[
            ("Content-Encoding", "snappy"),
            (
                "Content-Type",
                "application/x-protobuf;proto=io.prometheus.write.v2.Request",
            ),
        ],
        &snappy_frame(&req),
    );
    assert_eq!(r.status, 204, "{}", r.text());
    assert_eq!(
        r.header("x-prometheus-remote-write-histograms-written"),
        Some("2")
    );
    assert_eq!(
        r.header("x-prometheus-remote-write-samples-written"),
        Some("0")
    );
    assert_eq!(
        sql_csv(
            &ts,
            "SELECT job, count(value), max(start_time) FROM rpc_seconds GROUP BY job"
        ),
        format!(
            "job,count(value),max(start_time)\r\nv1,3,\r\nv2,2,{}\r\n",
            T0 - 1000
        )
    );
    // Prometheus' bucket index 3 is stored as 2.
    let text = sql_csv(&ts, "SELECT value FROM rpc_seconds WHERE job = 'v1'");
    assert!(
        text.contains(r#"""positive"":{""offset"":2,""counts"":[9,1]}"#),
        "{text}"
    );
    let m = ts.req("GET", "/metrics", &[], b"").text();
    assert!(m.contains("tritan_ingest_rejected_points_total 1"), "{m}");
    // Bucket boundaries as Prometheus has them: schema 1, index 3 ends at 2^(3/2 + 1/2) = 4.
    let v = instant(
        &ts,
        r#"histogram_quantile(1, rpc_seconds{job="v1"})"#,
        T0 + 50_000,
    );
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].1, 4.0);
    let v = instant(
        &ts,
        r#"histogram_count(rpc_seconds{job="v2"})"#,
        T0 + 50_000,
    );
    assert_eq!(v[0].1, 5.0);
    // Remote read returns them as written, in Prometheus' bucket layout.
    let q = ReadQuery {
        start: T0,
        end: T0 + 60_000,
        matchers: vec![
            (0, "__name__".into(), "rpc_seconds".into()),
            (2, "job".into(), "v.*".into()),
        ],
    };
    let r = ts.req(
        "POST",
        "/api/v1/read",
        &[
            ("Content-Encoding", "snappy"),
            ("Content-Type", "application/x-protobuf"),
        ],
        &snappy_frame(&encode_read_request(&[q])),
    );
    assert_eq!(r.status, 200, "{}", r.text());
    let res = decode_read_response(&snappy_decode(&r.body, 1 << 20).unwrap()).unwrap();
    let jobs: Vec<&str> = res[0]
        .iter()
        .map(|s| {
            s.labels
                .iter()
                .find(|(k, _)| k == "job")
                .unwrap()
                .1
                .as_str()
        })
        .collect();
    assert_eq!(jobs, ["v1", "v2"]);
    // (min and max are NaN, unknown in Prometheus' format, so compare as JSON.)
    let got: Vec<(i64, Option<String>)> = res[0][0]
        .histograms
        .iter()
        .map(|h| (h.ts, tritan_sql::histogram_json(h.value.as_ref().unwrap())))
        .collect();
    let want: Vec<(i64, Option<String>)> = (1..=3)
        .map(|i| {
            (
                T0 + i * 15_000,
                tritan_sql::histogram_json(&native(i as u64 * 10)),
            )
        })
        .collect();
    assert_eq!(got, want);
    assert!(res[0][0].samples.is_empty());
    assert_eq!(res[0][1].histograms.len(), 2);
}
