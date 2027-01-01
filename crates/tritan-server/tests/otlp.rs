//! OTLP/HTTP metrics: ingest in both encodings, naming, temporality and wide histograms, read
//! back through PromQL and SQL.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

mod common;

use common::TestServer;
use tritan_server::Config;
use tritan_server::json::{self, Json};
use tritan_server::otlp::{
    Data, Exp, Hist, Metric, Number, OtlpConfig, Point, Resource, Summ, Translation,
    decode_response_pb, encode_pb,
};

const T0: i64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z, ms
const NS: u64 = 1_000_000;

fn ns(ms: i64) -> u64 {
    ms as u64 * NS
}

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

fn post(ts: &TestServer, path: &str, resources: &[Resource]) -> common::Resp {
    ts.req(
        "POST",
        path,
        &[("Content-Type", "application/x-protobuf")],
        &encode_pb(resources),
    )
}

fn write(ts: &TestServer, resources: &[Resource]) -> (u64, String) {
    let r = post(ts, "/v1/metrics", resources);
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.header("content-type"), Some("application/x-protobuf"));
    decode_response_pb(&r.body).unwrap()
}

fn instant(ts: &TestServer, q: &str, t: i64) -> Vec<(Json, f64)> {
    let r = ts.req(
        "GET",
        &format!("/api/v1/query?query={}&time={}", enc(q), t as f64 / 1000.0),
        &[],
        b"",
    );
    assert_eq!(r.status, 200, "{q}: {}", r.text());
    let v = json::parse(&r.text()).unwrap();
    let data = v.get("data").unwrap();
    let Some(Json::Arr(items)) = data.get("result") else {
        panic!("{q}: {}", r.text())
    };
    let mut out: Vec<(Json, f64)> = items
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
        .collect();
    // By job, then the other labels.
    out.sort_by_key(|(m, _)| (label(m, "job"), format!("{m:?}")));
    out
}

fn label(m: &Json, k: &str) -> Option<String> {
    m.get(k).and_then(Json::as_str).map(str::to_owned)
}

fn close(a: f64, b: f64) -> bool {
    (a - b).abs() < 1e-9 * b.abs().max(1.0)
}

fn attrs(pairs: &[(&str, &str)]) -> Vec<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).into(), (*v).into()))
        .collect()
}

fn resource(name: &str, metrics: Vec<Metric>) -> Resource {
    Resource {
        attrs: attrs(&[
            ("service.name", name),
            ("service.namespace", "shop"),
            ("service.instance.id", "i-1"),
            ("host.name", "h1"),
            ("k8s.namespace.name", "prod"),
        ]),
        metrics,
    }
}

/// A counter rising by 1/s, reported every 10 s for 10 minutes: cumulative from service `a`,
/// as deltas from service `b`.
fn counters() -> Vec<Resource> {
    let times = || (1..=60).map(|i| T0 + i * 10_000);
    let point = |t: i64, v: f64| Number {
        p: Point {
            attrs: attrs(&[("http.method", "GET")]),
            start: ns(T0),
            time: ns(t),
            flags: 0,
        },
        value: v,
    };
    let cumulative = times()
        .map(|t| point(t, ((t - T0) / 1000) as f64))
        .collect();
    let mut deltas: Vec<Number> = times().map(|t| point(t, 10.0)).collect();
    for d in &mut deltas {
        d.p.start = d.p.time - ns(10_000);
    }
    let metric = |points, temporality| Metric {
        name: "http.server.requests".into(),
        unit: "{request}".into(),
        data: Data::Sum {
            points,
            temporality,
            monotonic: true,
        },
    };
    vec![
        resource("a", vec![metric(cumulative, 2)]),
        resource("b", vec![metric(deltas, 1)]),
    ]
}

#[test]
fn delta_and_cumulative_counters_agree() {
    let ts = TestServer::new();
    assert_eq!(write(&ts, &counters()), (0, String::new()));
    let t = T0 + 300_000;
    let v = instant(&ts, "http_server_requests_total", t);
    assert_eq!(v.len(), 2);
    let (a, b) = (&v[0], &v[1]);
    assert_eq!(label(&a.0, "job").as_deref(), Some("shop/a"));
    assert_eq!(label(&a.0, "instance").as_deref(), Some("i-1"));
    assert_eq!(label(&a.0, "http_method").as_deref(), Some("GET"));
    assert_eq!(
        label(&a.0, "__temporality__"),
        None,
        "cumulative is untagged"
    );
    assert_eq!(a.1, 300.0);
    assert_eq!(label(&b.0, "__temporality__").as_deref(), Some("delta"));
    assert_eq!(b.1, 10.0);
    for (q, want) in [
        ("rate(http_server_requests_total[1m])", 1.0),
        ("increase(http_server_requests_total[1m])", 60.0),
        ("irate(http_server_requests_total[1m])", 1.0),
        ("rate(http_server_requests_total[5m])", 1.0),
    ] {
        let v = instant(&ts, q, t);
        assert_eq!(v.len(), 2, "{q}");
        for (m, x) in &v {
            assert!(close(*x, want), "{q} {m:?}: {x} != {want}");
        }
    }
    // Both copies add up once the temporality label is aggregated away.
    let v = instant(
        &ts,
        "sum by (job) (rate(http_server_requests_total[1m]))",
        t,
    );
    assert_eq!(v.len(), 2);
    let v = instant(&ts, "sum(rate(http_server_requests_total[1m]))", t);
    assert!(close(v[0].1, 2.0), "{v:?}");
    // The reset time is kept, but is not a metric of its own.
    let v = instant(&ts, "http_server_requests_total_start_time", t);
    assert!(v.is_empty());
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/sql?q={}",
            enc("SELECT max(start_time) FROM http_server_requests_total WHERE job = 'shop/a'")
        ),
        &[],
        b"",
    );
    assert!(r.text().contains(&T0.to_string()), "{}", r.text());
    // SQL increase: the cumulative copy differences its totals (600 − 10, no baseline before
    // the first point); the delta copy sums its points (60 × 10).
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/sql?format=csv&q={}",
            enc("SELECT job, increase(value) FROM http_server_requests_total GROUP BY job")
        ),
        &[],
        b"",
    );
    assert_eq!(
        r.text(),
        "job,increase(value)\r\nshop/a,590.0\r\nshop/b,600.0\r\n",
        "{}",
        r.text()
    );
}

#[test]
fn resources_become_job_instance_and_target_info() {
    let cfg = Config {
        otlp: OtlpConfig {
            promote: vec!["k8s.namespace.name".into()],
            ..OtlpConfig::default()
        },
        ..Config::default()
    };
    let ts = TestServer::start(cfg);
    write(&ts, &counters());
    let t = T0 + 600_000;
    let v = instant(&ts, "target_info", t);
    assert_eq!(v.len(), 2, "{v:?}");
    let m = &v[0].0;
    assert_eq!(label(m, "job").as_deref(), Some("shop/a"));
    assert_eq!(label(m, "host_name").as_deref(), Some("h1"));
    assert_eq!(label(m, "k8s_namespace_name").as_deref(), Some("prod"));
    assert_eq!(label(m, "service_name"), None);
    assert_eq!(v[0].1, 1.0);
    // Promoted: on every point too; others only on target_info.
    let v = instant(
        &ts,
        r#"http_server_requests_total{k8s_namespace_name="prod"}"#,
        t,
    );
    assert_eq!(v.len(), 2);
    assert_eq!(label(&v[0].0, "host_name"), None);
    // The join Prometheus users write for the rest.
    let v = instant(
        &ts,
        "http_server_requests_total * on (job, instance) group_left (host_name) target_info",
        t,
    );
    assert_eq!(v.len(), 2, "{v:?}");
    assert_eq!(label(&v[0].0, "host_name").as_deref(), Some("h1"));
}

fn histogram(temporality: u64, count: u64, buckets: Vec<u64>, t: i64) -> Metric {
    Metric {
        name: "http.server.duration".into(),
        unit: "s".into(),
        data: Data::Histogram {
            points: vec![Hist {
                p: Point {
                    attrs: Vec::new(),
                    start: ns(T0),
                    time: ns(t),
                    flags: 0,
                },
                count,
                sum: Some(count as f64 * 0.2),
                min: Some(0.01),
                max: Some(0.9),
                buckets,
                bounds: vec![0.1, 0.5, 1.0],
            }],
            temporality,
        },
    }
}

#[test]
fn histograms_are_wide_rows_read_as_buckets() {
    let ts = TestServer::new();
    let mut rs = Vec::new();
    for i in 1..=30 {
        let t = T0 + i * 10_000;
        let k = i as u64;
        // Cumulative: 10 observations every 10 s: 2 <= 0.1, 5 more <= 0.5, 3 more <= 1.
        rs.push(resource(
            "a",
            vec![histogram(2, 10 * k, vec![2 * k, 5 * k, 3 * k, 0], t)],
        ));
    }
    for (n, (_, msg)) in rs
        .iter()
        .map(|r| write(&ts, std::slice::from_ref(r)))
        .enumerate()
    {
        assert!(msg.is_empty(), "{n}: {msg}");
    }
    let t = T0 + 300_000;
    let v = instant(&ts, "http_server_duration_seconds_bucket", t);
    let got: Vec<(String, f64)> = v
        .iter()
        .map(|(m, x)| (label(m, "le").unwrap(), *x))
        .collect();
    assert_eq!(
        got,
        [
            ("+Inf".into(), 300.0),
            ("0.1".into(), 60.0),
            ("0.5".into(), 210.0),
            ("1".into(), 300.0)
        ]
    );
    let v = instant(&ts, r#"http_server_duration_seconds_bucket{le="0.5"}"#, t);
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].1, 210.0);
    assert_eq!(
        instant(&ts, "http_server_duration_seconds_count", t)[0].1,
        300.0
    );
    assert!(close(
        instant(&ts, "http_server_duration_seconds_sum", t)[0].1,
        60.0
    ));
    // Median: rank 5 of 10 per interval falls in (0.1, 0.5], 3/5 of the way.
    let v = instant(
        &ts,
        "histogram_quantile(0.5, sum by (le) (rate(http_server_duration_seconds_bucket[1m])))",
        t,
    );
    assert_eq!(v.len(), 1, "{v:?}");
    assert!(close(v[0].1, 0.1 + 0.4 * 3.0 / 5.0), "{v:?}");
    // The series API lists each bucket.
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/series?match[]={}",
            enc("http_server_duration_seconds_bucket")
        ),
        &[],
        b"",
    );
    assert_eq!(r.text().matches(r#""le":"#).count(), 4, "{}", r.text());
}

#[test]
fn delta_histograms_sum_in_rate() {
    let ts = TestServer::new();
    for i in 1..=30 {
        let t = T0 + i * 10_000;
        write(
            &ts,
            &[resource("b", vec![histogram(1, 10, vec![2, 5, 3, 0], t)])],
        );
    }
    let t = T0 + 300_000;
    let v = instant(
        &ts,
        "histogram_quantile(0.5, sum by (le) (rate(http_server_duration_seconds_bucket[1m])))",
        t,
    );
    assert!(close(v[0].1, 0.1 + 0.4 * 3.0 / 5.0), "{v:?}");
    let v = instant(&ts, "increase(http_server_duration_seconds_count[1m])", t);
    assert!(close(v[0].1, 60.0), "{v:?}");
}

#[test]
fn summaries_gauges_and_refused_points() {
    let ts = TestServer::new();
    let t = T0 + 10_000;
    let p = |a: &[(&str, &str)]| Point {
        attrs: attrs(a),
        start: 0,
        time: ns(t),
        flags: 0,
    };
    let rs = vec![resource(
        "a",
        vec![
            Metric {
                name: "rpc.latency".into(),
                unit: "ms".into(),
                data: Data::Summary(vec![Summ {
                    p: p(&[]),
                    count: 3,
                    sum: 30.0,
                    quantiles: vec![(0.5, 9.0), (0.99, 20.0)],
                }]),
            },
            Metric {
                name: "system.cpu.utilization".into(),
                unit: "1".into(),
                data: Data::Gauge(vec![
                    Number {
                        p: p(&[("cpu", "0")]),
                        value: 0.25,
                    },
                    Number {
                        p: Point {
                            flags: 1, // no recorded value: a stale marker
                            ..p(&[("cpu", "1")])
                        },
                        value: 0.5,
                    },
                ]),
            },
            Metric {
                name: "latency.exp".into(),
                unit: "s".into(),
                data: Data::Exponential {
                    points: vec![Exp {
                        p: p(&[]),
                        scale: 21, // finer than OpenTelemetry allows
                        ..Exp::default()
                    }],
                    temporality: 2,
                },
            },
            Metric {
                name: "bad".into(),
                unit: String::new(),
                data: Data::Gauge(vec![Number {
                    p: Point { time: 0, ..p(&[]) },
                    value: 1.0,
                }]),
            },
        ],
    )];
    let (rejected, msg) = write(&ts, &rs);
    assert_eq!(rejected, 2);
    assert!(msg.contains("latency.exp: histogram scale 21"), "{msg}");
    assert!(msg.contains("no valid time"), "{msg}");
    let v = instant(&ts, "rpc_latency_milliseconds", t);
    let got: Vec<(String, f64)> = v
        .iter()
        .map(|(m, x)| (label(m, "quantile").unwrap(), *x))
        .collect();
    assert_eq!(got, [("0.5".into(), 9.0), ("0.99".into(), 20.0)]);
    let v = instant(&ts, r#"rpc_latency_milliseconds{quantile="0.99"}"#, t);
    assert_eq!(v.len(), 1);
    assert_eq!(instant(&ts, "rpc_latency_milliseconds_count", t)[0].1, 3.0);
    // The stale point hides its series.
    let v = instant(&ts, "system_cpu_utilization_ratio", t);
    assert_eq!(v.len(), 1);
    assert_eq!(label(&v[0].0, "cpu").as_deref(), Some("0"));
}

#[test]
fn json_encoding_alias_and_errors() {
    let ts = TestServer::new();
    let doc = format!(
        r#"{{"resourceMetrics":[{{"resource":{{"attributes":[
          {{"key":"service.name","value":{{"stringValue":"j"}}}}]}},
          "scopeMetrics":[{{"metrics":[{{"name":"queue.depth","unit":"{{item}}",
          "gauge":{{"dataPoints":[{{"timeUnixNano":"{}","asInt":"7"}}]}}}}]}}]}}]}}"#,
        ns(T0 + 1000)
    );
    for path in ["/v1/metrics", "/api/v1/otlp/v1/metrics"] {
        let r = ts.req(
            "POST",
            path,
            &[("Content-Type", "application/json; charset=utf-8")],
            doc.as_bytes(),
        );
        assert_eq!(r.status, 200, "{path}: {}", r.text());
        assert_eq!(r.header("content-type"), Some("application/json"));
        assert_eq!(r.text(), "{}");
    }
    let v = instant(&ts, "queue_depth", T0 + 2000);
    assert_eq!(v.len(), 1);
    assert_eq!(label(&v[0].0, "job").as_deref(), Some("j"));
    assert_eq!(v[0].1, 7.0);
    // Errors: JSON status in the request's encoding; unknown types are 415.
    let r = ts.req(
        "POST",
        "/v1/metrics",
        &[("Content-Type", "application/json")],
        b"{",
    );
    assert_eq!(r.status, 400);
    assert!(r.text().contains(r#""code":3"#), "{}", r.text());
    let r = ts.req(
        "POST",
        "/v1/metrics",
        &[("Content-Type", "text/plain")],
        b"x",
    );
    assert_eq!(r.status, 415);
    let r = ts.req(
        "POST",
        "/v1/metrics",
        &[("Content-Type", "application/x-protobuf")],
        &[0x0a, 0x05, 1],
    );
    assert_eq!(r.status, 400);
    assert_eq!(r.header("content-type"), Some("application/x-protobuf"));
    let r = ts.req("GET", "/v1/metrics", &[], b"");
    assert_eq!(r.status, 405);
    // A field type conflict refuses the whole request.
    let r = ts.req(
        "POST",
        "/write?precision=ms",
        &[],
        format!("queue_depth value=\"x\" {}", T0 + 5000).as_bytes(),
    );
    assert_eq!(r.status, 400, "{}", r.text());
}

#[test]
fn names_can_be_kept_as_sent() {
    let cfg = Config {
        otlp: OtlpConfig {
            translation: Translation::None,
            ..OtlpConfig::default()
        },
        ..Config::default()
    };
    let ts = TestServer::start(cfg);
    let rs = vec![Resource {
        attrs: attrs(&[("service.name", "x")]),
        metrics: vec![Metric {
            name: "http.server.active_requests".into(),
            unit: "{request}".into(),
            data: Data::Gauge(vec![Number {
                p: Point {
                    attrs: attrs(&[("http.method", "GET")]),
                    start: 0,
                    time: ns(T0),
                    flags: 0,
                },
                value: 3.0,
            }]),
        }],
    }];
    write(&ts, &rs);
    let tables = ts.db.tables().unwrap();
    let t = tables
        .iter()
        .find(|t| t.name == "http.server.active_requests")
        .unwrap();
    assert_eq!(t.fields[0].name, "value");
    let series = ts.db.series_list(&t.name, &[]).unwrap();
    assert!(
        series[0].1.iter().any(|(k, _)| k == "http.method"),
        "{series:?}"
    );
}

/// Ingest throughput, OTLP against line protocol, on the same values: 100 hosts × 10 gauges,
/// 10,000 values per request from 4 client threads. Run with
/// `cargo test --release --test otlp -- --ignored --nocapture`.
#[test]
#[ignore = "a measurement, not a check"]
fn throughput_against_line_protocol() {
    const HOSTS: usize = 100;
    const FIELDS: [&str; 10] = [
        "usage_user",
        "usage_system",
        "usage_idle",
        "usage_nice",
        "usage_iowait",
        "usage_irq",
        "usage_softirq",
        "usage_steal",
        "usage_guest",
        "usage_guest_nice",
    ];
    const STEPS: usize = 10; // timestamps per request
    const REQUESTS: usize = 200;
    let value = |h: usize, f: usize, t: usize| ((h * 31 + f * 7 + t * 13) % 1000) as f64 / 10.0;
    let lp: Vec<Vec<u8>> = (0..REQUESTS)
        .map(|r| {
            let mut s = String::new();
            for k in 0..STEPS {
                let t = r * STEPS + k;
                for h in 0..HOSTS {
                    s.push_str(&format!("cpu,host=host_{h} "));
                    for (f, name) in FIELDS.iter().enumerate() {
                        if f > 0 {
                            s.push(',');
                        }
                        s.push_str(&format!("{name}={}", value(h, f, t)));
                    }
                    s.push_str(&format!(" {}\n", T0 + t as i64 * 10_000));
                }
            }
            s.into_bytes()
        })
        .collect();
    // The same values one per line, in one table per gauge: the shape OTLP writes.
    let lp1: Vec<Vec<u8>> = (0..REQUESTS)
        .map(|r| {
            let mut s = String::new();
            for k in 0..STEPS {
                let t = r * STEPS + k;
                for h in 0..HOSTS {
                    for (f, name) in FIELDS.iter().enumerate() {
                        s.push_str(&format!(
                            "cpu_{name}_percent,host=host_{h},host_name=host_{h},job=node value={} {}\n",
                            value(h, f, t),
                            T0 + t as i64 * 10_000
                        ));
                    }
                }
            }
            s.into_bytes()
        })
        .collect();
    let otlp: Vec<Vec<u8>> = (0..REQUESTS)
        .map(|r| {
            let rs: Vec<Resource> = (0..HOSTS)
                .map(|h| Resource {
                    attrs: attrs(&[
                        ("service.name", "node"),
                        ("host.name", &format!("host_{h}")),
                    ]),
                    metrics: FIELDS
                        .iter()
                        .enumerate()
                        .map(|(f, name)| Metric {
                            name: format!("cpu.{name}"),
                            unit: "%".into(),
                            data: Data::Gauge(
                                (0..STEPS)
                                    .map(|k| {
                                        let t = r * STEPS + k;
                                        Number {
                                            p: Point {
                                                attrs: attrs(&[("host", &format!("host_{h}"))]),
                                                start: 0,
                                                time: ns(T0 + t as i64 * 10_000),
                                                flags: 0,
                                            },
                                            value: value(h, f, t),
                                        }
                                    })
                                    .collect(),
                            ),
                        })
                        .collect(),
                })
                .collect();
            encode_pb(&rs)
        })
        .collect();
    let values = (REQUESTS * STEPS * HOSTS * FIELDS.len()) as f64;
    let run = |name: &str, path: &str, ct: &str, bodies: &[Vec<u8>]| {
        let ts = TestServer::new();
        let start = std::time::Instant::now();
        std::thread::scope(|s| {
            for part in bodies.chunks(bodies.len() / 4) {
                let ts = &ts;
                s.spawn(move || {
                    let mut c = ts.client();
                    for b in part {
                        let r = c.send("POST", path, &[("Content-Type", ct)], b);
                        assert!(r.status < 300, "{}", r.text());
                    }
                });
            }
        });
        let secs = start.elapsed().as_secs_f64();
        let bytes: usize = bodies.iter().map(Vec::len).sum();
        println!(
            "{name}: {:.2}M values/s, {:.1} bytes/value on the wire",
            values / secs / 1e6,
            bytes as f64 / values
        );
    };
    run("line protocol", "/write?precision=ms", "text/plain", &lp);
    run(
        "line protocol, one value per line",
        "/write?precision=ms",
        "text/plain",
        &lp1,
    );
    run(
        "OTLP protobuf",
        "/v1/metrics",
        "application/x-protobuf",
        &otlp,
    );
}

/// A restart the value alone does not show: the counter was at 100, the process restarted
/// and counted 150 before its next report. The new start time marks the reset.
#[test]
fn start_time_marks_resets_values_hide() {
    let ts = TestServer::new();
    let point = |s: i64, v: f64, start: i64| Number {
        p: Point {
            attrs: Vec::new(),
            start: ns(start),
            time: ns(T0 + s * 1000),
            flags: 0,
        },
        value: v,
    };
    let mut points: Vec<Number> = (1..=10)
        .map(|i| point(i * 10, (i * 10) as f64, T0))
        .collect();
    points.push(point(110, 150.0, T0 + 100_000));
    points.push(point(120, 160.0, T0 + 100_000));
    let rs = vec![resource(
        "a",
        vec![Metric {
            name: "jobs.done".into(),
            unit: String::new(),
            data: Data::Sum {
                points,
                temporality: 2,
                monotonic: true,
            },
        }],
    )];
    write(&ts, &rs);
    let t = T0 + 120_000;
    // Window (60 s, 120 s]: 70, 80, 90, 100, then 150, 160 after the reset: 90 + 100 = 190,
    // extrapolated over the 50 s sampled to the 60 s window: × 1.2.
    let v = instant(&ts, "increase(jobs_done_total[1m])", t);
    assert!(close(v[0].1, 228.0), "{v:?}");
    let v = instant(&ts, "irate(jobs_done_total[1m])", t);
    assert!(close(v[0].1, 1.0), "{v:?}");
    let v = instant(&ts, "irate(jobs_done_total[1m])", T0 + 110_000);
    assert!(close(v[0].1, 15.0), "{v:?}");
    // Without a start time, the same values read as a plain rise (Prometheus' heuristic).
    let r = ts.req(
        "POST",
        "/write?precision=ms",
        &[],
        (1..=12)
            .map(|i| {
                let v = [10, 20, 30, 40, 50, 60, 70, 80, 90, 100, 150, 160][i - 1];
                format!("plain_total value={v} {}\n", T0 + i as i64 * 10_000)
            })
            .collect::<String>()
            .as_bytes(),
    );
    assert_eq!(r.status, 204, "{}", r.text());
    let v = instant(&ts, "increase(plain_total[1m])", t);
    assert!(close(v[0].1, 108.0), "{v:?}");
}

fn exp_point(attrs_: &[(&str, &str)], start: i64, t: i64, scale: i32, counts: Vec<u64>) -> Exp {
    let count = counts.iter().sum::<u64>() + 1;
    Exp {
        p: Point {
            attrs: attrs(attrs_),
            start: ns(start),
            time: ns(t),
            flags: 0,
        },
        count,
        sum: Some(count as f64 * 0.25),
        scale,
        zero_count: 1,
        zero_threshold: 0.0,
        positive: tritan::Buckets { offset: -4, counts },
        negative: tritan::Buckets::default(),
        min: Some(0.0),
        max: Some(2.0),
    }
}

#[test]
fn exponential_histograms_are_stored_natively() {
    let ts = TestServer::new();
    let metric = |temporality, points| Metric {
        name: "http.server.request.duration".into(),
        unit: "s".into(),
        data: Data::Exponential {
            points,
            temporality,
        },
    };
    for i in 1..=3i64 {
        let t = T0 + i * 10_000;
        let (rejected, msg) = write(
            &ts,
            &[
                resource(
                    "a",
                    vec![metric(
                        2,
                        vec![exp_point(&[], T0, t, 3, vec![i as u64, 0, 2])],
                    )],
                ),
                resource(
                    "b",
                    vec![metric(1, vec![exp_point(&[], t - 10_000, t, 3, vec![1])])],
                ),
            ],
        );
        assert_eq!((rejected, msg.as_str()), (0, ""));
    }
    // A stale point ends the cumulative stream.
    let stale = Exp {
        p: Point {
            flags: 1,
            ..exp_point(&[], T0, T0 + 40_000, 3, vec![]).p
        },
        ..Exp::default()
    };
    write(&ts, &[resource("a", vec![metric(2, vec![stale])])]);
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/sql?format=csv&q={}",
            enc(
                "SELECT job, value, start_time FROM http_server_request_duration_seconds \
                 WHERE job = 'shop/a'"
            )
        ),
        &[],
        b"",
    );
    let text = r.text();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines.len(), 5, "{text}");
    assert_eq!(lines[0], "job,value,start_time");
    assert_eq!(
        lines[1],
        format!(
            "shop/a,\"{{\"\"count\"\":4,\"\"sum\"\":1.0,\"\"min\"\":0.0,\"\"max\"\":2.0,\"\"scale\"\":3,\"\"zero_threshold\"\":0.0,\"\"zero_count\"\":1,\"\"positive\"\":{{\"\"offset\"\":-4,\"\"counts\"\":[1,0,2]}},\"\"negative\"\":{{\"\"offset\"\":0,\"\"counts\"\":[]}}}}\",{T0}"
        )
    );
    assert_eq!(
        lines[4],
        format!("shop/a,,{T0}"),
        "a stale marker prints as null"
    );
    // Counts: the cumulative stream (3 points and a stale marker), the delta stream (3).
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/sql?format=csv&q={}",
            enc("SELECT job, count(value) FROM http_server_request_duration_seconds GROUP BY job")
        ),
        &[],
        b"",
    );
    assert_eq!(r.text(), "job,count(value)\r\nshop/a,4\r\nshop/b,3\r\n");
    // The delta stream is its own series, tagged as such.
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/sql?format=csv&q={}",
            enc(
                "SELECT count(value) FROM http_server_request_duration_seconds \
                 WHERE __temporality__ = 'delta'"
            )
        ),
        &[],
        b"",
    );
    assert_eq!(r.text(), "count(value)\r\n3\r\n");
}

#[test]
fn promql_reads_native_histograms() {
    let ts = TestServer::new();
    // Every 10 s, 4 observations: one in (1, 2], two in (2, 4], one in (4, 8], summing to 10.
    let point = |start: i64, t: i64, n: u64| Exp {
        p: Point {
            attrs: Vec::new(),
            start: ns(start),
            time: ns(t),
            flags: 0,
        },
        count: 4 * n,
        sum: Some(10.0 * n as f64),
        scale: 0,
        positive: tritan::Buckets {
            offset: 0,
            counts: vec![n, 2 * n, n],
        },
        ..Exp::default()
    };
    let metric = |temporality, p| Metric {
        name: "rpc.duration".into(),
        unit: "s".into(),
        data: Data::Exponential {
            points: vec![p],
            temporality,
        },
    };
    let restart = T0 + 275_000;
    for i in 1..=30i64 {
        let t = T0 + i * 10_000;
        let n = i as u64;
        // "c" restarts before point 28, with a new start time.
        let c = if i >= 28 {
            point(restart, t, n - 27)
        } else {
            point(T0, t, n)
        };
        let (rejected, _) = write(
            &ts,
            &[
                resource("a", vec![metric(2, point(T0, t, n))]),
                resource("b", vec![metric(1, point(t - 10_000, t, 1))]),
                resource("c", vec![metric(2, c)]),
            ],
        );
        assert_eq!(rejected, 0);
    }
    let t = T0 + 300_000;
    let by_job = |q: &str| -> Vec<(String, f64)> {
        instant(&ts, q, t)
            .iter()
            .map(|(m, v)| (label(m, "job").unwrap_or_default(), *v))
            .collect()
    };
    let each = |q: &str, want: f64| {
        let got = by_job(q);
        assert_eq!(got.len(), 3, "{q}: {got:?}");
        for (job, v) in got {
            assert!(close(v, want), "{q}: {job} = {v}, want {want}");
        }
    };
    // Window (t − 60 s, t]: six points. Delta: 6 × 4 = 24. Cumulative: 20 sampled over 50 s,
    // extrapolated to 60 s = 24 (for "c", across its restart).
    let x = "rpc_duration_seconds";
    each(&format!("histogram_count(increase({x}[1m]))"), 24.0);
    each(&format!("histogram_count(rate({x}[1m]))"), 0.4);
    each(&format!("histogram_sum(increase({x}[1m]))"), 60.0);
    each(&format!("histogram_avg(increase({x}[1m]))"), 2.5);
    // The median is halfway through (2, 4] in log space: 2^1.5.
    each(
        &format!("histogram_quantile(0.5, sum by (job) (rate({x}[1m])))"),
        2f64.powf(1.5),
    );
    each(&format!("histogram_fraction(0, 2, rate({x}[1m]))"), 0.25);
    let all = by_job(&format!("histogram_count(sum(increase({x}[1m])))"));
    assert_eq!(all.len(), 1);
    assert!(close(all[0].1, 72.0), "{all:?}");
    // Instant: the newest histogram as stored.
    let got = by_job(&format!("histogram_count({x})"));
    assert_eq!(
        got,
        [
            ("shop/a".into(), 120.0),
            ("shop/b".into(), 4.0),
            ("shop/c".into(), 12.0)
        ]
    );
    // avg, scalar products and quotients, irate, and + / − between matched histograms.
    each(
        &format!("histogram_count(avg by (job) (increase({x}[1m])))"),
        24.0,
    );
    let avg = by_job(&format!("histogram_count(avg(increase({x}[1m])))"));
    assert!(close(avg[0].1, 24.0), "{avg:?}");
    each(&format!("histogram_count(increase({x}[1m]) * 2)"), 48.0);
    each(&format!("histogram_count(2 * increase({x}[1m]))"), 48.0);
    each(&format!("histogram_count(increase({x}[1m]) / 4)"), 6.0);
    each(&format!("histogram_count(irate({x}[1m]))"), 0.4);
    let diff = by_job(&format!(
        r#"histogram_count(increase({x}{{job="shop/a"}}[1m]) - ignoring(job) increase({x}{{job="shop/c"}}[1m]))"#
    ));
    assert_eq!(diff.len(), 1);
    assert!(close(diff[0].1, 0.0), "{diff:?}");
    assert_eq!(diff[0].0, "shop/a", "the left side's labels");
    let both = by_job(&format!(
        r#"histogram_sum(increase({x}{{job="shop/a"}}[1m]) + on(instance) increase({x}{{job="shop/b"}}[1m]))"#
    ));
    assert!(close(both[0].1, 120.0), "{both:?}");
    // Observations at bucket midpoints √2, √8 and √32 (6, 12 and 6 of them), mean 2.5.
    let var = (6.0 * (2f64.sqrt() - 2.5).powi(2)
        + 12.0 * (8f64.sqrt() - 2.5).powi(2)
        + 6.0 * (32f64.sqrt() - 2.5).powi(2))
        / 24.0;
    each(&format!("histogram_stdvar(increase({x}[1m]))"), var);
    each(&format!("histogram_stddev(increase({x}[1m]))"), var.sqrt());
    // Functions of classic histograms still work beside these; floats give nothing.
    assert!(by_job(&format!("histogram_count(rate({x}_count[1m]))")).is_empty());
    // Histogram results, as Prometheus' API shows them.
    let q = format!(r#"sum(increase({x}{{job="shop/b"}}[1m]))"#);
    let r = ts.req(
        "GET",
        &format!("/api/v1/query?query={}&time={}", enc(&q), t as f64 / 1000.0),
        &[],
        b"",
    );
    assert_eq!(
        r.text(),
        r#"{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"histogram":[1767225900,{"count":"24","sum":"60","buckets":[[0,"1","2","6"],[0,"2","4","12"],[0,"4","8","6"]]}]}]}}"#
    );
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/query_range?query={}&start={}&end={}&step=60",
            enc(&format!("rate({x}[1m])")),
            (T0 + 240_000) as f64 / 1000.0,
            t as f64 / 1000.0
        ),
        &[],
        b"",
    );
    let text = r.text();
    assert_eq!(
        text.matches(r#""histograms":[[1767225840,{"count":"0.4""#)
            .count(),
        3,
        "{text}"
    );
    assert!(!text.contains("__name__"), "rate drops the name: {text}");
}
