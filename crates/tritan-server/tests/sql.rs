//! SQL over HTTP: formats, plans and errors.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

mod common;

use common::TestServer;
use tritan_server::arrow::{ArrowColumn, ArrowType, read};
use tritan_server::http::{Conn, percent_decode};
use tritan_server::json::{self, Json};

const HOUR_MS: i64 = 3_600_000;
const T0_MS: i64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z

fn load(ts: &TestServer) {
    let mut body = String::new();
    // 2 hosts x 2 hours at 1 minute; host b has a string field on the hour.
    for (h, host) in ["a", "b"].iter().enumerate() {
        for m in 0..120 {
            let t = T0_MS + m * 60_000;
            body.push_str(&format!(
                "cpu,host={host},region=us usage={},n={m}i",
                m as f64 + h as f64 * 0.5
            ));
            if *host == "b" && m % 60 == 0 {
                body.push_str(",note=\"on the hour, \\\"quoted\\\"\"");
            }
            body.push_str(&format!(" {t}\n"));
        }
    }
    let r = ts.req("POST", "/write?precision=ms", &[], body.as_bytes());
    assert_eq!(r.status, 204, "{}", r.text());
}

fn enc(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-_.~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    assert_eq!(percent_decode(&out, true).unwrap(), s);
    out
}

fn get(ts: &TestServer, sql: &str, format: &str) -> common::Resp {
    ts.req(
        "GET",
        &format!("/api/v1/sql?q={}&format={format}", enc(sql)),
        &[],
        b"",
    )
}

fn rows(r: &common::Resp) -> Vec<Json> {
    assert_eq!(r.status, 200, "{}", r.text());
    match json::parse(&r.text()).unwrap() {
        Json::Arr(v) => v,
        v => panic!("{v:?}"),
    }
}

#[test]
fn raw_rows_in_every_format() {
    let ts = TestServer::new();
    load(&ts);
    let sql = "SELECT time, host, usage, note FROM cpu WHERE host = 'b' AND time >= '2026-01-01T00:59:00Z' AND time < '2026-01-01T01:01:00Z'";
    let r = get(&ts, sql, "json");
    assert_eq!(r.header("Content-Type"), Some("application/json"));
    assert_eq!(r.header("Transfer-Encoding"), Some("chunked"));
    let v = rows(&r);
    assert_eq!(v.len(), 2);
    assert_eq!(
        v[0].get("time").unwrap().as_str(),
        Some("2026-01-01T00:59:00.000Z")
    );
    assert_eq!(v[0].get("host").unwrap().as_str(), Some("b"));
    assert_eq!(v[0].get("usage"), Some(&Json::Num(59.5)));
    assert_eq!(v[0].get("note"), Some(&Json::Null));
    assert_eq!(
        v[1].get("note").unwrap().as_str(),
        Some("on the hour, \"quoted\"")
    );

    let r = get(&ts, sql, "jsonl");
    let lines: Vec<String> = r.text().lines().map(str::to_owned).collect();
    assert_eq!(lines.len(), 2);
    assert!(json::parse(&lines[1]).is_some());

    let r = get(&ts, sql, "csv");
    assert_eq!(
        r.text(),
        "time,host,usage,note\r\n\
         2026-01-01T00:59:00.000Z,b,59.5,\r\n\
         2026-01-01T01:00:00.000Z,b,60.5,\"on the hour, \"\"quoted\"\"\"\r\n"
    );

    let r = get(&ts, sql, "arrow");
    assert_eq!(
        r.header("Content-Type"),
        Some("application/vnd.apache.arrow.stream")
    );
    let (fields, batches) = read::stream(&r.body).unwrap();
    assert_eq!(
        fields,
        [
            ("time".into(), ArrowType::Timestamp(1000), false),
            ("host".into(), ArrowType::Utf8, true),
            ("usage".into(), ArrowType::Float64, true),
            ("note".into(), ArrowType::Utf8, true),
        ]
    );
    assert_eq!(batches.len(), 1);
    assert_eq!(
        batches[0][0],
        ArrowColumn::I64(vec![T0_MS + 59 * 60_000, T0_MS + HOUR_MS], vec![true, true])
    );
    assert_eq!(
        batches[0][2],
        ArrowColumn::F64(vec![59.5, 60.5], vec![true, true])
    );
    // The format by Accept header.
    let r = ts.req(
        "GET",
        &format!("/api/v1/sql?q={}", enc(sql)),
        &[("Accept", "text/csv")],
        b"",
    );
    assert!(r.text().starts_with("time,host"), "{}", r.text());
}

#[test]
fn aggregates_order_limit() {
    let ts = TestServer::new();
    load(&ts);
    let r = get(
        &ts,
        "SELECT time_bucket(INTERVAL '1 hour', time) AS hour, host, avg(usage) AS u, count(n) FROM cpu GROUP BY hour, host ORDER BY hour DESC",
        "json",
    );
    let v = rows(&r);
    assert_eq!(v.len(), 4);
    assert_eq!(
        v[0].get("hour").unwrap().as_str(),
        Some("2026-01-01T01:00:00.000Z")
    );
    assert_eq!(
        v[3].get("hour").unwrap().as_str(),
        Some("2026-01-01T00:00:00.000Z")
    );
    // Hour 0 of host a: mean of 0..59.
    let a0 = v
        .iter()
        .find(|r| {
            r.get("host").unwrap().as_str() == Some("a")
                && r.get("hour").unwrap().as_str() == Some("2026-01-01T00:00:00.000Z")
        })
        .unwrap();
    assert_eq!(a0.get("u"), Some(&Json::Num(29.5)));
    assert_eq!(a0.get("count(n)"), Some(&Json::Int(60)));
    // Overall, with LIMIT/OFFSET on raw rows.
    let v = rows(&get(&ts, "SELECT max(usage), min(n) FROM cpu", "json"));
    assert_eq!(v.len(), 1);
    assert_eq!(v[0].get("max(usage)"), Some(&Json::Num(119.5)));
    let v = rows(&get(
        &ts,
        "SELECT time, usage FROM cpu WHERE host = 'a' ORDER BY time DESC LIMIT 3 OFFSET 1",
        "json",
    ));
    let u: Vec<&Json> = v.iter().map(|r| r.get("usage").unwrap()).collect();
    assert_eq!(u, [&Json::Num(118.0), &Json::Num(117.0), &Json::Num(116.0)]);
    // Fill over a bounded range with an empty bucket.
    let v = rows(&get(
        &ts,
        "SELECT time_bucket('1h', time) AS t, count(usage) AS c FROM cpu WHERE time >= '2026-01-01T00:00:00Z' AND time < '2026-01-01T03:00:00Z' GROUP BY t FILL(null)",
        "json",
    ));
    assert_eq!(v.len(), 3);
    assert_eq!(v[2].get("c"), Some(&Json::Null));
    // Arrow with many rows: batches of at most 65,536 rows.
    let r = get(&ts, "SELECT * FROM cpu", "arrow");
    let (fields, batches) = read::stream(&r.body).unwrap();
    let names: Vec<&str> = fields.iter().map(|f| f.0.as_str()).collect();
    assert_eq!(names, ["time", "host", "region", "usage", "n", "note"]);
    assert_eq!(batches.iter().map(|b| b[0].len()).sum::<usize>(), 240);
}

#[test]
fn request_shapes_and_errors() {
    let ts = TestServer::new();
    load(&ts);
    // InfluxDB 3 style JSON body.
    let r = ts.req(
        "POST",
        "/api/v3/query_sql",
        &[("Content-Type", "application/json")],
        br#"{"db": "x", "q": "SELECT count(usage) AS c FROM cpu", "format": "jsonl"}"#,
    );
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.text(), "{\"c\":240}\n");
    // Plain-text body; form body.
    let r = ts.req(
        "POST",
        "/api/v1/sql?format=csv",
        &[("Content-Type", "text/plain")],
        b"SELECT count(usage) AS c FROM cpu",
    );
    assert_eq!(r.text(), "c\r\n240\r\n");
    let form = format!(
        "q={}&format=csv",
        enc("SELECT count(n) AS c FROM cpu WHERE host = 'a'")
    );
    let r = ts.req(
        "POST",
        "/api/v1/sql",
        &[("Content-Type", "application/x-www-form-urlencoded")],
        form.as_bytes(),
    );
    assert_eq!(r.text(), "c\r\n120\r\n");
    // Errors: 400 with a JSON message; the connection stays usable.
    let mut c = ts.client();
    for (sql, needle) in [
        ("SELECT * FROM nope", "no table"),
        (
            "SELECT usage FROM cpu WHERE usage > 1 OR usage < 0",
            "OR is supported",
        ),
        ("SELEKT 1", "expected"),
        ("SELECT sum(note) FROM cpu", "sum of the Str field"),
    ] {
        let r = c.send("GET", &format!("/api/v1/sql?q={}", enc(sql)), &[], b"");
        assert_eq!(r.status, 400, "{sql}");
        let e = json::parse(&r.text()).unwrap();
        let msg = e.get("error").unwrap().as_str().unwrap().to_owned();
        assert!(msg.contains(needle), "{sql}: {msg}");
    }
    let r = c.send("GET", "/api/v1/sql", &[], b"");
    assert_eq!(r.status, 400);
    let r = c.send(
        "GET",
        &format!("/api/v1/sql?q={}&format=xml", enc("SELECT * FROM cpu")),
        &[],
        b"",
    );
    assert_eq!(r.status, 400);
    let r = c.send("GET", "/metrics", &[], b"");
    assert!(
        r.text().contains("tritan_query_errors_total 6"),
        "{}",
        r.text()
    );
}

#[test]
fn peer_closed_detects_a_gone_client() {
    let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let client = std::net::TcpStream::connect(l.local_addr().unwrap()).unwrap();
    let (s, _) = l.accept().unwrap();
    let conn = Conn::new(s, 1 << 20, std::time::Duration::from_secs(5)).unwrap();
    assert!(!conn.peer_closed());
    drop(client);
    std::thread::sleep(std::time::Duration::from_millis(50));
    assert!(conn.peer_closed());
}

#[test]
fn bound_parameters_over_http() {
    let ts = TestServer::new();
    load(&ts);
    let sql = "SELECT count(usage) FROM cpu WHERE host = $host AND usage >= $1";
    let count = |r: &common::Resp| rows(r)[0].get("count(usage)").cloned();
    // InfluxDB 3 style: params in the JSON body (an object; digit names are positional).
    let body = format!(
        r#"{{"q": {}, "params": {{"host": "a", "1": 100}}}}"#,
        tritan_server::json_str(sql)
    );
    let r = ts.req(
        "POST",
        "/api/v3/query_sql",
        &[("Content-Type", "application/json")],
        body.as_bytes(),
    );
    assert_eq!(count(&r), Some(Json::Int(20)), "{}", r.text());
    // As a URL parameter, JSON text; an array is positional.
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/sql?q={}&params={}",
            enc("SELECT count(usage) FROM cpu WHERE host = $1 AND usage >= $2"),
            enc(r#"["b", 100.5]"#)
        ),
        &[],
        b"",
    );
    assert_eq!(count(&r), Some(Json::Int(20)), "{}", r.text()); // usage = m + 0.5 for b
    // A value is data, never SQL.
    let r = ts.req(
        "GET",
        &format!(
            "/api/v1/sql?q={}&params={}",
            enc("SELECT count(usage) FROM cpu WHERE host = $1"),
            enc(r#"["a' OR host = 'b"]"#)
        ),
        &[],
        b"",
    );
    assert_eq!(rows(&r).len(), 0, "no host has that name");
    // Errors: missing value, bad JSON, wrong value type.
    for (params, want) in [
        (r#"{}"#, "no value for parameter $1"),
        (r#"{"1": "#, "params is not valid JSON"),
        (r#"{"1": [1]}"#, "expected a string, number or boolean"),
    ] {
        let r = ts.req(
            "GET",
            &format!(
                "/api/v1/sql?q={}&params={}",
                enc("SELECT * FROM cpu WHERE host = $1"),
                enc(params)
            ),
            &[],
            b"",
        );
        assert_eq!(r.status, 400, "{params}");
        assert!(r.text().contains(want), "{params}: {}", r.text());
    }
}

#[test]
fn counter_increase_and_rate() {
    let ts = TestServer::new();
    load(&ts);
    // `n` counts minutes per host: 59 in the first hour, then 60 (the step into the second
    // hour counts there), summed over both hosts.
    let out = rows(&get(
        &ts,
        "SELECT time_bucket('1 hour', time) AS t, increase(n), rate(n) FROM cpu GROUP BY t",
        "json",
    ));
    let col = |i: usize, k: &str| out[i].get(k).and_then(Json::as_f64).unwrap();
    assert_eq!(out.len(), 2, "{out:?}");
    assert_eq!(
        (col(0, "increase(n)"), col(1, "increase(n)")),
        (118.0, 120.0)
    );
    assert!((col(1, "rate(n)") - 120.0 / 3600.0).abs() < 1e-12);
    // Without buckets, rate needs a bounded range.
    let r = get(&ts, "SELECT rate(n) FROM cpu", "json");
    assert_eq!(r.status, 400, "{}", r.text());
    assert!(r.text().contains("bounded"), "{}", r.text());
}
