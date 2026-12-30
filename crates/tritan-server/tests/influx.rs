//! The InfluxDB 1.x query API over InfluxQL.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

mod common;

use common::TestServer;
use tritan_server::http::percent_decode;

const T0_MS: i64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z

fn load(ts: &TestServer) {
    let mut body = String::new();
    // 3 hosts x 10 minutes at 1 minute; usage = minute + host index.
    for (h, host) in ["a", "b", "c"].iter().enumerate() {
        for m in 0..10 {
            let t = T0_MS + m * 60_000;
            body.push_str(&format!(
                "cpu,hostname={host},region=us usage={},n={m}i {t}\n",
                m + h as i64
            ));
        }
    }
    body.push_str(&format!("mem,hostname=a free=1i {T0_MS}\n"));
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

fn q(ts: &TestServer, query: &str, extra: &str) -> (u16, String) {
    let r = ts.req(
        "GET",
        &format!("/query?db=bench&q={}{extra}", enc(query)),
        &[],
        b"",
    );
    (r.status, r.text())
}

const RANGE: &str = "time >= '2026-01-01T00:00:00Z' AND time < '2026-01-01T00:10:00Z'";

#[test]
fn tsbs_style_group_by_time() {
    let ts = TestServer::new();
    load(&ts);
    // TSBS single-groupby: max per minute for some hosts, over a closed range.
    let (s, body) = q(
        &ts,
        &format!(
            "SELECT max(usage) FROM cpu WHERE (hostname = 'a' or hostname = 'b') AND {RANGE} GROUP BY time(5m)"
        ),
        "",
    );
    assert_eq!(s, 200, "{body}");
    assert_eq!(
        body,
        r#"{"results":[{"statement_id":0,"series":[{"name":"cpu","columns":["time","max"],"values":[["2026-01-01T00:00:00Z",5.0],["2026-01-01T00:05:00Z",10.0]]}]}]}"#
    );
    // Per host, epoch in ms.
    let (s, body) = q(
        &ts,
        &format!(
            "SELECT mean(usage) FROM cpu WHERE hostname =~ /^[ab]$/ AND {RANGE} GROUP BY time(5m), hostname"
        ),
        "&epoch=ms",
    );
    assert_eq!(s, 200, "{body}");
    let t5 = T0_MS + 300_000;
    assert_eq!(
        body,
        format!(
            r#"{{"results":[{{"statement_id":0,"series":[{{"name":"cpu","tags":{{"hostname":"a"}},"columns":["time","mean"],"values":[[{T0_MS},2.0],[{t5},7.0]]}},{{"name":"cpu","tags":{{"hostname":"b"}},"columns":["time","mean"],"values":[[{T0_MS},3.0],[{t5},8.0]]}}]}}]}}"#
        )
    );
}

#[test]
fn fill_defaults_to_null_and_whole_range_aggregates() {
    let ts = TestServer::new();
    load(&ts);
    // A range wider than the data: empty buckets are null.
    let (s, body) = q(
        &ts,
        "SELECT count(usage) FROM cpu WHERE hostname = 'a' AND time >= '2026-01-01T00:00:00Z' AND time < '2026-01-01T00:20:00Z' GROUP BY time(10m)",
        "",
    );
    assert_eq!(s, 200, "{body}");
    assert!(body.contains(r#"["2026-01-01T00:10:00Z",null]"#), "{body}");
    // No GROUP BY time: time is the range start.
    let (s, body) = q(&ts, &format!("SELECT sum(n) FROM cpu WHERE {RANGE}"), "");
    assert_eq!(s, 200, "{body}");
    assert!(body.contains(r#"[["2026-01-01T00:00:00Z",135]]"#), "{body}");
}

#[test]
fn raw_selects_limit_and_order() {
    let ts = TestServer::new();
    load(&ts);
    let (s, body) = q(
        &ts,
        &format!(
            "SELECT usage FROM cpu WHERE hostname = 'c' AND {RANGE} ORDER BY time DESC LIMIT 2"
        ),
        "&epoch=s",
    );
    assert_eq!(s, 200, "{body}");
    let t9 = T0_MS / 1000 + 540;
    let t8 = t9 - 60;
    assert!(
        body.contains(&format!(r#""values":[[{t9},11.0],[{t8},10.0]]"#)),
        "{body}"
    );
}

#[test]
fn field_filters() {
    let ts = TestServer::new();
    load(&ts);
    // TSBS high-cpu: rows above a threshold (usage = minute + host index: minutes 8..9 on
    // host a, 7..9 on b, 6..9 on c).
    let (s, body) = q(
        &ts,
        &format!("SELECT usage FROM cpu WHERE usage > 7.5 AND {RANGE}"),
        "&epoch=s",
    );
    assert_eq!(s, 200, "{body}");
    assert!(!body.contains(r#""tags""#), "{body}");
    assert_eq!(body.matches("],[").count() + 1, 2 + 3 + 4, "{body}");
    // An aggregate over filtered rows: count of usage >= 9 per host (1, 2, 3).
    let (s, body) = q(
        &ts,
        &format!(
            "SELECT count(usage) FROM cpu WHERE usage >= 9 AND n != 0 AND {RANGE} GROUP BY hostname"
        ),
        "",
    );
    assert_eq!(s, 200, "{body}");
    for (h, n) in [("a", 1), ("b", 2), ("c", 3)] {
        assert!(body.contains(&format!(r#""tags":{{"hostname":"{h}"}},"columns":["time","count"],"values":[["2026-01-01T00:00:00Z",{n}]]"#)), "{body}");
    }
}

#[test]
fn show_statements_and_errors() {
    let ts = TestServer::new();
    load(&ts);
    let (s, body) = q(
        &ts,
        "SHOW MEASUREMENTS; SHOW TAG VALUES FROM cpu WITH KEY = hostname; SHOW FIELD KEYS FROM cpu",
        "",
    );
    assert_eq!(s, 200, "{body}");
    assert!(body.contains(r#"{"statement_id":0,"series":[{"name":"measurements","columns":["name"],"values":[["cpu"],["mem"]]}]}"#), "{body}");
    assert!(body.contains(r#""columns":["key","value"],"values":[["hostname","a"],["hostname","b"],["hostname","c"]]"#), "{body}");
    assert!(
        body.contains(r#"["usage","float"]"#) && body.contains(r#"["n","integer"]"#),
        "{body}"
    );
    let (_, body) = q(&ts, "SHOW DATABASES", "");
    assert!(body.contains(r#"[["bench"]]"#), "{body}");
    // A bad statement fails alone; the others still answer.
    let (s, body) = q(&ts, "SELECT nope( FROM cpu; SHOW TAG KEYS FROM mem", "");
    assert_eq!(s, 200, "{body}");
    assert!(body.contains(r#"{"statement_id":0,"error":"#), "{body}");
    assert!(body.contains(r#"{"statement_id":1,"series":[{"name":"mem","columns":["tagKey"],"values":[["hostname"]]}]}"#), "{body}");
    let (s, _) = q(&ts, "SHOW DATABASES", "&epoch=weeks");
    assert_eq!(s, 400);
    let r = ts.req("GET", "/query", &[], b"");
    assert_eq!(r.status, 400);
    // InfluxDB 3's endpoint: one SELECT, SQL formats.
    let r = ts.req(
        "GET",
        &format!(
            "/api/v3/query_influxql?format=csv&q={}",
            enc(&format!("SELECT max(usage) FROM cpu WHERE {RANGE}"))
        ),
        &[],
        b"",
    );
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(r.text(), "time,max\r\n2026-01-01T00:00:00.000Z,11.0\r\n");
}

#[test]
fn bound_parameters() {
    // InfluxDB 1.x: `params` is a JSON object of `$name` values, for every statement.
    let ts = TestServer::new();
    load(&ts);
    let q = format!(
        "SELECT count(usage) FROM cpu WHERE hostname = $h AND {RANGE}; SELECT max(n) FROM cpu WHERE hostname = $h AND {RANGE}"
    );
    let (s, body) = self::q(&ts, &q, &format!("&params={}", enc(r#"{"h":"b"}"#)));
    assert_eq!(s, 200, "{body}");
    assert!(
        body.contains(r#""values":[["2026-01-01T00:00:00Z",10]]"#),
        "{body}"
    );
    assert!(
        body.contains(r#""values":[["2026-01-01T00:00:00Z",9]]"#),
        "{body}"
    );
    let (s, body) = self::q(&ts, &q, &format!("&params={}", enc("not json")));
    assert_eq!(s, 400, "{body}");
}
