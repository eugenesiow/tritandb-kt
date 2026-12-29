//! Line-protocol ingest over HTTP: the three InfluxDB write APIs, schema on write, atomicity,
//! request framing and back-pressure.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

mod common;

use common::{TestServer, gzip};
use tritan::{Agg, ColumnType, GroupBy, Query, Value};
use tritan_server::Config;

fn count(ts: &TestServer, table: &str, field: &str) -> i64 {
    let q = Query::table(table)
        .aggregate([Agg::count(field)])
        .group_by(GroupBy::All);
    match ts.db.query(&q) {
        Ok(rows) => match rows.collect().first() {
            Some(b) => match b.column(&format!("count({field})")).unwrap().get(0) {
                Some(Value::I64(n)) => n,
                _ => 0,
            },
            None => 0,
        },
        Err(_) => 0,
    }
}

#[test]
fn three_write_apis_and_precisions() {
    let ts = TestServer::new();
    let r = ts.req(
        "POST",
        "/write?db=x",
        &[],
        b"cpu,host=a usage=1.5 1700000000000000000\n",
    );
    assert_eq!(r.status, 204, "{}", r.text());
    let r = ts.req(
        "POST",
        "/api/v2/write?bucket=x&precision=s",
        &[],
        b"cpu,host=a usage=2.5 1700000001",
    );
    assert_eq!(r.status, 204, "{}", r.text());
    // v3 defaults to auto precision: 1700000002000 is milliseconds by magnitude.
    let r = ts.req(
        "POST",
        "/api/v3/write_lp?db=x",
        &[],
        b"cpu,host=a usage=3.5 1700000002000",
    );
    assert_eq!(r.status, 204, "{}", r.text());
    let r = ts.req(
        "POST",
        "/write?precision=m",
        &[],
        b"cpu,host=a usage=4.5 28333334",
    );
    assert_eq!(r.status, 204, "{}", r.text());
    let rows = ts.db.query(&Query::table("cpu")).unwrap().collect();
    assert_eq!(
        rows[0].ts,
        [
            1_700_000_000_000,
            1_700_000_001_000,
            1_700_000_002_000,
            28_333_334 * 60_000
        ]
    );
    assert_eq!(rows[0].tags, [("host".into(), "a".into())]);
    let r = ts.req("POST", "/write?precision=fortnight", &[], b"cpu usage=1 1");
    assert_eq!(r.status, 400);
    assert!(r.text().contains("precision"), "{}", r.text());
    // No timestamp: the server's clock.
    let r = ts.req("POST", "/api/v2/write", &[], b"now v=1");
    assert_eq!(r.status, 204);
    assert_eq!(count(&ts, "now", "v"), 1);
}

#[test]
fn schema_on_write() {
    let ts = TestServer::new();
    let body = b"m,h=a f=1.5,i=2i,u=3u,b=true,s=\"x\" 1000000\nm,h=b f=2 2000000\n";
    assert_eq!(ts.req("POST", "/write", &[], body).status, 204);
    let def = ts.db.table("m").unwrap().unwrap();
    let types: Vec<(&str, ColumnType)> = def
        .fields
        .iter()
        .map(|f| (f.name.as_str(), f.column_type))
        .collect();
    assert_eq!(
        types,
        [
            ("f", ColumnType::F64),
            ("i", ColumnType::I64),
            ("u", ColumnType::I64),
            ("b", ColumnType::Bool),
            ("s", ColumnType::Str),
        ]
    );
    // A new field later; older points read it as null.
    assert_eq!(
        ts.req("POST", "/write", &[], b"m,h=a g=9 3000000\n").status,
        204
    );
    assert_eq!(ts.db.table("m").unwrap().unwrap().fields.len(), 6);
    assert_eq!(count(&ts, "m", "g"), 1);
    assert_eq!(count(&ts, "m", "f"), 2);
}

fn sum(ts: &TestServer, table: &str, field: &str) -> f64 {
    let q = Query::table(table)
        .aggregate([Agg::sum(field)])
        .group_by(GroupBy::All);
    let b = ts.db.query(&q).unwrap().collect();
    match b[0].column(&format!("sum({field})")).unwrap().get(0) {
        Some(Value::F64(x)) => x,
        other => panic!("{other:?}"),
    }
}

#[test]
fn several_tables_in_one_request() {
    let ts = TestServer::new();
    // The same field names sit at different positions in each table, and table x gains a
    // field part-way through the request.
    let body = b"x a=1,b=10 1000000
y b=100,a=1000 1000000
x b=20,a=2,c=5 2000000
y a=3000 2000000
x,t=q b=30 3000000
";
    let r = ts.req("POST", "/write", &[], body);
    assert_eq!(r.status, 204, "{}", r.text());
    assert_eq!(sum(&ts, "x", "a"), 3.0);
    assert_eq!(sum(&ts, "x", "b"), 60.0);
    assert_eq!(sum(&ts, "x", "c"), 5.0);
    assert_eq!(sum(&ts, "y", "a"), 4000.0);
    assert_eq!(sum(&ts, "y", "b"), 100.0);
}

#[test]
fn requests_are_atomic() {
    let ts = TestServer::new();
    assert_eq!(ts.req("POST", "/write", &[], b"m v=1 1000000").status, 204);
    // A type conflict on the last line refuses the whole request.
    let r = ts.req(
        "POST",
        "/api/v2/write",
        &[],
        b"m v=2 2000000\nm v=3i 3000000\n",
    );
    assert_eq!(r.status, 400);
    assert!(r.text().contains("conflict"), "{}", r.text());
    assert!(r.text().contains(r#""code":"invalid""#), "{}", r.text());
    // A conflict inside one request (the field is new).
    let r = ts.req("POST", "/write", &[], b"n w=2 2000000\nn w=\"s\" 3000000\n");
    assert_eq!(r.status, 400);
    assert!(ts.db.table("n").unwrap().is_none(), "nothing created");
    // A parse error names the line.
    let r = ts.req("POST", "/write", &[], b"m v=2 2000000\nm v=oops 3000000\n");
    assert_eq!(r.status, 400);
    assert!(r.text().contains("line 2"), "{}", r.text());
    // Unsigned past i64.
    let r = ts.req(
        "POST",
        "/write",
        &[],
        b"m big=18446744073709551615u 4000000\n",
    );
    assert_eq!(r.status, 400);
    assert_eq!(count(&ts, "m", "v"), 1);
}

#[test]
fn framing_gzip_chunked_expect_keepalive() {
    let ts = TestServer::new();
    let mut lines = String::new();
    for i in 0..1000 {
        lines.push_str(&format!("g,h=a v={i} {}\n", 1_000_000 * (i + 1)));
    }
    let mut c = ts.client();
    let r = c.send(
        "POST",
        "/write",
        &[("Content-Encoding", "gzip")],
        &gzip(lines.as_bytes()),
    );
    assert_eq!(r.status, 204, "{}", r.text());
    // Same connection: chunked body.
    let r = c.send(
        "POST",
        "/write",
        &[("Transfer-Encoding", "chunked")],
        b"c v=1 1000000\nc v=2 2000000\n",
    );
    assert_eq!(r.status, 204, "{}", r.text());
    // Same connection: Expect: 100-continue.
    let r = c.send(
        "POST",
        "/write",
        &[("Expect", "100-continue")],
        b"e v=1 1000000\n",
    );
    assert_eq!(r.status, 204, "{}", r.text());
    assert_eq!(count(&ts, "g", "v"), 1000);
    assert_eq!(count(&ts, "c", "v"), 2);
    assert_eq!(count(&ts, "e", "v"), 1);
    // A corrupt gzip body (bad CRC).
    let mut z = gzip(b"x v=1 1\n");
    let n = z.len();
    z[n - 8] ^= 1;
    let r = ts.req("POST", "/write", &[("Content-Encoding", "gzip")], &z);
    assert_eq!(r.status, 400);
    let r = ts.req("POST", "/write", &[("Content-Encoding", "br")], b"x");
    assert_eq!(r.status, 415);
}

#[test]
fn limits_and_errors() {
    let ts = TestServer::start(Config {
        max_body: 1000,
        ..Config::default()
    });
    let r = ts.req("POST", "/write", &[], &vec![b'x'; 2000]);
    assert_eq!(r.status, 413);
    // A gzip body that inflates past the limit.
    let r = ts.req(
        "POST",
        "/write",
        &[("Content-Encoding", "gzip")],
        &gzip(&vec![b'#'; 5000]),
    );
    assert_eq!(r.status, 413);
    assert_eq!(ts.req("GET", "/write", &[], b"").status, 405);
    assert_eq!(ts.req("GET", "/nope", &[], b"").status, 404);
    let r = ts.req("GET", "/ping", &[], b"");
    assert_eq!(r.status, 204);
    assert!(r.header("X-Influxdb-Version").is_some());
    assert_eq!(ts.req("GET", "/health", &[], b"").status, 200);
    // A malformed request line.
    let mut c = ts.client();
    use std::io::Write;
    c.w.write_all(b"NONSENSE\r\n\r\n").unwrap();
    assert_eq!(c.read_response().status, 400);
}

#[test]
fn metrics() {
    let ts = TestServer::new();
    assert_eq!(
        ts.req("POST", "/write", &[], b"m v=1 1000000\nm v=2 2000000")
            .status,
        204
    );
    let r = ts.req("GET", "/metrics", &[], b"");
    assert_eq!(r.status, 200);
    let t = r.text();
    assert!(t.contains("tritan_ingest_points_total 2\n"), "{t}");
    assert!(t.contains("tritan_series 1\n"), "{t}");
    assert!(
        t.contains("# TYPE tritan_ingest_points_total counter"),
        "{t}"
    );
}

#[test]
fn back_pressure_never_loses_an_acknowledged_point() {
    let ts = TestServer::start(Config {
        queue: 1,
        ..Config::default()
    });
    let addr = ts.addr;
    let threads: Vec<_> = (0..16u64)
        .map(|t| {
            std::thread::spawn(move || {
                let mut c = common::Client::connect(addr);
                let (mut ok, mut busy) = (0u64, 0u64);
                for i in 0..40u64 {
                    let mut body = String::new();
                    for j in 0..50u64 {
                        let ts = 1_000_000 * (1 + t * 100_000 + i * 100 + j);
                        body.push_str(&format!("bp,t={t} v={j} {ts}\n"));
                    }
                    let r = c.send("POST", "/write", &[], body.as_bytes());
                    match r.status {
                        204 => ok += 1,
                        429 => {
                            assert_eq!(r.header("Retry-After"), Some("1"));
                            busy += 1
                        }
                        s => panic!("status {s}: {}", r.text()),
                    }
                }
                (ok, busy)
            })
        })
        .collect();
    let (mut ok, mut busy) = (0, 0);
    for t in threads {
        let (o, b) = t.join().unwrap();
        ok += o;
        busy += b;
    }
    assert_eq!(ok + busy, 16 * 40);
    assert_eq!(
        count(&ts, "bp", "v") as u64,
        ok * 50,
        "429 = not written; 204 = written"
    );
    eprintln!("back-pressure: {ok} accepted, {busy} refused with 429");
}
