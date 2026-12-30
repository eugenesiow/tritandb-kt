//! Day-close compaction in the server: on request and in the background.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

mod common;

use common::TestServer;
use std::time::{Duration, Instant};
use tritan::{CompactionMode, Options, SyncMode};
use tritan_server::Config;

const T0_MS: i64 = 1_767_225_600_000; // 2026-01-01T00:00:00Z, long closed by the clock

fn manual(interval: Option<Duration>, quiet: Duration) -> TestServer {
    let opts = Options {
        sync: SyncMode::Never,
        block_rows: 64,
        compaction: CompactionMode::Manual,
        compaction_quiet: quiet,
        ..Options::default()
    };
    TestServer::start_with(
        opts,
        Config {
            compaction_interval: interval,
            ..Config::default()
        },
    )
}

/// 2026-01-01 in many small blocks: rounds of rows across the day, each checkpointed.
fn load_fragmented(ts: &TestServer) {
    for round in 0..6i64 {
        let mut body = String::new();
        for m in (round..1440).step_by(6) {
            let t = T0_MS + m * 60_000;
            body.push_str(&format!("cpu,host=a usage={m} {t}\n"));
        }
        let r = ts.req("POST", "/write?precision=ms", &[], body.as_bytes());
        assert_eq!(r.status, 204, "{}", r.text());
        ts.db.checkpoint().unwrap();
    }
}

fn count(ts: &TestServer) -> String {
    let r = ts.req(
        "GET",
        "/api/v1/sql?q=SELECT%20count(usage)%20FROM%20cpu&format=csv",
        &[],
        b"",
    );
    assert_eq!(r.status, 200, "{}", r.text());
    r.text()
}

#[test]
fn admin_endpoint_compacts_on_request() {
    // The day was just written: an explicit request does not wait for it to turn quiet.
    let ts = manual(None, Duration::from_secs(3600));
    load_fragmented(&ts);
    let before = count(&ts);
    assert!(before.contains("1440"), "{before}");
    assert_eq!(
        ts.db.stats().unwrap().compactions,
        0,
        "nothing compacts by itself"
    );

    let r = ts.req("POST", "/api/v1/admin/compact", &[], b"");
    assert_eq!(r.status, 200, "{}", r.text());
    assert_eq!(
        r.text(),
        r#"{"status":"success","data":{"days":["2026-01-01"]}}"#
    );
    assert_eq!(count(&ts), before);
    let metrics = ts.req("GET", "/metrics", &[], b"").text();
    assert!(
        metrics.contains("\ntritan_compactions_total 1\n"),
        "{metrics}"
    );
    assert!(metrics.contains("\ntritan_compaction_failures_total 0\n"));

    // Nothing left: neither due nor, forced, with more blocks than the rows need.
    let r = ts.req("POST", "/api/v1/admin/compact", &[], b"");
    assert_eq!(r.text(), r#"{"status":"success","data":{"days":[]}}"#);
    let r = ts.req(
        "POST",
        "/api/v1/admin/compact?start=2026-01-01T00:00:00Z&end=1767312000",
        &[],
        b"",
    );
    assert_eq!(r.text(), r#"{"status":"success","data":{"days":[]}}"#);

    assert_eq!(ts.req("GET", "/api/v1/admin/compact", &[], b"").status, 405);
    assert_eq!(
        ts.req("POST", "/api/v1/admin/compact?start=x&end=1", &[], b"")
            .status,
        400
    );
    assert_eq!(
        ts.req("POST", "/api/v1/admin/compact?start=1", &[], b"")
            .status,
        400
    );
}

#[test]
fn background_compaction_waits_for_quiet() {
    // A long interval: the checkpoints find the day not yet quiet, so only the wake-up for
    // the end of its quiet period can compact it.
    let ts = manual(Some(Duration::from_secs(3600)), Duration::from_secs(1));
    let loaded = Instant::now();
    load_fragmented(&ts);
    let deadline = Instant::now() + Duration::from_secs(10);
    while ts.db.stats().unwrap().compactions == 0 {
        assert!(Instant::now() < deadline, "the compactor never ran");
        // Writes to another day keep flowing meanwhile.
        let r = ts.req(
            "POST",
            "/write?precision=ms",
            &[],
            format!("cpu,host=b usage=1 {}\n", T0_MS + 86_400_000 * 300).as_bytes(),
        );
        assert_eq!(r.status, 204);
        std::thread::sleep(Duration::from_millis(50));
    }
    assert!(
        loaded.elapsed() >= Duration::from_secs(1),
        "compacted before the quiet period"
    );
    assert_eq!(
        ts.db.stats().unwrap().compactions,
        1,
        "compacted once, not per checkpoint"
    );
    assert!(count(&ts).contains("1441"));
}
