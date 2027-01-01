//! Databases written by earlier releases still open and answer correctly.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::path::Path;
use std::time::Duration;
use tritan::{Agg, Db, GroupBy, Options, Query, Value};

const DAY: i64 = 1_796_083_200_000; // 2026-12-01T00:00:00Z, ms

fn copy(from: &Path, to: &Path) {
    std::fs::create_dir_all(to).unwrap();
    for e in std::fs::read_dir(from).unwrap() {
        let e = e.unwrap();
        let p = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            copy(&e.path(), &p);
        } else {
            std::fs::copy(e.path(), p).unwrap();
        }
    }
}

/// `tests/fixtures/db-0.2.5` was written by tritan 0.2.5 (block format 1, whose summaries
/// have no increase): per host, 720 points 10 s apart from `DAY`. Hosts `a` and `b` carry
/// counters that restart at point 400; host `d` is a delta series adding 2 per point.
fn open_0_2_5() -> Db {
    let dir = std::env::temp_dir().join(format!("tritan-compat-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    copy(
        &Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/db-0.2.5"),
        &dir,
    );
    Db::open(&dir, Options::default()).unwrap()
}

fn by_host(db: &Db, q: &Query, col: &str) -> Vec<(String, Vec<Option<Value>>)> {
    let mut out: Vec<(String, Vec<Option<Value>>)> = db
        .query(q)
        .unwrap()
        .collect()
        .into_iter()
        .map(|b| {
            let host = b.tags.iter().find(|(k, _)| k == "host").unwrap().1.clone();
            let c = b.column(col).unwrap();
            (host, (0..b.len()).map(|i| c.get(i)).collect())
        })
        .collect();
    out.sort_by(|a, b| a.0.cmp(&b.0));
    out
}

#[test]
fn version_1_blocks_answer_increase_by_decoding() {
    let db = open_0_2_5();
    let f = |x: f64| Some(Value::F64(x));
    // The whole day in one bucket: every block lies inside it.
    let q = Query::table("c")
        .time(DAY..DAY + 86_400_000)
        .aggregate([
            Agg::count("v"),
            Agg::increase("v"),
            Agg::increase("n"),
            Agg::rate("v"),
        ])
        .group_by(GroupBy::Series);
    assert_eq!(
        by_host(&db, &q, "count(v)"),
        [
            ("a".into(), vec![Some(Value::I64(720))]),
            ("b".into(), vec![Some(Value::I64(720))]),
            ("d".into(), vec![Some(Value::I64(720))]),
        ]
    );
    // a: 0.5 per point to 199.5, restart from 0, to 159.5; b: 1 per point; d: 2 × 720.
    assert_eq!(
        by_host(&db, &q, "increase(v)"),
        [
            ("a".into(), vec![f(359.0)]),
            ("b".into(), vec![f(718.0)]),
            ("d".into(), vec![f(1440.0)])
        ]
    );
    assert_eq!(by_host(&db, &q, "increase(n)")[0].1, [f(2154.0)]);
    assert_eq!(by_host(&db, &q, "rate(v)")[1].1, [f(718.0 / 86_400.0)]);
    // Hourly: the step from the first hour's last value into the second counts there.
    let q = Query::table("c")
        .filter_tag("host", "b")
        .time(DAY..DAY + 7_200_000)
        .bucket(Duration::from_secs(3600), [Agg::increase("v")])
        .group_by(GroupBy::Series);
    assert_eq!(by_host(&db, &q, "increase(v)")[0].1, [f(359.0), f(359.0)]);
    db.close().unwrap();
}
