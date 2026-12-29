//! The embedded API: writing, querying, concurrency and lifecycle.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tritan::{Agg, ColumnType, Db, Error, Fill, GroupBy, Options, Query, SyncMode, Value, Window};
use tritan_sim::{SimClock, SimIo};

const T0: i64 = 20_815 * 86_400_000;

fn sim_db() -> Db<SimIo, SimClock> {
    Db::open_with(SimIo::new(1), SimClock::new(T0), "db", Options::default()).unwrap()
}

#[test]
fn handles_are_send_and_sync() {
    fn check<T: Send + Sync + Clone>() {}
    check::<Db>();
    check::<Db<SimIo, SimClock>>();
}

#[test]
fn write_then_query() {
    let db = sim_db();
    db.create_table(
        "weather",
        &[("temp", ColumnType::F64), ("wind", ColumnType::F64)],
    )
    .unwrap();
    let mut w = db.writer();
    for i in 0..120 {
        let station = if i % 2 == 0 { "KLAS" } else { "KSFO" };
        // A missing trailing value is null.
        let vals: Vec<Value> = if i % 10 == 0 {
            vec![Value::F64(i as f64)]
        } else {
            vec![Value::F64(i as f64), Value::F64(1.0)]
        };
        w.append("weather", &[("station", station)], T0 + i * 60_000, &vals)
            .unwrap();
    }
    assert_eq!(w.len(), 120);
    w.commit().unwrap();
    assert!(w.is_empty());

    // Hourly averages for one station.
    let q = Query::table("weather")
        .filter_tag("station", "KLAS")
        .time(T0..T0 + 2 * 3_600_000)
        .bucket(
            Duration::from_secs(3600),
            [Agg::avg("temp"), Agg::count("wind")],
        );
    let out = db.query(&q).unwrap().collect();
    assert_eq!(out.len(), 1);
    assert_eq!(out[0].tags, vec![("station".to_owned(), "KLAS".to_owned())]);
    assert_eq!(out[0].ts, vec![T0, T0 + 3_600_000]);
    assert_eq!(
        out[0].column("avg(temp)").unwrap().get(0),
        Some(Value::F64(29.0))
    );
    assert_eq!(
        out[0].column("count(wind)").unwrap().get(0),
        Some(Value::I64(24))
    );

    // Overall, grouped by nothing; and the latest point per series.
    let all = db
        .query(
            &Query::table("weather")
                .aggregate([Agg::max("temp")])
                .group_by(GroupBy::All),
        )
        .unwrap()
        .collect();
    assert_eq!(
        all[0].column("max(temp)").unwrap().get(0),
        Some(Value::F64(119.0))
    );
    let latest = db
        .query(&Query::latest("weather", ["temp".to_owned()]))
        .unwrap()
        .collect();
    assert_eq!(latest.len(), 2);
    assert_eq!(
        latest[1].column("last(temp)").unwrap().get(0),
        Some(Value::F64(119.0))
    );

    // Rewrites merge (last write wins), through a checkpoint.
    db.checkpoint().unwrap();
    w.append(
        "weather",
        &[("station", "KLAS")],
        T0,
        &[None, Some(Value::F64(9.0))],
    )
    .unwrap();
    w.commit().unwrap();
    let raw = db
        .query(
            &Query::table("weather")
                .filter_tag("station", "KLAS")
                .time(T0..=T0),
        )
        .unwrap()
        .collect();
    assert_eq!(raw[0].column("temp").unwrap().get(0), Some(Value::F64(0.0)));
    assert_eq!(raw[0].column("wind").unwrap().get(0), Some(Value::F64(9.0)));

    // Raw with a moving average, and filled buckets.
    let sma = db
        .query(
            &Query::table("weather")
                .filter_tag("station", "KSFO")
                .time(T0..T0 + 600_000)
                .fields(["temp"])
                .window(Window::Sma {
                    field: "temp".into(),
                    window: Duration::from_secs(240),
                }),
        )
        .unwrap()
        .collect();
    assert_eq!(sma[0].names, vec!["temp", "sma(temp)"]);
    assert_eq!(
        sma[0].column("sma(temp)").unwrap().get(0),
        Some(Value::F64(1.0))
    );
    let filled = db
        .query(
            &Query::table("weather")
                .filter_tag("station", "KSFO")
                .time(T0 - 3_600_000..T0 + 3 * 3_600_000)
                .bucket(Duration::from_secs(3600), [Agg::count("temp")])
                .fill(Fill::Null),
        )
        .unwrap()
        .collect();
    assert_eq!(filled[0].len(), 4);
    assert_eq!(filled[0].column("count(temp)").unwrap().get(0), None);

    // Errors.
    assert!(matches!(
        db.query(&Query::table("nope")),
        Err(Error::Invalid(_))
    ));
    let bad = Query::table("weather").aggregate([Agg::sum("missing")]);
    assert!(matches!(db.query(&bad), Err(Error::Invalid(_))));
}

#[test]
fn close_ends_every_handle() {
    let db = sim_db();
    let other = db.clone();
    db.create_table("t", &[("v", ColumnType::I64)]).unwrap();
    db.close().unwrap();
    assert!(matches!(
        other.query(&Query::table("t")),
        Err(Error::Invalid(_))
    ));
    assert!(other.close().is_ok(), "closing twice is a no-op");
}

/// Readers run while a writer commits batches of 50 points: every query sees whole batches.
#[test]
fn concurrent_readers_see_whole_batches() {
    let dir = std::env::temp_dir().join(format!("tritan-api-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let opts = Options {
        sync: SyncMode::Never,
        block_rows: 64,
        ..Options::default()
    };
    let db = Db::open(&dir, opts).unwrap();
    db.create_table("m", &[("v", ColumnType::I64)]).unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let readers: Vec<_> = (0..4)
        .map(|_| {
            let (db, done) = (db.clone(), Arc::clone(&done));
            std::thread::spawn(move || {
                let q = Query::table("m")
                    .aggregate([Agg::count("v")])
                    .group_by(GroupBy::All);
                let (mut last, mut seen) = (0, 0);
                while !done.load(Ordering::Relaxed) {
                    let out = db.query(&q).unwrap().collect();
                    let n = match out.first().and_then(|b| b.column("count(v)")?.get(0)) {
                        Some(Value::I64(n)) => n,
                        _ => 0,
                    };
                    assert_eq!(n % 50, 0, "a query saw part of a batch");
                    assert!(n >= last, "counts never go back");
                    (last, seen) = (n, seen + 1);
                }
                seen
            })
        })
        .collect();
    let mut w = db.writer();
    for b in 0..200i64 {
        for i in 0..50 {
            let host = format!("h{}", i % 5);
            w.append("m", &[("host", &host)], T0 + b * 50 + i, &[Value::I64(i)])
                .unwrap();
        }
        w.commit().unwrap();
        if b % 50 == 49 {
            db.checkpoint().unwrap();
        }
    }
    done.store(true, Ordering::Relaxed);
    let seen: u32 = readers.into_iter().map(|r| r.join().unwrap()).sum();
    assert!(seen > 0);
    db.close().unwrap();
    let db = Db::open(&dir, opts).unwrap();
    let out = db
        .query(
            &Query::table("m")
                .aggregate([Agg::count("v")])
                .group_by(GroupBy::All),
        )
        .unwrap()
        .collect();
    assert_eq!(
        out[0].column("count(v)").unwrap().get(0),
        Some(Value::I64(10_000))
    );
    db.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}
