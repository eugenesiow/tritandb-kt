//! The embedded API: writing, querying, concurrency and lifecycle.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tritan::{
    Agg, Buckets, ColumnSlice, ColumnType, Db, Error, FieldColumn, Fill, GroupBy, Histogram,
    Options, Query, SyncMode, Value, Window,
};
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

#[test]
fn fields_added_later_read_as_null() {
    let db = sim_db();
    db.create_table("m", &[("a", ColumnType::F64)]).unwrap();
    let mut w = db.writer();
    for i in 0..3600 {
        w.append("m", &[("h", "x")], T0 + i * 1000, &[Value::F64(1.0)])
            .unwrap();
    }
    w.commit().unwrap();
    db.checkpoint().unwrap(); // one sealed hour block without `b`
    db.add_fields("m", &[("b", ColumnType::I64)]).unwrap();
    // The same writer: its cached arity is stale, so it may send old- or new-arity rows.
    let hour = T0 + 3_600_000;
    w.append("m", &[("h", "x")], hour, &[Value::F64(2.0)])
        .unwrap();
    w.append(
        "m",
        &[("h", "x")],
        hour + 1000,
        &[Value::F64(3.0), Value::I64(7)],
    )
    .unwrap();
    w.commit().unwrap();
    assert_eq!(db.tables().unwrap()[0].fields.len(), 2);
    let series = db.series_list("m", &[]).unwrap();
    assert_eq!(series, [(0, vec![("h".into(), "x".into())])]);

    let q = Query::table("m").bucket(
        Duration::from_secs(3600),
        [Agg::count("b"), Agg::sum("b"), Agg::count("a")],
    );
    let out = db.query(&q).unwrap().collect();
    let col = |n: &str| out[0].column(n).unwrap().clone();
    assert_eq!(out[0].ts, [T0, hour]);
    assert_eq!(col("count(b)").get(0), Some(Value::I64(0)));
    assert_eq!(col("sum(b)").get(0), None);
    assert_eq!(col("count(b)").get(1), Some(Value::I64(1)));
    assert_eq!(col("sum(b)").get(1), Some(Value::I64(7)));
    assert_eq!(col("count(a)").get(1), Some(Value::I64(2)));
    let raw = db
        .query(&Query::table("m").fields(["b"]).time(hour - 1000..))
        .unwrap();
    let raw = raw.collect();
    let b = raw[0].column("b").unwrap();
    assert_eq!(
        (b.get(0), b.get(1), b.get(2)),
        (None, None, Some(Value::I64(7)))
    );
}

#[test]
fn manual_compaction_runs_beside_writes() {
    const DAY: i64 = 86_400_000;
    let opts = Options {
        block_rows: 64,
        compaction: tritan::CompactionMode::Manual,
        compaction_quiet: Duration::ZERO,
        ..Options::default()
    };
    let db = Db::open_with(SimIo::new(7), SimClock::new(T0 + 3 * DAY), "db", opts).unwrap();
    db.create_table("m", &[("v", ColumnType::I64)]).unwrap();
    // Day 0 in many small, overlapping blocks: each round rewrites every 10th minute.
    let mut want = std::collections::BTreeMap::new();
    for round in 0..8i64 {
        let mut w = db.writer();
        for m in (round % 2..1440).step_by(10) {
            let (ts, v) = (T0 + m * 60_000, round * 10_000 + m);
            w.append("m", &[("host", "a")], ts, &[Value::I64(v)])
                .unwrap();
            want.insert(ts, v);
        }
        w.commit().unwrap();
        db.checkpoint().unwrap();
    }
    assert_eq!(
        db.stats().unwrap().compactions,
        0,
        "checkpoints do not compact"
    );
    // Compact on another thread while late writes keep rewriting day 0.
    let bg = {
        let db = db.clone();
        std::thread::spawn(move || {
            let mut days = Vec::new();
            while let Some(d) = db.compact_next(tritan::Compaction::Due).unwrap() {
                days.push(d);
            }
            days
        })
    };
    for round in 8..12i64 {
        let mut w = db.writer();
        for m in (0..1440).step_by(97) {
            let (ts, v) = (T0 + m * 60_000, round * 10_000 + m);
            w.append("m", &[("host", "a")], ts, &[Value::I64(v)])
                .unwrap();
            want.insert(ts, v);
        }
        w.commit().unwrap();
        if round % 2 == 1 {
            db.checkpoint().unwrap();
        }
    }
    // Late rounds may fragment the day again while it compacts: then it compacts again.
    let days = bg.join().unwrap();
    assert!(!days.is_empty() && days.iter().all(|&d| d == (T0 / DAY) as i32));
    assert_eq!(db.stats().unwrap().compactions, days.len() as u64);
    let check = |db: &Db<SimIo, SimClock>| {
        let out = db
            .query(&Query::table("m").time(T0..T0 + DAY).fields(["v"]))
            .unwrap()
            .collect();
        let got: Vec<(i64, Value)> = out[0]
            .ts
            .iter()
            .enumerate()
            .map(|(i, &t)| (t, out[0].column("v").unwrap().get(i).unwrap()))
            .collect();
        let want: Vec<(i64, Value)> = want.iter().map(|(&t, &v)| (t, Value::I64(v))).collect();
        assert_eq!(got, want, "the latest write of every point wins");
    };
    check(&db);
    db.compact().unwrap();
    check(&db);
    // Nothing is left to compact until new late data fragments the day again.
    assert_eq!(db.compact().unwrap(), 0);
}

/// One round of a backfill of 2026-12-28 (closed by the clock): 15 rows an hour, offset by the
/// round so rounds never overwrite each other.
fn backfill_round(db: &Db<SimIo, SimClock>, round: i64) {
    let mut w = db.writer();
    for h in 0..24 {
        for i in 0..15 {
            let ts = T0 + h * 3_600_000 + (i * 16 + round) * 1000;
            w.append("m", &[("host", "a")], ts, &[Value::I64(round)])
                .unwrap();
        }
    }
    w.commit().unwrap();
    db.checkpoint().unwrap();
}

fn rows_on_day(db: &Db<SimIo, SimClock>) -> Option<Value> {
    let out = db
        .query(
            &Query::table("m")
                .time(T0..T0 + 86_400_000)
                .aggregate([Agg::count("v")])
                .group_by(GroupBy::All),
        )
        .unwrap()
        .collect();
    out[0].column("count(v)").unwrap().get(0)
}

#[test]
fn size_ratio_bounds_backfill_compactions() {
    let opts = Options {
        block_rows: 64,
        compaction_quiet: Duration::ZERO,
        ..Options::default()
    };
    let db = Db::open_with(
        SimIo::new(8),
        SimClock::new(T0 + 3 * 86_400_000),
        "db",
        opts,
    )
    .unwrap();
    db.create_table("m", &[("v", ColumnType::I64)]).unwrap();
    let mut at = Vec::new();
    for round in 1..=16 {
        let before = db.stats().unwrap().compactions;
        backfill_round(&db, round);
        if db.stats().unwrap().compactions > before {
            at.push(round);
        }
    }
    // Each rewrite waits until the rows added match the rows compacted: they double.
    assert_eq!(at, vec![1, 2, 4, 8, 16]);
    assert_eq!(rows_on_day(&db), Some(Value::I64(16 * 360)));
}

#[test]
fn quiet_period_defers_until_the_day_rests() {
    let opts = Options {
        block_rows: 64,
        compaction_quiet: Duration::from_secs(600),
        ..Options::default()
    };
    let (io, clock) = (SimIo::new(9), SimClock::new(T0 + 3 * 86_400_000));
    let db = Db::open_with(io.clone(), clock.clone(), "db", opts).unwrap();
    db.create_table("m", &[("v", ColumnType::I64)]).unwrap();
    for round in 1..=4 {
        backfill_round(&db, round);
        clock.advance_ms(60_000);
    }
    assert_eq!(db.stats().unwrap().compactions, 0, "still being written");
    let wait = db.compaction_due_in().unwrap().unwrap();
    assert_eq!(wait, Duration::from_secs(600 - 60));
    clock.advance_ms(wait.as_millis() as u64);
    assert_eq!(db.compaction_due_in().unwrap(), None);
    db.checkpoint().unwrap();
    assert_eq!(
        db.stats().unwrap().compactions,
        1,
        "compacted once, when quiet"
    );
    assert_eq!(rows_on_day(&db), Some(Value::I64(4 * 360)));

    // close() does not wait: this handle writes no more.
    backfill_round(&db, 5);
    backfill_round(&db, 6);
    assert_eq!(db.stats().unwrap().compactions, 1);
    db.close().unwrap();
    let db = Db::open_with(io, clock, "db", opts).unwrap();
    assert_eq!(db.compact().unwrap(), 0, "close compacted the day");
    assert_eq!(rows_on_day(&db), Some(Value::I64(6 * 360)));
}

#[test]
fn one_handle_per_directory() {
    let dir = std::env::temp_dir().join(format!("tritan-lock-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let db = Db::open(&dir, Options::default()).unwrap();
    // A second open (its own file handle, as another process would have) is refused, even
    // after the first open ran its cleanup of unlisted files.
    match Db::open(&dir, Options::default()) {
        Err(Error::Locked(d)) => assert_eq!(d, dir),
        other => panic!("expected Locked, got {other:?}"),
    }
    // Clones share the one handle.
    let db2 = db.clone();
    db2.create_table("m", &[("v", ColumnType::I64)]).unwrap();
    db.close().unwrap();
    // Closing releases the lock.
    let db = Db::open(&dir, Options::default()).unwrap();
    assert!(db.table("m").unwrap().is_some());
    drop(db); // dropping without close releases it too
    let db = Db::open(&dir, Options::default()).unwrap();
    db.close().unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn simulated_disk_locks_too() {
    let (io, clock) = (SimIo::new(3), SimClock::new(T0));
    let db = Db::open_with(io.clone(), clock.clone(), "db", Options::default()).unwrap();
    assert!(matches!(
        Db::open_with(io.clone(), clock.clone(), "db", Options::default()),
        Err(Error::Locked(_))
    ));
    db.close().unwrap();
    Db::open_with(io, clock, "db", Options::default()).unwrap();
}

/// (host, ts, temp, n, ok, note)
type TestRow = (&'static str, i64, f64, Option<i64>, bool, &'static str);
/// (table, tag columns, timestamps, field columns)
type BadCall<'a> = (
    &'a str,
    &'a [(&'a str, &'a [&'a str])],
    &'a [i64],
    Vec<FieldColumn<'a>>,
);

#[test]
fn columnar_writes_match_point_writes() {
    let fields = [
        ("temp", ColumnType::F64),
        ("n", ColumnType::I64),
        ("ok", ColumnType::Bool),
        ("note", ColumnType::Str),
    ];
    let rows: Vec<TestRow> = (0..300)
        .map(|i| {
            // Hosts interleave (not sorted by series); every 7th n is null.
            let host = ["a", "b", "c"][(i * 7 % 3) as usize];
            (
                host,
                T0 + i * 1000,
                i as f64 / 4.0,
                (i % 7 != 0).then_some(i),
                i % 2 == 0,
                "x",
            )
        })
        .collect();
    let all = |db: &Db<SimIo, SimClock>| {
        db.query(
            &Query::table("m")
                .time(T0..T0 + 300_000)
                .fields(["temp", "n", "ok", "note"]),
        )
        .unwrap()
        .collect()
    };

    let by_point = sim_db();
    by_point.create_table("m", &fields).unwrap();
    let mut w = by_point.writer();
    for &(host, t, temp, n, ok, note) in &rows {
        let vals = [
            Some(Value::F64(temp)),
            n.map(Value::I64),
            Some(Value::Bool(ok)),
            Some(Value::Str(note.into())),
        ];
        w.append("m", &[("host", host)], t, &vals).unwrap();
    }
    w.commit().unwrap();

    let by_column = sim_db();
    by_column.create_table("m", &fields).unwrap();
    let hosts: Vec<&str> = rows.iter().map(|r| r.0).collect();
    let ts: Vec<i64> = rows.iter().map(|r| r.1).collect();
    let temp: Vec<f64> = rows.iter().map(|r| r.2).collect();
    let n: Vec<i64> = rows.iter().map(|r| r.3.unwrap_or(0)).collect();
    let n_valid: Vec<bool> = rows.iter().map(|r| r.3.is_some()).collect();
    let ok: Vec<bool> = rows.iter().map(|r| r.4).collect();
    let note: Vec<&str> = rows.iter().map(|r| r.5).collect();
    let mut w = by_column.writer();
    // Fields in another order than the table's.
    w.append_columns(
        "m",
        &[("host", &hosts)],
        &ts,
        &[
            FieldColumn::new("note", ColumnSlice::Str(&note)),
            FieldColumn::new("n", ColumnSlice::I64(&n)).with_validity(&n_valid),
            FieldColumn::new("temp", ColumnSlice::F64(&temp)),
            FieldColumn::new("ok", ColumnSlice::Bool(&ok)),
        ],
    )
    .unwrap();
    assert_eq!(w.len(), 300);
    w.commit().unwrap();
    assert_eq!(all(&by_column), all(&by_point));
    assert_eq!(all(&by_column).len(), 3, "one batch per host");

    // Fields not given are null; errors leave the batch unchanged.
    let mut w = by_column.writer();
    w.append_columns(
        "m",
        &[("host", &["d"])],
        &[T0],
        &[FieldColumn::new("temp", ColumnSlice::F64(&[1.0]))],
    )
    .unwrap();
    assert_eq!(w.len(), 1);
    let bad: [BadCall<'_>; 6] = [
        ("nope", &[], &[T0], vec![]),
        (
            "m",
            &[],
            &[T0],
            vec![FieldColumn::new("nope", ColumnSlice::F64(&[1.0]))],
        ),
        (
            "m",
            &[],
            &[T0],
            vec![FieldColumn::new("temp", ColumnSlice::I64(&[1]))],
        ),
        (
            "m",
            &[],
            &[T0, T0 + 1],
            vec![FieldColumn::new("temp", ColumnSlice::F64(&[1.0]))],
        ),
        ("m", &[("host", &["a", "b"])], &[T0], vec![]),
        (
            "m",
            &[],
            &[T0],
            vec![
                FieldColumn::new("temp", ColumnSlice::F64(&[1.0])),
                FieldColumn::new("temp", ColumnSlice::F64(&[2.0])),
            ],
        ),
    ];
    for (table, tags, ts, cols) in bad {
        assert!(matches!(
            w.append_columns(table, tags, ts, &cols),
            Err(Error::Invalid(_))
        ));
        assert_eq!(w.len(), 1);
    }
    assert!(matches!(
        w.append_columns(
            "m",
            &[],
            &[T0],
            &[FieldColumn::new("temp", ColumnSlice::F64(&[1.0])).with_validity(&[true, false])]
        ),
        Err(Error::Invalid(_))
    ));
    w.commit().unwrap();
    let out = by_column
        .query(
            &Query::table("m")
                .filter_tag("host", "d")
                .fields(["temp", "n"]),
        )
        .unwrap()
        .collect();
    assert_eq!(out[0].column("n").unwrap().get(0), None);
}

/// Enough data for a raw query to run on several threads (over 128k values): every series comes back whole, in
/// series order, with sealed blocks and unsealed points interleaved correctly.
#[test]
fn many_series_query_in_order() {
    let db = sim_db();
    db.create_table("m", &[("v", ColumnType::F64)]).unwrap();
    let hosts: Vec<String> = (0..64).map(|h| format!("h{h:02}")).collect();
    for part in 0..2 {
        let mut w = db.writer();
        for (h, host) in hosts.iter().enumerate() {
            for i in 0..1100 {
                let t = T0 + (part * 1100 + i) * 1_000;
                w.append(
                    "m",
                    &[("host", host)],
                    t,
                    &[Value::F64((h * 1000) as f64 + t as f64)],
                )
                .unwrap();
            }
        }
        w.commit().unwrap();
        if part == 0 {
            db.checkpoint().unwrap(); // the first half sealed, the second in the log
        }
    }
    let batches = db.query(&Query::table("m")).unwrap().collect();
    assert_eq!(batches.len(), 64);
    let ids: Vec<_> = batches.iter().map(|b| b.series.unwrap()).collect();
    let mut sorted = ids.clone();
    sorted.sort_unstable();
    assert_eq!(ids, sorted, "batches in series order");
    for b in &batches {
        let host = &b.tags.iter().find(|(k, _)| k == "host").unwrap().1;
        let h: usize = host[1..].parse().unwrap();
        assert_eq!(b.ts, (0..2200).map(|i| T0 + i * 1_000).collect::<Vec<_>>());
        for (r, &t) in b.ts.iter().enumerate() {
            assert_eq!(
                b.columns[0].get(r),
                Some(Value::F64((h * 1000) as f64 + t as f64))
            );
        }
    }
}

/// A cancel polled while other threads scan still ends the query with an error.
#[test]
fn many_series_query_cancels() {
    let db = sim_db();
    db.create_table("m", &[("v", ColumnType::F64)]).unwrap();
    let mut w = db.writer();
    for h in 0..64 {
        for i in 0..2200 {
            w.append(
                "m",
                &[("host", &format!("h{h}"))],
                T0 + i * 1_000,
                &[Value::F64(1.0)],
            )
            .unwrap();
        }
    }
    w.commit().unwrap();
    let polls = std::sync::atomic::AtomicUsize::new(0);
    let r = db.query_with(&Query::table("m"), &|| {
        polls.fetch_add(1, Ordering::Relaxed) >= 2
    });
    assert!(
        matches!(r, Err(Error::Invalid(ref m)) if m.contains("cancelled")),
        "{r:?}"
    );
}

/// `query_map` applies its function per series (on the scan's threads for raw selects) and keeps
/// series order; aggregate queries are mapped after they complete.
#[test]
fn query_map_runs_per_series_in_order() {
    let db = sim_db();
    db.create_table("m", &[("v", ColumnType::F64)]).unwrap();
    let mut w = db.writer();
    for h in 0..64 {
        for i in 0..2200 {
            w.append(
                "m",
                &[("host", &format!("h{h:02}"))],
                T0 + i * 1_000,
                &[Value::F64(h as f64)],
            )
            .unwrap();
        }
    }
    w.commit().unwrap();
    let never = || false;
    let raw = db
        .query_map(&Query::table("m"), &never, &|b| {
            (b.series.unwrap(), b.ts.len())
        })
        .unwrap();
    assert_eq!(raw.len(), 64);
    assert!(raw.windows(2).all(|w| w[0].0 < w[1].0), "series order");
    assert!(raw.iter().all(|&(_, n)| n == 2200));
    let plain: Vec<_> = db
        .query(&Query::table("m"))
        .unwrap()
        .collect()
        .into_iter()
        .map(|b| (b.series.unwrap(), b.ts.len()))
        .collect();
    assert_eq!(raw, plain);
    let q = Query::table("m").bucket(Duration::from_secs(3600), [Agg::avg("v")]);
    let agg = db.query_map(&q, &never, &|b| b.ts.len()).unwrap();
    assert_eq!(
        agg,
        db.query(&q)
            .unwrap()
            .collect()
            .iter()
            .map(|b| b.ts.len())
            .collect::<Vec<_>>()
    );
}

#[test]
fn histogram_fields_read_back_and_count() {
    let db = sim_db();
    db.create_table("rpc", &[("latency", ColumnType::Histogram)])
        .unwrap();
    let h = |i: u64| Histogram {
        scale: 2,
        count: 3 * i,
        sum: i as f64,
        min: 0.5,
        max: 9.0,
        positive: Buckets {
            offset: 1,
            counts: vec![i, 2 * i],
        },
        ..Histogram::default()
    };
    let mut w = db.writer();
    for i in 0..240u64 {
        w.append(
            "rpc",
            &[("job", "api")],
            T0 + i as i64 * 30_000,
            &[Value::from(h(i))],
        )
        .unwrap();
    }
    w.commit().unwrap();
    db.checkpoint().unwrap(); // half from sealed blocks' summaries, half decoded
    let raw = db
        .query(
            &Query::table("rpc")
                .fields(["latency"])
                .time(T0 + 30_000..T0 + 90_000),
        )
        .unwrap()
        .collect();
    let col = raw[0].column("latency").unwrap();
    assert_eq!(col.get(0), Some(Value::from(h(1))));
    assert_eq!(col.get(1), Some(Value::from(h(2))));
    let q = Query::table("rpc")
        .time(T0 + 1000..T0 + 2 * 3_600_000)
        .bucket(Duration::from_secs(3600), [Agg::count("latency")]);
    let out = db.query(&q).unwrap().collect();
    let c = out[0].column("count(latency)").unwrap();
    assert_eq!(
        (c.get(0), c.get(1)),
        (Some(Value::I64(119)), Some(Value::I64(120)))
    );
    let first = Query::table("rpc").aggregate([Agg::first("latency")]);
    assert!(matches!(db.query(&first), Err(Error::Invalid(_))));

    // Columnar writes take histogram columns, with nulls.
    let hs = [h(7), Histogram::default(), h(9)];
    let mut w = db.writer();
    w.append_columns(
        "rpc",
        &[("job", &["cols", "cols", "cols"])],
        &[T0, T0 + 1, T0 + 2],
        &[FieldColumn::new("latency", ColumnSlice::Histogram(&hs))
            .with_validity(&[true, false, true])],
    )
    .unwrap();
    w.commit().unwrap();
    let out = db
        .query(
            &Query::table("rpc")
                .filter_tag("job", "cols")
                .fields(["latency"]),
        )
        .unwrap()
        .collect();
    let col = out[0].column("latency").unwrap();
    assert_eq!(
        (col.get(0), col.get(1), col.get(2)),
        (Some(Value::from(h(7))), None, Some(Value::from(h(9))))
    );
    // Invalid histograms are refused at commit, as point writes are.
    let bad = [Histogram {
        scale: 99,
        ..Histogram::default()
    }];
    let mut w = db.writer();
    w.append_columns(
        "rpc",
        &[("job", &["cols"])],
        &[T0 + 3],
        &[FieldColumn::new("latency", ColumnSlice::Histogram(&bad))],
    )
    .unwrap();
    assert!(matches!(w.commit(), Err(Error::Invalid(_))));
}

#[test]
fn histogram_aggregates_count_observations() {
    let db = sim_db();
    db.create_table(
        "rpc",
        &[
            ("latency", ColumnType::Histogram),
            ("start_time", ColumnType::I64),
        ],
    )
    .unwrap();
    // Each 30 s step observes 1 value in (2^0.25, 2^0.5] and 2 in (2^0.5, 2^0.75], summing 5.
    let obs = |n: u64| Histogram {
        scale: 2,
        count: 3 * n,
        sum: 5.0 * n as f64,
        positive: Buckets {
            offset: 1,
            counts: vec![n, 2 * n],
        },
        ..Histogram::default()
    };
    let at = |i: u64| T0 + i as i64 * 30_000;
    let mut w = db.writer();
    for i in 0..240u64 {
        // a: cumulative, restarting at step 100; only its count falling tells.
        let n = if i < 100 { i } else { i - 99 };
        w.append(
            "rpc",
            &[("job", "a")],
            at(i),
            &[Value::from(obs(n)), Value::I64(T0)],
        )
        .unwrap();
        // b: the same observations, as deltas.
        if i > 0 {
            w.append(
                "rpc",
                &[("job", "b"), ("__temporality__", "delta")],
                at(i),
                &[Value::from(obs(1)), Value::I64(at(i - 1))],
            )
            .unwrap();
        }
    }
    // c: cumulative, gone after step 4; back at step 200 with a new start time and a count that
    // does not fall, so only the start time tells the restart.
    for i in (1..5u64).chain(200..210) {
        let (n, start) = if i < 5 { (i, T0) } else { (i - 190, at(190)) };
        w.append(
            "rpc",
            &[("job", "c")],
            at(i),
            &[Value::from(obs(n)), Value::I64(start)],
        )
        .unwrap();
    }
    w.commit().unwrap();
    db.checkpoint().unwrap();
    let hourly = |job: &str, agg: Agg, name: &str| -> Vec<Option<Value>> {
        let q = Query::table("rpc")
            .filter_tag("job", job)
            .time(T0..T0 + 2 * 3_600_000)
            .bucket(Duration::from_secs(3600), [agg]);
        let out = db.query(&q).unwrap().collect();
        let c = out[0].column(name).unwrap();
        (0..out[0].len()).map(|i| c.get(i)).collect()
    };
    let f = |x: f64| Some(Value::F64(x));
    for job in ["a", "b"] {
        assert_eq!(
            hourly(
                job,
                Agg::histogram_count("latency"),
                "histogram_count(latency)"
            ),
            [f(357.0), f(360.0)],
            "{job}"
        );
        assert_eq!(
            hourly(job, Agg::histogram_sum("latency"), "histogram_sum(latency)"),
            [f(595.0), f(600.0)],
            "{job}"
        );
        assert_eq!(
            hourly(job, Agg::histogram_avg("latency"), "histogram_avg(latency)"),
            [f(5.0 / 3.0), f(5.0 / 3.0)],
            "{job}"
        );
        // A third of the observations are at most 2^0.5.
        assert_eq!(
            hourly(
                job,
                Agg::histogram_fraction(0.0, 2f64.sqrt(), "latency"),
                "histogram_fraction(0, 1.4142135623730951, latency)"
            ),
            [f(1.0 / 3.0), f(1.0 / 3.0)],
            "{job}"
        );
    }
    // The median, rank 1.5 of 3, is a quarter into the upper bucket, exponentially: 2^0.5625.
    let q = hourly(
        "b",
        Agg::histogram_quantile(0.5, "latency"),
        "histogram_quantile(0.5, latency)",
    );
    let Some(Some(Value::F64(m))) = q.first() else {
        panic!("{q:?}")
    };
    assert!((m - 2f64.powf(0.5625)).abs() < 1e-12, "{m}");
    // c: 3 changes before it left (9 observations), then 10·3 after the restart (the first
    // point alone) plus 9 changes.
    assert_eq!(
        hourly(
            "c",
            Agg::histogram_count("latency"),
            "histogram_count(latency)"
        ),
        [f(9.0), f(30.0 + 27.0)]
    );
    // Across the series, with count beside it.
    let q = Query::table("rpc")
        .time(T0..T0 + 2 * 3_600_000)
        .bucket(
            Duration::from_secs(3600),
            [Agg::histogram_count("latency"), Agg::count("latency")],
        )
        .group_by(GroupBy::All);
    let out = db.query(&q).unwrap().collect();
    let c = out[0].column("histogram_count(latency)").unwrap();
    assert_eq!((c.get(0), c.get(1)), (f(723.0), f(777.0)));
    let n = out[0].column("count(latency)").unwrap();
    assert_eq!(
        (n.get(0), n.get(1)),
        (Some(Value::I64(243)), Some(Value::I64(250)))
    );
    // Histogram aggregates need a histogram field, and the others refuse one.
    let bad = Query::table("rpc").aggregate([Agg::histogram_count("start_time")]);
    assert!(matches!(db.query(&bad), Err(Error::Invalid(_))));
    let bad = Query::table("rpc").aggregate([Agg::sum("latency")]);
    assert!(matches!(db.query(&bad), Err(Error::Invalid(_))));
}
