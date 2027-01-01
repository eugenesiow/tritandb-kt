//! Functional tests of the storage engine: writes, scans, sealing, late data, partitions,
//! checkpoints, recovery, retention and validation.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::path::Path;
use std::time::Duration;
use tritan_format::io::StdIo;
use tritan_sim::{SimClock, SimIo};
use tritan_storage::{
    Batch, Buckets, ColumnType, Db, Error, Histogram, Options, Precision, Row, SyncMode, TagFilter,
    Value,
};

const DAY: i64 = 86_400_000;
const T0: i64 = 20_815 * DAY; // 2026-12-28T00:00:00Z

type SimDb = Db<SimIo, SimClock>;

fn open(io: &SimIo, clock: &SimClock, opts: Options) -> SimDb {
    Db::open(io.clone(), clock.clone(), "db", opts).unwrap()
}

fn weather(db: &mut SimDb) -> (u64, u64) {
    db.create_table(
        "weather",
        &[
            ("temp", ColumnType::F64),
            ("count", ColumnType::I64),
            ("ok", ColumnType::Bool),
            ("note", ColumnType::Str),
        ],
    )
    .unwrap();
    let a = db
        .series("weather", &[("station", "A"), ("region", "eu")])
        .unwrap();
    let b = db.series("weather", &[("station", "B")]).unwrap();
    (a, b)
}

fn row(i: i64) -> Vec<Option<Value>> {
    vec![
        Some(Value::F64(i as f64 / 10.0)),
        (i % 3 != 0).then_some(Value::I64(i)),
        Some(Value::Bool(i % 2 == 0)),
        (i % 5 == 0).then(|| Value::Str(format!("n{i}"))),
    ]
}

fn expect(ts: &[i64]) -> Vec<Row> {
    let mut v: Vec<Row> = ts
        .iter()
        .map(|&t| Row {
            ts: t,
            values: row(t - T0),
        })
        .collect();
    v.sort_by_key(|r| r.ts);
    v.dedup_by_key(|r| r.ts); // a rewrite of the same values leaves one row
    v
}

#[test]
fn write_scan_reopen() {
    let (io, clock) = (SimIo::new(1), SimClock::new(T0));
    let opts = Options {
        block_rows: 100,
        ..Options::default()
    };
    let mut db = open(&io, &clock, opts);
    let (a, b) = weather(&mut db);
    assert_eq!(
        db.series("weather", &[("region", "eu"), ("station", "A")])
            .unwrap(),
        a
    );
    let mut ts = Vec::new();
    let mut batch = Batch::new();
    for i in 0..1000 {
        // Out of order within a few seconds, spanning several hours.
        let t = T0 + i * 20_000 + (i * 7919 % 13) * 1000;
        batch.push(a, t, &row(t - T0));
        ts.push(t);
        if batch.len() == 64 {
            db.write(&batch).unwrap();
            batch.clear();
        }
    }
    db.write(&batch).unwrap();
    assert!(db.stats().blocks > 0, "full and past-window buffers sealed");
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap(), expect(&ts));
    assert!(db.scan(b, i64::MIN, i64::MAX).unwrap().is_empty());
    let mid: Vec<i64> = ts
        .iter()
        .copied()
        .filter(|t| (T0 + 3_600_000..=T0 + 7_200_000).contains(t))
        .collect();
    assert_eq!(
        db.scan(a, T0 + 3_600_000, T0 + 7_200_000).unwrap(),
        expect(&mid)
    );

    // Reopen without checkpoint: recovered from the WAL.
    drop(db);
    let mut db = open(&io, &clock, opts);
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap(), expect(&ts));
    assert_eq!(db.series_id("weather", &[("station", "B")]), Some(b));
    db.checkpoint().unwrap();
    assert_eq!(db.stats().head_rows, 0);
    assert_eq!(db.stats().wal_bytes, 0);
    db.close().unwrap();
    // Reopen after checkpoint: from segments only.
    let db = open(&io, &clock, opts);
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap(), expect(&ts));
    assert_eq!(db.stats().series, 2);
}

#[test]
fn late_data_and_partitions() {
    let (io, clock) = (SimIo::new(2), SimClock::new(T0));
    let opts = Options {
        block_rows: 50,
        reorder_window: Duration::from_secs(60),
        ..Options::default()
    };
    let mut db = open(&io, &clock, opts);
    let (a, _) = weather(&mut db);
    let mut ts = Vec::new();
    let mut batch = Batch::new();
    for i in 0..300 {
        ts.push(T0 + i * 60_000);
        // A straggler from two days ago every 10 points, and rewrites of a timestamp.
        if i % 10 == 0 {
            ts.push(T0 - 2 * DAY + i);
            ts.push(T0 + i * 60_000);
        }
    }
    for &t in &ts {
        batch.push(a, t, &row(t - T0));
    }
    db.write(&batch).unwrap();
    let got = db.scan(a, i64::MIN, i64::MAX).unwrap();
    assert_eq!(got.len(), ts.len() - 30, "rewrites merge");
    assert_eq!(got, expect(&ts));
    db.checkpoint().unwrap();
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap(), expect(&ts));
    let dirs: Vec<String> = io_list(&io, "db");
    assert!(
        dirs.contains(&"2026-12-26".to_owned()) && dirs.contains(&"2026-12-28".to_owned()),
        "{dirs:?}"
    );

    // Retention: drop everything before 2026-12-27; old writes are then refused.
    db.drop_before(T0 - DAY).unwrap();
    let kept: Vec<i64> = ts.iter().copied().filter(|&t| t >= T0 - DAY).collect();
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap(), expect(&kept));
    assert!(!io_list(&io, "db").contains(&"2026-12-26".to_owned()));
    let mut old = Batch::new();
    old.push(a, T0 - 2 * DAY, &row(0));
    assert!(matches!(db.write(&old), Err(Error::Invalid(_))));
    drop(db);
    let db = open(&io, &clock, opts);
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap(), expect(&kept));
}

#[test]
fn last_write_wins_per_field() {
    let (io, clock) = (SimIo::new(7), SimClock::new(T0));
    let opts = Options {
        block_rows: 4,
        head_chunk_rows: 2,
        ..Options::default()
    };
    let mut db = open(&io, &clock, opts);
    let (a, _) = weather(&mut db);
    let f = |x: f64| Some(Value::F64(x));
    let i = |x: i64| Some(Value::I64(x));
    let at = |db: &SimDb, t: i64| {
        let rows = db.scan(a, t, t).unwrap();
        assert_eq!(rows.len(), 1, "one row per timestamp");
        rows.into_iter().next().unwrap().values
    };
    let mut b = Batch::new();
    // Within one batch: the later value wins, and a null does not erase.
    b.push(a, T0, &[f(1.0), i(1), None, None]);
    b.push(a, T0, &[f(2.0), None, Some(Value::Bool(true)), None]);
    db.write(&b).unwrap();
    assert_eq!(
        at(&db, T0),
        vec![f(2.0), i(1), Some(Value::Bool(true)), None]
    );

    // Fill and seal blocks (block_rows 4), then rewrite T0 from the head over sealed data.
    for k in 1..12 {
        b.clear();
        b.push(a, T0 + k, &[f(k as f64), i(k), None, None]);
        db.write(&b).unwrap();
    }
    assert!(db.stats().segment_bytes_written > 0, "blocks were sealed");
    b.clear();
    b.push(a, T0, &[None, i(9), None, Some(Value::Str("x".into()))]);
    b.push(a, T0 + 5, &[f(50.0), None, None, None]);
    db.write(&b).unwrap();
    let want = vec![
        f(2.0),
        i(9),
        Some(Value::Bool(true)),
        Some(Value::Str("x".into())),
    ];
    assert_eq!(at(&db, T0), want);
    assert_eq!(at(&db, T0 + 5), vec![f(50.0), i(5), None, None]);

    // Rewrites sealed into later blocks, through a checkpoint, a reopen and WAL replay.
    db.checkpoint().unwrap();
    b.clear();
    b.push(a, T0 + 5, &[None, i(55), None, None]);
    db.write(&b).unwrap();
    drop(db);
    let mut db = open(&io, &clock, opts);
    assert_eq!(at(&db, T0), want);
    assert_eq!(at(&db, T0 + 5), vec![f(50.0), i(55), None, None]);
    db.checkpoint().unwrap();
    assert_eq!(at(&db, T0 + 5), vec![f(50.0), i(55), None, None]);
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap().len(), 12);
}

#[test]
fn find_series_by_tags() {
    let (io, clock) = (SimIo::new(8), SimClock::new(T0));
    let mut db = open(&io, &clock, Options::default());
    db.create_table("cpu", &[("usage", ColumnType::F64)])
        .unwrap();
    db.create_table("mem", &[("used", ColumnType::F64)])
        .unwrap();
    let mut ids = Vec::new();
    for h in 0..6 {
        let host = format!("h{h}");
        let rack = if h % 2 == 0 { "r0" } else { "r1" };
        let tags: Vec<(&str, &str)> = if h == 5 {
            vec![("host", &host)] // no rack tag
        } else {
            vec![("host", &host), ("rack", rack)]
        };
        ids.push(db.series("cpu", &tags).unwrap());
        db.series("mem", &tags).unwrap();
    }
    let eq = |k: &str, v: &str| TagFilter::Eq(k.into(), v.into());
    let check = |db: &SimDb| {
        let find = |f: &[TagFilter]| db.find_series("cpu", f).unwrap();
        assert_eq!(find(&[]), ids);
        assert_eq!(find(&[eq("rack", "r0")]), vec![ids[0], ids[2], ids[4]]);
        assert_eq!(find(&[eq("rack", "r0"), eq("host", "h2")]), vec![ids[2]]);
        assert_eq!(find(&[eq("rack", "r9")]), vec![]);
        let any = TagFilter::In("host".into(), vec!["h1".into(), "h5".into(), "zz".into()]);
        assert_eq!(find(&[any]), vec![ids[1], ids[5]]);
        let ne = TagFilter::Ne("rack".into(), "r0".into());
        assert_eq!(
            find(&[ne]),
            vec![ids[1], ids[3], ids[5]],
            "absent tag matches !="
        );
        assert!(matches!(
            db.find_series("nope", &[]),
            Err(Error::Invalid(_))
        ));
    };
    check(&db);
    drop(db); // postings rebuilt from WAL replay
    let mut db = open(&io, &clock, Options::default());
    check(&db);
    db.checkpoint().unwrap();
    drop(db); // and from the catalog snapshot
    check(&open(&io, &clock, Options::default()));
}

fn io_list(io: &SimIo, dir: &str) -> Vec<String> {
    use tritan_format::io::Io;
    io.list_dir(Path::new(dir))
        .unwrap()
        .into_iter()
        .map(|(n, _)| n)
        .collect()
}

#[test]
fn retention_by_clock() {
    let (io, clock) = (SimIo::new(3), SimClock::new(T0));
    let opts = Options {
        retention_days: Some(2),
        ..Options::default()
    };
    let mut db = open(&io, &clock, opts);
    let (a, _) = weather(&mut db);
    let mut batch = Batch::new();
    for d in -4..=0 {
        batch.push(a, T0 + d * DAY, &row(d));
    }
    db.write(&batch).unwrap();
    db.checkpoint().unwrap();
    let days: Vec<i64> = db
        .scan(a, i64::MIN, i64::MAX)
        .unwrap()
        .iter()
        .map(|r| (r.ts - T0) / DAY)
        .collect();
    assert_eq!(days, [-1, 0]);
    clock.advance_ms(DAY as u64);
    db.checkpoint().unwrap();
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap().len(), 1);
}

#[test]
fn validation() {
    let (io, clock) = (SimIo::new(4), SimClock::new(T0));
    let mut db = open(&io, &clock, Options::default());
    let (a, _) = weather(&mut db);
    let invalid = |db: &mut SimDb, values: Vec<Option<Value>>, series: u64, ts: i64| {
        let mut b = Batch::new();
        b.push(series, ts, &values);
        matches!(db.write(&b), Err(Error::Invalid(_)))
    };
    assert!(invalid(&mut db, vec![None; 5], a, T0));
    assert!(invalid(
        &mut db,
        vec![Some(Value::I64(1)), None, None, None],
        a,
        T0
    ));
    assert!(invalid(&mut db, row(0), 99, T0));
    assert!(invalid(&mut db, row(0), a, i64::MAX));
    assert!(matches!(
        db.create_table("weather", &[]),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        db.create_table("t", &[("x", ColumnType::F64), ("x", ColumnType::I64)]),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(db.series("nope", &[]), Err(Error::Invalid(_))));
    assert!(matches!(
        db.series("weather", &[("k", "1"), ("k", "2")]),
        Err(Error::Invalid(_))
    ));
    // Nothing invalid reached the WAL; the database still works.
    let mut b = Batch::new();
    b.push(a, T0, &row(0));
    db.write(&b).unwrap();
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap().len(), 1);
}

#[test]
fn precision_is_persistent() {
    let (io, clock) = (SimIo::new(5), SimClock::new(T0));
    let db = open(
        &io,
        &clock,
        Options {
            precision: Precision::Nanos,
            ..Options::default()
        },
    );
    db.close().unwrap();
    let db = open(&io, &clock, Options::default());
    assert_eq!(db.precision(), Precision::Nanos);
}

#[test]
fn checkpoint_by_wal_size_and_sync_modes() {
    let (io, clock) = (SimIo::new(6), SimClock::new(T0));
    let opts = Options {
        checkpoint_bytes: 8 << 10,
        sync: SyncMode::Interval(Duration::from_millis(100)),
        ..Options::default()
    };
    let mut db = open(&io, &clock, opts);
    let (a, _) = weather(&mut db);
    let mut ts = Vec::new();
    for i in 0..2000 {
        let mut b = Batch::new();
        b.push(a, T0 + i, &row(i));
        ts.push(T0 + i);
        db.write(&b).unwrap();
        clock.advance_ms(7);
        assert!(
            db.durable_lsn() + 20 >= db.last_lsn(),
            "interval sync keeps up"
        );
    }
    assert!(db.stats().checkpoints > 3);
    assert!(db.stats().wal_bytes < 8 << 10);
    drop(db);
    let db = open(&io, &clock, opts);
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap(), expect(&ts));
}

#[test]
fn real_file_system() {
    let dir = std::env::temp_dir().join(format!("tritan-storage-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let opts = Options {
        block_rows: 128,
        ..Options::default()
    };
    let mut db = Db::open_std(dir.join("nested/db"), opts).unwrap();
    db.create_table("m", &[("v", ColumnType::F64)]).unwrap();
    let s = db.series("m", &[("host", "h1")]).unwrap();
    let mut b = Batch::new();
    for i in 0..1000 {
        b.push(s, T0 + i * 1000, &[Some(Value::F64(i as f64))]);
    }
    db.write(&b).unwrap();
    db.close().unwrap();
    let db = Db::open(
        StdIo,
        tritan_format::io::SystemClock::default(),
        dir.join("nested/db"),
        opts,
    )
    .unwrap();
    let rows = db.scan(s, i64::MIN, i64::MAX).unwrap();
    assert_eq!(rows.len(), 1000);
    assert_eq!(rows[999].values, [Some(Value::F64(999.0))]);
    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn add_fields() {
    let (io, clock) = (SimIo::new(5), SimClock::new(T0));
    let opts = Options {
        head_chunk_rows: 4, // frozen chunks without the new column
        ..Options::default()
    };
    let mut db = open(&io, &clock, opts);
    let (a, b) = weather(&mut db);
    let mut batch = Batch::new();
    for i in 0..10 {
        batch.push(a, T0 + i, &row(i));
    }
    db.write(&batch).unwrap();
    db.checkpoint().unwrap(); // a sealed block without the new column
    let mut batch = Batch::new();
    for i in 10..20 {
        batch.push(a, T0 + i, &row(i));
    }
    db.write(&batch).unwrap(); // head rows (chunks and tail) without it
    assert!(matches!(
        db.add_fields("weather", &[("temp", ColumnType::F64)]),
        Err(Error::Invalid(_))
    ));
    assert!(matches!(
        db.add_fields("nope", &[("x", ColumnType::F64)]),
        Err(Error::Invalid(_))
    ));
    let lsn = db.last_lsn();
    db.add_fields(
        "weather",
        &[("hum", ColumnType::F64), ("tag", ColumnType::Str)],
    )
    .unwrap();
    assert_eq!(db.last_lsn(), lsn + 1);
    assert_eq!(db.table("weather").unwrap().fields.len(), 6);
    let mut batch = Batch::new();
    let mut v = row(20);
    v.push(Some(Value::F64(55.5)));
    batch.push(a, T0 + 20, &v); // a new point with the new field
    let mut v = vec![None; 6];
    v[5] = Some(Value::Str("x".into()));
    batch.push(a, T0 + 3, &v); // rewrites a sealed point's new field
    batch.push(b, T0, &row(1)); // an old-arity row: trailing nulls
    db.write(&batch).unwrap();

    let check = |db: &SimDb| {
        let rows = db.scan(a, i64::MIN, i64::MAX).unwrap();
        assert_eq!(rows.len(), 21);
        assert!(rows.iter().all(|r| r.values.len() == 6));
        assert_eq!(rows[3].values[0], row(3)[0]);
        assert_eq!(rows[3].values[5], Some(Value::Str("x".into())));
        assert_eq!(rows[15].values[4], None);
        assert_eq!(rows[20].values[4], Some(Value::F64(55.5)));
        let rows = db.scan(b, i64::MIN, i64::MAX).unwrap();
        assert_eq!(rows[0].values[..4], row(1)[..]);
    };
    check(&db);
    drop(db);
    let mut db = open(&io, &clock, opts); // WAL replay of the new record
    check(&db);
    db.checkpoint().unwrap();
    drop(db);
    let db = open(&io, &clock, opts); // catalog snapshot
    check(&db);
    assert_eq!(db.table("weather").unwrap().fields[4].name, "hum");
}

/// A cumulative histogram at step `i` (no NaN, so rows compare with `==`).
fn hist(i: i64) -> Histogram {
    let i = i as u64;
    Histogram {
        scale: if i < 300 { 3 } else { 2 }, // coarser midway, as an SDK may do
        count: 10 * i + 3,
        sum: i as f64 * 12.5,
        min: 0.25,
        max: 900.0,
        zero_threshold: 1e-9,
        zero_count: i + 3,
        positive: Buckets {
            offset: -2 + (i % 3) as i32,
            counts: vec![i, 2 * i, 3 * i, 2 * i, i, i],
        },
        negative: Buckets {
            offset: 0,
            counts: if i.is_multiple_of(4) {
                vec![]
            } else {
                vec![0, 0]
            },
        },
    }
}

#[test]
fn histograms_round_trip() {
    let (io, clock) = (SimIo::new(9), SimClock::new(T0));
    let opts = Options {
        block_rows: 64,
        ..Options::default()
    };
    let mut db = open(&io, &clock, opts);
    db.create_table(
        "rpc",
        &[
            ("latency", ColumnType::Histogram),
            ("start_time", ColumnType::I64),
        ],
    )
    .unwrap();
    let a = db.series("rpc", &[("job", "api")]).unwrap();
    let mut batch = Batch::new();
    let mut want = Vec::new();
    for i in 0..600 {
        let t = T0 + i * 15_000;
        let v = if i % 50 == 49 {
            vec![Some(Value::from(Histogram::stale())), None]
        } else if i % 7 == 0 {
            vec![None, Some(Value::I64(T0))]
        } else {
            vec![Some(Value::from(hist(i))), Some(Value::I64(T0))]
        };
        batch.push(a, t, &v);
        want.push((t, v));
        if batch.len() == 50 {
            db.write(&batch).unwrap();
            batch.clear();
        }
    }
    db.write(&batch).unwrap();
    // Stale markers carry a NaN sum: compare by bits.
    let check = |rows: Vec<Row>| {
        assert_eq!(rows.len(), want.len());
        for (r, (t, v)) in rows.iter().zip(&want) {
            assert_eq!(r.ts, *t);
            match (&r.values[0], &v[0]) {
                (Some(Value::Histogram(x)), Some(Value::Histogram(y))) if y.is_stale() => {
                    assert!(x.is_stale(), "at {t}");
                }
                (x, y) => assert_eq!(x, y, "at {t}"),
            }
            assert_eq!(r.values[1], v[1], "at {t}");
        }
    };
    assert!(db.stats().blocks > 0, "full buffers sealed");
    check(db.scan(a, i64::MIN, i64::MAX).unwrap());
    drop(db);
    let mut db = open(&io, &clock, opts); // from the WAL
    check(db.scan(a, i64::MIN, i64::MAX).unwrap());
    db.checkpoint().unwrap();
    db.close().unwrap();
    let db = open(&io, &clock, opts); // from segments
    check(db.scan(a, i64::MIN, i64::MAX).unwrap());
    assert!(matches!(
        db.table("rpc").unwrap().fields[0].column_type,
        ColumnType::Histogram
    ));
}

#[test]
fn invalid_histograms_are_refused() {
    let (io, clock) = (SimIo::new(10), SimClock::new(T0));
    let mut db = open(&io, &clock, Options::default());
    db.create_table("h", &[("v", ColumnType::Histogram)])
        .unwrap();
    let a = db.series("h", &[]).unwrap();
    let write = |db: &mut SimDb, h: Histogram| {
        let mut b = Batch::new();
        b.push(a, T0, &[Some(Value::from(h))]);
        db.write(&b)
    };
    let wide = Histogram {
        positive: Buckets {
            offset: 0,
            counts: vec![1; tritan_format::histogram::MAX_BUCKETS + 1],
        },
        ..Histogram::default()
    };
    assert!(matches!(write(&mut db, wide), Err(Error::Invalid(_))));
    let fine = Histogram {
        scale: 21,
        ..Histogram::default()
    };
    assert!(matches!(write(&mut db, fine), Err(Error::Invalid(_))));
    let mut b = Batch::new();
    b.push(a, T0, &[Some(Value::F64(1.0))]);
    assert!(matches!(db.write(&b), Err(Error::Invalid(_))));
    write(&mut db, hist(1)).unwrap();
    assert_eq!(db.scan(a, i64::MIN, i64::MAX).unwrap().len(), 1);
}
