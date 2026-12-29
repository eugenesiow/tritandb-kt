//! M4 gate: latency of a 1-hour query on one series with a cold block cache (each trial reopens
//! the database; the OS page cache is not dropped, which needs root).
//!
//! ```text
//! cargo run --release -p tritan --example cold_query [series] [days] [interval_s]
//! ```

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::time::{Duration, Instant};
use tritan::{Agg, ColumnType, Db, Options, Query, SyncMode, Value};

const T0: i64 = 20_815 * 86_400_000;

/// Builds a query for (host, start).
type MakeQuery = fn(&str, i64) -> Query;

fn main() {
    let mut args = std::env::args().skip(1).map(|a| a.parse::<i64>().unwrap());
    let series = args.next().unwrap_or(200);
    let days = args.next().unwrap_or(1);
    let step = args.next().unwrap_or(10) * 1000;
    let dir = std::env::temp_dir().join(format!("tritan-cold-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let opts = Options {
        sync: SyncMode::Never,
        ..Options::default()
    };

    let t = Instant::now();
    let db = Db::open(&dir, opts).unwrap();
    let fields = [
        ("temp", ColumnType::F64),
        ("hum", ColumnType::F64),
        ("count", ColumnType::I64),
    ];
    db.create_table("m", &fields).unwrap();
    let mut w = db.writer();
    let points = days * 86_400_000 / step;
    let mut rng = 0x2545_F491_4F6C_DD1Du64;
    for p in 0..points {
        for s in 0..series {
            rng ^= rng << 13;
            rng ^= rng >> 7;
            rng ^= rng << 17;
            let host = format!("h{s:04}");
            let jitter = (rng % 1000) as i64;
            let v = [
                Value::F64(((rng >> 8) % 400) as f64 / 10.0),
                Value::F64(((rng >> 20) % 1000) as f64 / 10.0),
                Value::I64(p),
            ];
            w.append("m", &[("host", &host)], T0 + p * step + jitter, &v)
                .unwrap();
        }
        if w.len() >= 10_000 {
            w.commit().unwrap();
        }
    }
    w.commit().unwrap();
    db.close().unwrap();
    let total = series * points;
    println!(
        "{series} series x {points} points x 3 fields ({:.1} M points) loaded in {:.1} s",
        total as f64 / 1e6,
        t.elapsed().as_secs_f64()
    );

    let hour = 3_600_000;
    let queries: [(&str, MakeQuery); 3] = [
        ("raw 1 h, all fields", |h, t| {
            Query::table("m")
                .filter_tag("host", h)
                .time(t..t + 3_600_000)
        }),
        ("1 h in 1-min buckets: avg, max, count", |h, t| {
            Query::table("m")
                .filter_tag("host", h)
                .time(t..t + 3_600_000)
                .bucket(
                    Duration::from_secs(60),
                    [Agg::avg("temp"), Agg::max("hum"), Agg::count("count")],
                )
        }),
        ("1 h aggregate: avg, min, max, time-weighted avg", |h, t| {
            Query::table("m")
                .filter_tag("host", h)
                .time(t..t + 3_600_000)
                .aggregate([
                    Agg::avg("temp"),
                    Agg::min("temp"),
                    Agg::max("temp"),
                    Agg::time_weighted_avg("temp"),
                ])
        }),
    ];
    println!(
        "{:<46} {:>9} {:>9} {:>9} {:>7}",
        "query (cold block cache)", "p50 µs", "p99 µs", "max µs", "rows"
    );
    for (name, make) in queries {
        let mut times = Vec::new();
        let mut rows = 0;
        for trial in 0..50 {
            let db = Db::open(&dir, opts).unwrap();
            let host = format!("h{:04}", (trial * 37) % series);
            let start = T0 + ((trial * 7919) % (days * 24 - 1)) * hour;
            let q = make(&host, start);
            let t = Instant::now();
            let out = db.query(&q).unwrap().collect();
            times.push(t.elapsed().as_secs_f64() * 1e6);
            rows = out.iter().map(|b| b.len()).sum::<usize>();
            drop(db);
        }
        times.sort_by(f64::total_cmp);
        let pct = |p: f64| times[((times.len() - 1) as f64 * p) as usize];
        println!(
            "{name:<46} {:>9.0} {:>9.0} {:>9.0} {rows:>7}",
            pct(0.5),
            pct(0.99),
            pct(1.0)
        );
    }
    let t = Instant::now();
    let db = Db::open(&dir, opts).unwrap();
    println!(
        "open (checkpointed): {:.1} ms",
        t.elapsed().as_secs_f64() * 1e3
    );
    drop(db);
    std::fs::remove_dir_all(&dir).unwrap();
}
