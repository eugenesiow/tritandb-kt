//! Loads an InfluxDB line-protocol file (float fields, nanosecond timestamps) into TritanDB and
//! reports ingest rate, disk use and a few query latencies, for side-by-side runs against other
//! databases fed the same file.
//!
//! ```text
//! cargo run --release -p tritan --example line_protocol <file.lp> <db dir> [device]
//! ```
//!
//! Durability: `SyncMode::Interval(1 s)`. Only what this benchmark needs is parsed: one
//! measurement per file, `key=value` tags without escapes, float fields, nanosecond timestamps.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::io::{BufRead, BufReader};
use std::path::Path;
use std::time::{Duration, Instant};
use tritan::{Agg, ColumnType, Db, GroupBy, Options, Query, SyncMode, Value};

fn dir_bytes(p: &Path) -> u64 {
    std::fs::read_dir(p)
        .map(|rd| {
            rd.flatten()
                .map(|e| match e.metadata() {
                    Ok(m) if m.is_dir() => dir_bytes(&e.path()),
                    Ok(m) => m.len(),
                    Err(_) => 0,
                })
                .sum()
        })
        .unwrap_or(0)
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let (file, dir) = (Path::new(&args[0]), Path::new(&args[1]));
    let device = args.get(2).cloned().unwrap_or_else(|| "dev-00042".into());
    let _ = std::fs::remove_dir_all(dir);
    let opts = Options {
        sync: SyncMode::Interval(Duration::from_secs(1)),
        ..Options::default()
    };
    let db = Db::open(dir, opts).unwrap();

    // Read the first line for the schema.
    let mut lines = BufReader::with_capacity(1 << 20, std::fs::File::open(file).unwrap()).lines();
    let first = lines.next().unwrap().unwrap();
    let (head, rest) = first.split_once(' ').unwrap();
    let table = head.split(',').next().unwrap().to_owned();
    let fields: Vec<String> = rest
        .split_once(' ')
        .unwrap()
        .0
        .split(',')
        .map(|kv| kv.split_once('=').unwrap().0.to_owned())
        .collect();
    let defs: Vec<(&str, ColumnType)> = fields
        .iter()
        .map(|f| (f.as_str(), ColumnType::F64))
        .collect();
    db.create_table(&table, &defs).unwrap();

    let t = Instant::now();
    let mut w = db.writer();
    let (mut points, mut values) = (0u64, 0u64);
    let mut row: Vec<Option<Value>> = vec![None; fields.len()];
    for line in std::iter::once(Ok(first)).chain(lines) {
        let line = line.unwrap();
        let (head, rest) = line.split_once(' ').unwrap();
        let (fieldset, ts) = rest.rsplit_once(' ').unwrap();
        let tags: Vec<(&str, &str)> = head
            .split(',')
            .skip(1)
            .map(|kv| kv.split_once('=').unwrap())
            .collect();
        row.iter_mut().for_each(|v| *v = None);
        for kv in fieldset.split(',') {
            let (k, v) = kv.split_once('=').unwrap();
            let i = fields.iter().position(|f| f == k).unwrap();
            row[i] = Some(Value::F64(v.parse().unwrap()));
            values += 1;
        }
        let ts_ms = ts.parse::<i64>().unwrap() / 1_000_000;
        w.append(&table, &tags, ts_ms, &row).unwrap();
        points += 1;
        if w.len() == 5000 {
            w.commit().unwrap();
        }
    }
    w.commit().unwrap();
    db.sync().unwrap();
    let secs = t.elapsed().as_secs_f64();
    println!(
        "ingest: {points} points, {values} values in {secs:.2} s: {:.2} M points/s, {:.1} M values/s (parsing included)",
        points as f64 / secs / 1e6,
        values as f64 / secs / 1e6
    );
    db.close().unwrap();
    let bytes = dir_bytes(dir);
    println!(
        "disk after checkpoint: {:.1} MB, {:.2} B/point, {:.3} B/value",
        bytes as f64 / 1e6,
        bytes as f64 / points as f64,
        bytes as f64 / values as f64
    );

    // Queries on a reopened database (cold block cache for the first run of each).
    let db = Db::open(dir, opts).unwrap();
    let q_all = Query::table(&table).filter_tag("device", &device);
    let whole = q_all
        .clone()
        .aggregate([Agg::count("temperature"), Agg::sum("temperature")])
        .group_by(GroupBy::All);
    let out = db.query(&whole).unwrap().collect();
    println!(
        "sanity {device}: count(temperature) = {:?}, sum(temperature) = {:?}",
        out[0].column("count(temperature)").unwrap().get(0),
        out[0].column("sum(temperature)").unwrap().get(0)
    );
    let t0 = out
        .first()
        .map(|_| db.scan(0, i64::MIN, i64::MAX).unwrap()[0].ts / 3_600_000 * 3_600_000)
        .unwrap();
    let queries = [
        (
            "1 h in 1-min buckets: avg(temperature), one device",
            q_all
                .clone()
                .time(t0..t0 + 3_600_000)
                .bucket(Duration::from_secs(60), [Agg::avg("temperature")]),
        ),
        (
            "1 h raw, one device, all fields",
            q_all.clone().time(t0..t0 + 3_600_000),
        ),
        (
            "max(temperature) per device, 1 h, all devices",
            Query::table(&table)
                .time(t0..t0 + 3_600_000)
                .aggregate([Agg::max("temperature")]),
        ),
    ];
    for (name, q) in &queries {
        let mut times = Vec::new();
        for _ in 0..20 {
            let t = Instant::now();
            let out = db.query(q).unwrap().collect();
            times.push(t.elapsed().as_secs_f64() * 1e6);
            assert!(!out.is_empty());
        }
        let cold = times[0];
        times.sort_by(f64::total_cmp);
        println!(
            "{name:<52} cold {cold:>8.0} µs, warm p50 {:>8.0} µs",
            times[times.len() / 2]
        );
    }
    db.close().unwrap();
}
