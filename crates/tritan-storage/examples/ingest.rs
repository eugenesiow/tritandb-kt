//! Ingest benchmark (M3 gate): durable write throughput per sync mode, bytes written per point
//! (write amplification), on-disk size, and WAL replay time.
//!
//! Data: IoT-like, `devices` series of one table with 6 float fields (1–2 decimals, random
//! walks), 1 s sampling with millisecond jitter, written in batches as a server would.
//!
//! ```text
//! cargo run --release -p tritan-storage --example ingest [devices] [points_per_device] [batch]
//! cargo run --release -p tritan-storage --example ingest open <dir>   # idle RSS after open
//! ```
//!
//! With `TRITAN_KEEP=1` the databases are kept and their directory printed. `TRITAN_SYNC=never`
//! (or `always`, `interval 1s`) runs one sync mode; `TRITAN_CHUNK_ROWS` sets `head_chunk_rows`.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::path::Path;
use std::time::{Duration, Instant};
use tritan_storage::{Batch, ColumnType, Db, Options, SyncMode, Value};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn unit(&mut self) -> f64 {
        (self.next() >> 11) as f64 / (1u64 << 53) as f64
    }
}

const FIELDS: [&str; 6] = ["temp", "humidity", "pressure", "wind", "rain", "solar"];
const T0: i64 = 1_798_416_000_000; // 2026-12-28T00:00:00Z

fn dir_size(p: &Path) -> u64 {
    std::fs::read_dir(p)
        .map(|rd| {
            rd.flatten()
                .map(|e| {
                    let m = e.metadata().unwrap();
                    if m.is_dir() {
                        dir_size(&e.path())
                    } else {
                        m.len()
                    }
                })
                .sum()
        })
        .unwrap_or(0)
}

/// Writes the data set; returns (seconds, stats, db).
fn ingest(dir: &Path, opts: Options, devices: u64, points: u64, batch_size: usize) -> (f64, Db) {
    let _ = std::fs::remove_dir_all(dir);
    let mut db = Db::open_std(dir, opts).unwrap();
    let fields: Vec<(&str, ColumnType)> = FIELDS.iter().map(|f| (*f, ColumnType::F64)).collect();
    db.create_table("weather", &fields).unwrap();
    let ids: Vec<u64> = (0..devices)
        .map(|d| {
            db.series("weather", &[("device", &format!("dev-{d:05}"))])
                .unwrap()
        })
        .collect();
    let mut rng = Rng(0x1234_5678_9ABC_DEF1);
    let mut walk: Vec<[f64; 6]> = (0..devices)
        .map(|_| [20.0, 50.0, 1000.0, 5.0, 0.0, 300.0])
        .collect();
    let mut batch = Batch::new();
    let t = Instant::now();
    for i in 0..points {
        for (d, &id) in ids.iter().enumerate() {
            let ts = T0 + i as i64 * 1000 + (rng.next() % 20) as i64;
            let w = &mut walk[d];
            let vals = (0..6).map(|f| {
                w[f] += (rng.unit() - 0.5) * 0.2;
                let scale = if f % 2 == 0 { 10.0 } else { 100.0 };
                Some(Value::F64((w[f] * scale).round() / scale))
            });
            batch.push_iter(id, ts, vals);
            if batch.len() == batch_size {
                db.write(&batch).unwrap();
                batch.clear();
            }
        }
    }
    db.write(&batch).unwrap();
    db.sync().unwrap();
    (t.elapsed().as_secs_f64(), db)
}

/// Resident set size of this process in KiB, via `ps` (no libc dependency).
fn rss_kib() -> Option<u64> {
    let out = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .ok()?;
    String::from_utf8(out.stdout).ok()?.trim().parse().ok()
}

/// `TRITAN_CHUNK_ROWS` overrides `Options::head_chunk_rows`.
fn chunk_rows() -> usize {
    std::env::var("TRITAN_CHUNK_ROWS")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(Options::default().head_chunk_rows)
}

fn main() {
    let mut args = std::env::args().skip(1).peekable();
    if args.peek().map(String::as_str) == Some("open") {
        let dir = args.nth(1).expect("open <dir>");
        let before = rss_kib();
        let t = Instant::now();
        let db = Db::open_std(&dir, Options::default()).unwrap();
        let open_ms = t.elapsed().as_secs_f64() * 1e3;
        let s = db.stats();
        println!(
            "opened {dir} in {open_ms:.1} ms: {} series, {} blocks; RSS {} KiB before open, {} KiB after",
            s.series,
            s.blocks,
            before.unwrap_or(0),
            rss_kib().unwrap_or(0)
        );
        return;
    }
    let devices: u64 = args.next().map_or(1000, |a| a.parse().unwrap());
    let points: u64 = args.next().map_or(1000, |a| a.parse().unwrap());
    let batch: usize = args.next().map_or(5000, |a| a.parse().unwrap());
    let total = devices * points;
    let base = std::env::temp_dir().join(format!("tritan-ingest-{}", std::process::id()));
    println!(
        "{devices} series x {points} points x 6 float fields = {:.1} M points ({:.1} M values), batches of {batch}",
        total as f64 / 1e6,
        total as f64 * 6.0 / 1e6
    );
    println!(
        "{:<14} {:>12} {:>12} {:>14} {:>14} {:>12}",
        "sync", "points/s", "values/s", "WAL B/point", "write B/point", "disk B/point"
    );
    for (name, sync) in [
        ("always", SyncMode::Always),
        ("interval 1s", SyncMode::Interval(Duration::from_secs(1))),
        ("never", SyncMode::Never),
    ] {
        if std::env::var("TRITAN_SYNC").is_ok_and(|only| only != name) {
            continue;
        }
        let dir = base.join(name.replace(' ', "-"));
        let (secs, db) = ingest(
            &dir,
            Options {
                sync,
                head_chunk_rows: chunk_rows(),
                ..Options::default()
            },
            devices,
            points,
            batch,
        );
        let ingest_stats = db.stats();
        db.close().unwrap();
        let disk = dir_size(&dir);
        println!(
            "{:<14} {:>12.0} {:>12.0} {:>14.1} {:>14.1} {:>12.2}",
            name,
            total as f64 / secs,
            total as f64 * 6.0 / secs,
            ingest_stats.wal_bytes_written as f64 / total as f64,
            (ingest_stats.wal_bytes_written + ingest_stats.segment_bytes_written) as f64
                / total as f64,
            disk as f64 / total as f64,
        );
    }

    // Recovery: leave a full WAL (no checkpoint) and time the reopen.
    let dir = base.join("recovery");
    let opts = Options {
        sync: SyncMode::Never,
        checkpoint_bytes: u64::MAX,
        head_chunk_rows: chunk_rows(),
        ..Options::default()
    };
    let (_, db) = ingest(&dir, opts, devices, points, batch);
    let wal = db.stats().wal_bytes;
    let head = |db: &Db, when: &str| {
        let s = db.stats();
        println!(
            "head {when}: {} unsealed points in {:.1} MB ({:.1} B/point)",
            s.head_rows,
            s.head_bytes as f64 / 1e6,
            s.head_bytes as f64 / s.head_rows.max(1) as f64
        );
    };
    head(&db, "after ingest");
    drop(db); // no close: everything is in the WAL
    let t = Instant::now();
    let db = Db::open_std(&dir, opts).unwrap();
    let secs = t.elapsed().as_secs_f64();
    assert_eq!(db.stats().last_lsn, db.stats().durable_lsn);
    head(&db, "after recovery");
    println!(
        "recovery: replayed {:.1} MB of WAL in {:.2} s ({:.0} MB/s, {:.1} M points/s)",
        wal as f64 / 1e6,
        secs,
        wal as f64 / 1e6 / secs,
        total as f64 / 1e6 / secs
    );
    drop(db);
    if std::env::var_os("TRITAN_KEEP").is_some() {
        println!("kept {}", base.display());
    } else {
        let _ = std::fs::remove_dir_all(&base);
    }
}
