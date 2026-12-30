//! Columnar ingest throughput: `Writer::append_columns` plus one commit per chunk, on
//! generated data (the baseline for the Python binding's `Db.write`, see
//! `crates/tritan-py/bench/overhead.py`, which generates the same rows).
//!
//! ```text
//! cargo run --release -p tritan --example bulk_ingest [series] [days] [interval_s] [chunk_rows]
//! ```

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::time::Instant;
use tritan::{ColumnSlice, ColumnType, Db, FieldColumn, Options, SyncMode};

const T0: i64 = 20_815 * 86_400_000;

fn main() {
    let mut args = std::env::args().skip(1).map(|a| a.parse::<i64>().unwrap());
    let series = args.next().unwrap_or(50);
    let days = args.next().unwrap_or(2);
    let step = args.next().unwrap_or(1) * 1000;
    let chunk = args.next().unwrap_or(100_000) as usize;
    let points = days * 86_400_000 / step;
    let n = (series * points) as usize;

    // Rows in time order, every series at each step. Same formulas as overhead.py.
    let hosts: Vec<String> = (0..series).map(|s| format!("h{s:04}")).collect();
    let (mut ts, mut host, mut temp, mut hum, mut count) = (
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
        Vec::with_capacity(n),
    );
    for i in 0..n as i64 {
        let (p, s) = (i / series, i % series);
        ts.push(T0 + p * step + (i * 31) % 1000);
        host.push(hosts[s as usize].as_str());
        temp.push(((i * 7919) % 400) as f64 / 10.0);
        hum.push(((i * 104_729) % 1000) as f64 / 10.0);
        count.push(p);
    }

    let dir = std::env::temp_dir().join(format!("tritan-bulk-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    let opts = Options {
        sync: SyncMode::Never,
        ..Options::default()
    };
    let db = Db::open(&dir, opts).unwrap();
    db.create_table(
        "m",
        &[
            ("temp", ColumnType::F64),
            ("hum", ColumnType::F64),
            ("count", ColumnType::I64),
        ],
    )
    .unwrap();
    let t = Instant::now();
    let mut w = db.writer();
    for lo in (0..n).step_by(chunk) {
        let hi = (lo + chunk).min(n);
        w.append_columns(
            "m",
            &[("host", &host[lo..hi])],
            &ts[lo..hi],
            &[
                FieldColumn::new("temp", ColumnSlice::F64(&temp[lo..hi])),
                FieldColumn::new("hum", ColumnSlice::F64(&hum[lo..hi])),
                FieldColumn::new("count", ColumnSlice::I64(&count[lo..hi])),
            ],
        )
        .unwrap();
        w.commit().unwrap();
    }
    let secs = t.elapsed().as_secs_f64();
    db.close().unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    println!(
        "rust append_columns: {n} rows x 3 fields in {secs:.2} s = {:.2} M rows/s (chunks of {chunk})",
        n as f64 / secs / 1e6
    );
}
