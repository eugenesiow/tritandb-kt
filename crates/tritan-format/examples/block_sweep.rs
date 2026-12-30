//! Block-size sweep (M2 gate): writes the same synthetic IoT data set with 16, 64 and 256 KB
//! target blocks and reports size, write, scan and query costs for each.
//!
//! Data: Shelburne-like sensor farm. Many devices, 6 float fields with 1–2 decimals (slow random
//! walks), ~1 s sampling with millisecond jitter.
//!
//! ```text
//! cargo run --release -p tritan-format --example block_sweep [devices] [rows_per_device]
//! ```

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::time::Instant;
use tritan_format::cache::BlockCache;
use tritan_format::index::{self, BlockIndex};
use tritan_format::io::StdIo;
use tritan_format::segment::{self, SegmentReader, SegmentWriter};
use tritan_format::{Block, Column, Stats, Values};

const FIELDS: u16 = 6;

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

struct Series {
    ts: Vec<i64>,
    fields: Vec<Vec<f64>>,
}

fn generate(devices: u64, rows: usize) -> Vec<Series> {
    let mut rng = Rng(0x5EED_1234_ABCD_0001);
    (0..devices)
        .map(|_| {
            let mut t = 1_700_000_000_000i64 + (rng.next() % 1000) as i64;
            let ts = (0..rows)
                .map(|_| {
                    t += 1000 + (rng.next() % 21) as i64 - 10;
                    t
                })
                .collect();
            let fields = (0..FIELDS)
                .map(|f| {
                    let scale = if f % 2 == 0 { 10.0 } else { 100.0 };
                    let mut x = 20.0 + rng.unit() * 10.0;
                    (0..rows)
                        .map(|_| {
                            x += (rng.unit() - 0.5) * 0.2;
                            (x * scale).round() / scale
                        })
                        .collect()
                })
                .collect();
            Series { ts, fields }
        })
        .collect()
}

fn block_of(id: u64, s: &Series, range: std::ops::Range<usize>) -> Block {
    Block {
        series_id: id,
        timestamps: s.ts[range.clone()].to_vec(),
        columns: (0..FIELDS)
            .map(|f| Column {
                field_id: f,
                validity: None,
                values: Values::F64(s.fields[f as usize][range.clone()].to_vec()),
            })
            .collect(),
    }
}

fn main() {
    let mut args = std::env::args().skip(1);
    let devices: u64 = args.next().map_or(200, |a| a.parse().unwrap());
    let rows: usize = args.next().map_or(20_000, |a| a.parse().unwrap());
    let data = generate(devices, rows);
    let values = devices as f64 * rows as f64 * (f64::from(FIELDS) + 1.0);
    println!(
        "{devices} devices x {rows} rows x ({FIELDS} fields + ts) = {:.1} M values (raw 8 B each = {:.0} MB)",
        values / 1e6,
        values * 8.0 / 1e6
    );
    println!(
        "{:>7} {:>6} {:>7} {:>8} {:>9} {:>9} {:>10} {:>10} {:>10} {:>10}",
        "target",
        "rows",
        "blocks",
        "B/value",
        "idx KB",
        "write MB/s",
        "scan Mv/s",
        "range µs",
        "nocache µs",
        "agg µs"
    );
    let dir = std::env::temp_dir().join(format!("tritan-block-sweep-{}", std::process::id()));
    for target_kb in [16usize, 64, 256] {
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        // Rows per block from a probe encoding of one 4096-row block.
        let mut probe = Vec::new();
        block_of(0, &data[0], 0..4096.min(rows))
            .encode(&mut probe)
            .unwrap();
        let bytes_per_row = probe.len() as f64 / 4096.min(rows) as f64;
        let rows_per_block = ((target_kb * 1024) as f64 / bytes_per_row) as usize;
        let rows_per_block = rows_per_block.clamp(1, rows);

        // Write: encode + append + fsync + index file.
        let seg = dir.join(segment::file_name(1));
        let t = Instant::now();
        let mut w = SegmentWriter::create(&StdIo, &seg, 1).unwrap();
        // Interleave devices as an ingest buffer flush would.
        let mut start = 0;
        while start < rows {
            let end = (start + rows_per_block).min(rows);
            for (id, s) in data.iter().enumerate() {
                w.append(&block_of(id as u64, s, start..end)).unwrap();
            }
            start = end;
        }
        let entries = w.finish().unwrap();
        let tix = dir.join(index::file_name(1));
        index::write(&StdIo, &tix, &entries).unwrap();
        let write_s = t.elapsed().as_secs_f64();
        let seg_len = std::fs::metadata(&seg).unwrap().len();
        let idx_len = std::fs::metadata(&tix).unwrap().len();

        // Cold-ish full scan: read + verify + decode every block.
        let reader = SegmentReader::open(&StdIo, &seg).unwrap();
        let t = Instant::now();
        let mut checksum = 0.0;
        for e in &entries {
            let b = reader.read_block(e, None).unwrap();
            if let Values::F64(v) = &b.columns[0].values {
                checksum += v[0];
            }
        }
        let scan_s = t.elapsed().as_secs_f64();

        // Warm range query: one field of one device over a random 15-minute window.
        let mut idx = BlockIndex::new();
        idx.extend(index::read(&StdIo, &tix).unwrap());
        let cache = BlockCache::new(32 << 20); // small budget: data set does not fit
        let mut rng = Rng(9);
        let span = data[0].ts[rows - 1] - data[0].ts[0];
        let queries = 2000;
        let run_ranges = |rng: &mut Rng| {
            let mut sum = 0.0;
            for _ in 0..queries {
                let id = rng.next() % devices;
                let t0 = data[id as usize].ts[0] + (rng.unit() * (span - 900_000) as f64) as i64;
                let t1 = t0 + 900_000;
                for e in idx.query(id, t0, t1) {
                    let b = cache
                        .get_or_load((e.file_id, e.offset, 1 << 2), || {
                            reader.read_block(e, Some(&[2]))
                        })
                        .unwrap();
                    let Values::F64(v) = &b.columns[0].values else {
                        unreachable!()
                    };
                    let lo = b.timestamps.partition_point(|&t| t < t0);
                    let hi = b.timestamps.partition_point(|&t| t <= t1);
                    sum += v[lo..hi].iter().sum::<f64>();
                }
            }
            sum
        };
        checksum += run_ranges(&mut rng); // warm the cache
        let t = Instant::now();
        checksum += run_ranges(&mut rng);
        let range_us = t.elapsed().as_secs_f64() * 1e6 / f64::from(queries);

        // Same queries with every block read and decoded (page cache warm, block cache off).
        let t = Instant::now();
        for _ in 0..queries {
            let id = rng.next() % devices;
            let t0 = data[id as usize].ts[0] + (rng.unit() * (span - 900_000) as f64) as i64;
            for e in idx.query(id, t0, t0 + 900_000) {
                checksum += reader.read_block(e, Some(&[2])).unwrap().timestamps[0] as f64;
            }
        }
        let nocache_us = t.elapsed().as_secs_f64() * 1e6 / f64::from(queries);

        // Aggregate over a whole series answered from summaries: no block decoded.
        let t = Instant::now();
        for id in 0..devices {
            let (mut n, mut sum, mut max) = (0u64, 0.0, f64::MIN);
            for e in idx.query(id, i64::MIN, i64::MAX) {
                let s = e.meta.column(3).unwrap().summary;
                if let Stats::F64 {
                    sum: s_sum,
                    max: s_max,
                    ..
                } = s.stats
                {
                    n += u64::from(s.count);
                    sum += s_sum;
                    max = max.max(s_max);
                }
            }
            checksum += sum / n as f64 + max;
        }
        let agg_us = t.elapsed().as_secs_f64() * 1e6 / devices as f64;

        println!(
            "{:>5}KB {:>6} {:>7} {:>8.3} {:>9.1} {:>9.0} {:>10.1} {:>10.1} {:>10.1} {:>10.2}",
            target_kb,
            rows_per_block,
            entries.len(),
            (seg_len + idx_len) as f64 / values,
            idx_len as f64 / 1024.0,
            values * 8.0 / 1e6 / write_s,
            values / 1e6 / scan_s,
            range_us,
            nocache_us,
            agg_us
        );
        std::hint::black_box(checksum);
    }
    let _ = std::fs::remove_dir_all(&dir);
    println!("B/value includes block headers, summaries, CRCs and the index file.");
    println!("write MB/s is raw-equivalent (8 B/value) throughput including encode and fsync.");
}
