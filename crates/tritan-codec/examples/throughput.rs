//! Quick single-threaded throughput and ratio check on synthetic IoT-like data.
//! `cargo run --release -p tritan-codec --example throughput`
//!
//! Synthetic data only: the codec lab (rebuild plan M1) benchmarks real datasets against other
//! implementations.

use std::hint::black_box;
use std::time::Instant;
use tritan_codec::{BitReader, BitWriter, ChimpDecoder, ChimpEncoder, VECTOR_SIZE, alp, int};

const VECTORS: usize = 4096; // 4M values

fn report(name: &str, values: usize, raw_bytes: usize, enc: Vec<u8>, t_enc: f64, t_dec: f64) {
    println!(
        "{name:<28} {:>6.2} bits/value  encode {:>7.0} M values/s  decode {:>7.0} M values/s",
        enc.len() as f64 * 8.0 / values as f64,
        values as f64 / t_enc / 1e6,
        values as f64 / t_dec / 1e6,
    );
    let _ = raw_bytes;
}

fn main() {
    let n = VECTORS * VECTOR_SIZE;
    let mut x = 0x9E37_79B9_7F4A_7C15u64;
    let mut rnd = move || {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        x
    };
    let ts: Vec<i64> = (0..n as i64)
        .map(|i| 1_700_000_000_000 + i * 1000 + (rnd() % 20) as i64)
        .collect();
    let mut level = 20.0f64;
    let temps: Vec<f64> = (0..n)
        .map(|_| {
            level += ((rnd() % 21) as f64 - 10.0) / 100.0;
            (level * 10.0).round() / 10.0 // one decimal place, like a sensor
        })
        .collect();

    // int (delta + FOR + FastLanes) on jittered ms timestamps
    let t = Instant::now();
    let mut buf = Vec::new();
    for c in ts.chunks(VECTOR_SIZE) {
        int::encode(c, &mut buf);
    }
    let te = t.elapsed().as_secs_f64();
    let t = Instant::now();
    let mut out = Vec::with_capacity(n);
    let mut pos = 0;
    while pos < buf.len() {
        pos += int::decode(&buf[pos..], &mut out).expect("decode");
    }
    let td = t.elapsed().as_secs_f64();
    assert_eq!(out, ts);
    report("int: jittered ms timestamps", n, n * 8, buf, te, td);

    // ALP on 1-decimal sensor values
    let t = Instant::now();
    let mut buf = Vec::new();
    for c in temps.chunks(VECTOR_SIZE) {
        alp::encode(c, &mut buf);
    }
    let te = t.elapsed().as_secs_f64();
    let t = Instant::now();
    let mut out = Vec::with_capacity(n);
    let mut pos = 0;
    while pos < buf.len() {
        pos += alp::decode(&buf[pos..], &mut out).expect("decode");
    }
    let td = t.elapsed().as_secs_f64();
    assert!(
        out.iter()
            .zip(&temps)
            .all(|(a, b)| a.to_bits() == b.to_bits())
    );
    report("alp: 1-decimal sensor floats", n, n * 8, buf, te, td);

    // The same, as 8192-value block columns: one first-level search per column.
    let t = Instant::now();
    let mut buf = Vec::new();
    for c in temps.chunks(8 * VECTOR_SIZE) {
        alp::encode_column(c, &mut buf);
    }
    let te = t.elapsed().as_secs_f64();
    let t = Instant::now();
    let mut out = Vec::with_capacity(n);
    let mut pos = 0;
    while pos < buf.len() {
        pos += alp::decode(&buf[pos..], &mut out).expect("decode");
    }
    let td = t.elapsed().as_secs_f64();
    assert!(
        out.iter()
            .zip(&temps)
            .all(|(a, b)| a.to_bits() == b.to_bits())
    );
    report("alp: same, 8192-value columns", n, n * 8, buf, te, td);

    // Chimp (head codec) on the same floats
    let t = Instant::now();
    let mut w = BitWriter::with_capacity(n);
    let mut enc = ChimpEncoder::new();
    for &v in &temps {
        enc.encode_f64(&mut w, v);
    }
    let buf = w.finish();
    let te = t.elapsed().as_secs_f64();
    let t = Instant::now();
    let mut r = BitReader::new(&buf);
    let mut dec = ChimpDecoder::new();
    let mut sum = 0.0;
    for _ in 0..n {
        sum += dec.decode_f64(&mut r).expect("decode");
    }
    let td = t.elapsed().as_secs_f64();
    black_box(sum);
    report("chimp: 1-decimal sensor floats", n, n * 8, buf, te, td);
}
