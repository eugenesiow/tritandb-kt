//! Integration tests for tritan-format: round trips, summaries against brute force, invalid
//! input, corruption detection, segment scan and resync, index rebuild and lookup, manifest,
//! cache, and decoder fuzzing (garbage and mutations never panic).

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use tritan_format::cache::BlockCache;
use tritan_format::index::{self, BlockIndex, IndexEntry};
use tritan_format::io::StdIo;
use tritan_format::manifest::{FileEntry, FileKind, Manifest};
use tritan_format::segment::{self, SegmentReader, SegmentWriter};
use tritan_format::{Block, Buckets, Column, FormatError, Histogram, Stats, Values, block};

struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

struct TempDir(PathBuf);
impl TempDir {
    fn new() -> Self {
        static N: AtomicU32 = AtomicU32::new(0);
        let p = std::env::temp_dir().join(format!(
            "tritan-format-test-{}-{}",
            std::process::id(),
            N.fetch_add(1, Ordering::Relaxed)
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        TempDir(p)
    }
}
impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Values equality that treats floats bit-exactly (NaN == NaN, -0.0 != 0.0).
fn same_values(a: &Values, b: &Values) -> bool {
    match (a, b) {
        (Values::F64(x), Values::F64(y)) => {
            x.len() == y.len() && x.iter().zip(y).all(|(p, q)| p.to_bits() == q.to_bits())
        }
        (Values::Histogram(x), Values::Histogram(y)) => {
            let bits = |h: &Histogram| {
                (
                    h.sum.to_bits(),
                    h.min.to_bits(),
                    h.max.to_bits(),
                    h.zero_threshold.to_bits(),
                )
            };
            x.len() == y.len()
                && x.iter().zip(y).all(|(p, q)| {
                    bits(p) == bits(q)
                        && (p.scale, p.count, p.zero_count, &p.positive, &p.negative)
                            == (q.scale, q.count, q.zero_count, &q.positive, &q.negative)
                })
        }
        _ => a == b,
    }
}

/// A stream of `k` histograms: mostly growing counts, with scale changes, resets, stale
/// markers, empty sides and extreme values.
fn random_histograms(rng: &mut Rng, k: usize) -> Vec<Histogram> {
    let mut h = Histogram::default();
    let mut out = Vec::with_capacity(k);
    for _ in 0..k {
        match rng.below(20) {
            0 => {
                out.push(Histogram::stale());
                continue;
            }
            1 => h = Histogram::default(), // reset
            2 => {
                // Coarser: merge pairs.
                if h.scale > tritan_format::histogram::MIN_SCALE {
                    h.scale -= 1;
                    h.positive = h.positive.downscale(1);
                    h.negative = h.negative.downscale(1);
                }
            }
            3 => h.scale = (rng.below(31) as i8) - 10,
            _ => {}
        }
        let grow = |b: &mut Buckets, rng: &mut Rng| {
            if b.counts.is_empty() {
                b.offset = rng.below(200) as i32 - 100;
                b.counts = vec![0; rng.below(12) as usize];
            }
            for c in &mut b.counts {
                *c += rng.below(5);
            }
        };
        grow(&mut h.positive, rng);
        if rng.below(3) == 0 {
            grow(&mut h.negative, rng);
        }
        h.zero_count += rng.below(3);
        h.zero_threshold = [0.0, 1e-128, 0.001][rng.below(3) as usize];
        h.count = h.zero_count
            + h.positive.counts.iter().sum::<u64>()
            + h.negative.counts.iter().sum::<u64>();
        h.sum = match rng.below(30) {
            0 => f64::NAN,
            1 => f64::INFINITY,
            _ => h.count as f64 * 1.5,
        };
        (h.min, h.max) = if rng.below(4) == 0 {
            (f64::NAN, f64::NAN)
        } else {
            (-3.25, 1e9)
        };
        let mut x = h.clone();
        if rng.below(40) == 0 {
            x.count = u64::MAX; // not a real sum of buckets, but must survive
        }
        out.push(x);
    }
    out
}

fn assert_same_block(a: &Block, b: &Block) {
    assert_eq!(a.series_id, b.series_id);
    assert_eq!(a.timestamps, b.timestamps);
    assert_eq!(a.columns.len(), b.columns.len());
    for (x, y) in a.columns.iter().zip(&b.columns) {
        assert_eq!(x.field_id, y.field_id);
        // An all-true bitmap is dropped on encode.
        let norm = |v: &Option<Vec<bool>>| v.clone().filter(|v| v.iter().any(|&b| !b));
        assert_eq!(norm(&x.validity), norm(&y.validity), "field {}", x.field_id);
        assert!(same_values(&x.values, &y.values), "field {}", x.field_id);
    }
}

/// Index entry equality via their encoding (summaries may hold NaN, which `==` rejects).
fn assert_same_entries(a: &[IndexEntry], b: &[IndexEntry]) {
    assert_eq!(index::encode(a).unwrap(), index::encode(b).unwrap());
}

fn validity(rng: &mut Rng, n: usize, pct_null: u64) -> Option<Vec<bool>> {
    if pct_null == 0 {
        return None;
    }
    Some((0..n).map(|_| rng.below(100) >= pct_null).collect())
}

/// A block with every column type, random nulls, and awkward values.
fn random_block(rng: &mut Rng, series_id: u64, t0: i64, n: usize) -> Block {
    let mut t = t0;
    let timestamps: Vec<i64> = (0..n)
        .map(|_| {
            t += match rng.below(10) {
                0 => 0, // duplicate timestamp
                1 => rng.below(1 << 40) as i64,
                _ => 1000 + rng.below(20) as i64,
            };
            t
        })
        .collect();
    let mut columns = Vec::new();
    let specials = [
        f64::NAN,
        -0.0,
        0.0,
        f64::INFINITY,
        f64::NEG_INFINITY,
        f64::MIN_POSITIVE,
        1e300,
    ];
    for (field_id, pct) in [(0u16, 0u64), (1, 30), (2, 100), (3, 5)] {
        let v = validity(rng, n, pct);
        let k = v.as_ref().map_or(n, |v| v.iter().filter(|&&b| b).count());
        let floats: Vec<f64> = (0..k)
            .map(|i| match rng.below(50) {
                0 => specials[rng.below(specials.len() as u64) as usize],
                1 => f64::from_bits(rng.next()),
                _ => (20.0 + (i as f64 * 0.01).sin() * 5.0 * 10.0).round() / 10.0,
            })
            .collect();
        columns.push(Column {
            field_id,
            validity: v,
            values: Values::F64(floats),
        });
    }
    let v = validity(rng, n, 20);
    let k = v.as_ref().map_or(n, |v| v.iter().filter(|&&b| b).count());
    let ints: Vec<i64> = (0..k)
        .map(|_| match rng.below(30) {
            0 => i64::MIN,
            1 => i64::MAX,
            2 => rng.next() as i64,
            _ => rng.below(1000) as i64 - 500,
        })
        .collect();
    columns.push(Column {
        field_id: 10,
        validity: v,
        values: Values::I64(ints),
    });
    let v = validity(rng, n, 10);
    let k = v.as_ref().map_or(n, |v| v.iter().filter(|&&b| b).count());
    columns.push(Column {
        field_id: 20,
        validity: v,
        values: Values::Bool((0..k).map(|_| rng.below(3) == 0).collect()),
    });
    let v = validity(rng, n, 50);
    let k = v.as_ref().map_or(n, |v| v.iter().filter(|&&b| b).count());
    let words = ["", "ok", "warn", "ünïcødé", "error: disk full"];
    columns.push(Column {
        field_id: 30,
        validity: v,
        values: Values::Str(
            (0..k)
                .map(|_| words[rng.below(5) as usize].to_owned())
                .collect(),
        ),
    });
    let v = validity(rng, n, 15);
    let k = v.as_ref().map_or(n, |v| v.iter().filter(|&&b| b).count());
    columns.push(Column {
        field_id: 40,
        validity: v,
        values: Values::Histogram(random_histograms(rng, k)),
    });
    Block {
        series_id,
        timestamps,
        columns,
    }
}

fn encode(b: &Block) -> Vec<u8> {
    let mut out = Vec::new();
    b.encode(&mut out).unwrap();
    out
}

#[test]
fn block_round_trip() {
    let mut rng = Rng(0x9E37_79B9_7F4A_7C15);
    for n in [1, 2, 7, 1023, 1024, 1025, 3000, 5000] {
        for _ in 0..3 {
            let (id, t0) = (rng.next(), rng.next() as i64 >> 2);
            let b = random_block(&mut rng, id, t0, n);
            let bytes = encode(&b);
            let meta = block::verify(&bytes).unwrap();
            assert_eq!(meta.total_len as usize, bytes.len());
            assert_eq!(meta.n_rows as usize, n);
            assert_same_block(&b, &Block::decode(&bytes).unwrap());
        }
    }
}

#[test]
fn block_projection() {
    let mut rng = Rng(7);
    let b = random_block(&mut rng, 1, 0, 2000);
    let bytes = encode(&b);
    let p = Block::decode_projected(&bytes, Some(&[10, 30, 999])).unwrap();
    assert_eq!(p.timestamps, b.timestamps);
    assert_eq!(
        p.columns.iter().map(|c| c.field_id).collect::<Vec<_>>(),
        [10, 30]
    );
    assert_eq!(p.column(10), b.column(10));
    assert_eq!(p.column(30), b.column(30));
    let none = Block::decode_projected(&bytes, Some(&[])).unwrap();
    assert!(none.columns.is_empty());
}

#[test]
fn block_without_columns() {
    let b = Block {
        series_id: 3,
        timestamps: vec![5, 5, 9],
        columns: vec![],
    };
    let bytes = encode(&b);
    assert_same_block(&b, &Block::decode(&bytes).unwrap());
}

#[test]
fn summaries_match_brute_force() {
    let mut rng = Rng(42);
    for _ in 0..20 {
        let n = 1 + rng.below(3000) as usize;
        let b = random_block(&mut rng, 1, -(1 << 50), n);
        let meta = block::verify(&encode(&b)).unwrap();
        for c in &b.columns {
            let s = meta.column(c.field_id).unwrap().summary;
            let ts: Vec<i64> = match &c.validity {
                Some(v) => b
                    .timestamps
                    .iter()
                    .zip(v)
                    .filter(|(_, ok)| **ok)
                    .map(|(t, _)| *t)
                    .collect(),
                None => b.timestamps.clone(),
            };
            assert_eq!(s.count as usize, ts.len());
            assert_eq!(
                (s.t_first, s.t_last),
                (
                    ts.first().copied().unwrap_or(0),
                    ts.last().copied().unwrap_or(0)
                )
            );
            match (&c.values, s.stats) {
                (
                    Values::F64(v),
                    Stats::F64 {
                        nans,
                        sum,
                        min,
                        max,
                        first,
                        last,
                        t_min,
                        t_max,
                        integral,
                        increase,
                    },
                ) => {
                    // Brute force: restarts from zero, pairs with a NaN skipped.
                    let binc: f64 = v
                        .windows(2)
                        .filter(|w| !w[0].is_nan() && !w[1].is_nan())
                        .map(|w| if w[1] >= w[0] { w[1] - w[0] } else { w[1] })
                        .sum();
                    assert!(
                        increase == binc || (increase.is_nan() && binc.is_nan()),
                        "increase {increase} != {binc}"
                    );
                    let ok: Vec<(usize, f64)> = v
                        .iter()
                        .copied()
                        .enumerate()
                        .filter(|(_, x)| !x.is_nan())
                        .collect();
                    assert_eq!(nans as usize, v.len() - ok.len());
                    let bsum: f64 = ok.iter().map(|p| p.1).sum();
                    assert_eq!(sum.to_bits(), bsum.to_bits());
                    if ok.is_empty() {
                        assert!(min.is_nan() && max.is_nan());
                    } else {
                        let bmin = ok.iter().map(|p| p.1).fold(f64::INFINITY, f64::min);
                        let bmax = ok.iter().map(|p| p.1).fold(f64::NEG_INFINITY, f64::max);
                        assert_eq!(min, bmin);
                        assert_eq!(max, bmax);
                        assert_eq!(t_min, ts[ok.iter().find(|p| p.1 == bmin).unwrap().0]);
                        assert_eq!(t_max, ts[ok.iter().find(|p| p.1 == bmax).unwrap().0]);
                    }
                    let bits = |x: Option<&f64>| x.copied().unwrap_or(f64::NAN).to_bits();
                    assert_eq!(first.to_bits(), bits(v.first()));
                    assert_eq!(last.to_bits(), bits(v.last()));
                    let mut bint = 0.0;
                    for i in 0..v.len().saturating_sub(1) {
                        if !v[i].is_nan() {
                            bint += v[i] * (i128::from(ts[i + 1]) - i128::from(ts[i])) as f64;
                        }
                    }
                    assert_eq!(integral.to_bits(), bint.to_bits());
                }
                (
                    Values::I64(v),
                    Stats::I64 {
                        sum,
                        min,
                        max,
                        first,
                        last,
                        t_min,
                        t_max,
                        ..
                    },
                ) => {
                    assert_eq!(sum, v.iter().map(|&x| i128::from(x)).sum::<i128>());
                    if let (Some(&bmin), Some(&bmax)) = (v.iter().min(), v.iter().max()) {
                        assert_eq!((min, max), (bmin, bmax));
                        assert_eq!(t_min, ts[v.iter().position(|&x| x == bmin).unwrap()]);
                        assert_eq!(t_max, ts[v.iter().position(|&x| x == bmax).unwrap()]);
                        assert_eq!((first, last), (v[0], v[v.len() - 1]));
                    }
                }
                (Values::Bool(v), Stats::Bool { trues, .. }) => {
                    assert_eq!(trues as usize, v.iter().filter(|&&b| b).count());
                }
                (Values::Str(_), Stats::Str) => {}
                (Values::Histogram(v), Stats::Histogram(h)) => {
                    let live: Vec<&Histogram> = v.iter().filter(|h| !h.is_stale()).collect();
                    assert_eq!(h.stale as usize, v.len() - live.len());
                    let same =
                        |a: f64, b: f64| a.to_bits() == b.to_bits() || (a.is_nan() && b.is_nan());
                    let csum: f64 = live.iter().map(|h| h.count as f64).sum();
                    let ssum: f64 = live.iter().map(|h| h.sum).sum();
                    assert!(same(h.count_sum, csum) && same(h.sum_sum, ssum));
                    // Brute force: consecutive non-stale pairs, a fall in count restarts.
                    let (mut cinc, mut sinc) = (0.0, 0.0);
                    for w in v.windows(2) {
                        if w[0].is_stale() || w[1].is_stale() {
                            continue;
                        }
                        if w[1].count < w[0].count {
                            (cinc, sinc) = (cinc + w[1].count as f64, sinc + w[1].sum);
                        } else {
                            cinc += (w[1].count - w[0].count) as f64;
                            sinc += w[1].sum - w[0].sum;
                        }
                    }
                    assert!(same(h.count_increase, cinc), "{} {cinc}", h.count_increase);
                    assert!(same(h.sum_increase, sinc), "{} {sinc}", h.sum_increase);
                    let lo = live
                        .iter()
                        .map(|h| h.min)
                        .filter(|x| !x.is_nan())
                        .reduce(f64::min);
                    let hi = live
                        .iter()
                        .map(|h| h.max)
                        .filter(|x| !x.is_nan())
                        .reduce(f64::max);
                    assert!(same(h.min, lo.unwrap_or(f64::NAN)));
                    assert!(same(h.max, hi.unwrap_or(f64::NAN)));
                    if let (Some(f), Some(l)) = (v.first(), v.last()) {
                        assert_eq!((h.first_count, h.last_count), (f.count, l.count));
                        assert_eq!(h.first_sum.to_bits(), f.sum.to_bits());
                        assert_eq!(h.last_sum.to_bits(), l.sum.to_bits());
                    }
                }
                other => panic!("summary type mismatch: {other:?}"),
            }
        }
    }
}

#[test]
fn invalid_blocks_rejected() {
    let col = |validity, values| Column {
        field_id: 1,
        validity,
        values,
    };
    let cases = [
        Block {
            series_id: 1,
            timestamps: vec![],
            columns: vec![],
        },
        Block {
            series_id: 1,
            timestamps: vec![2, 1],
            columns: vec![],
        },
        Block {
            series_id: 1,
            timestamps: vec![1, 2],
            columns: vec![col(None, Values::I64(vec![1]))],
        },
        Block {
            series_id: 1,
            timestamps: vec![1, 2],
            columns: vec![col(Some(vec![true]), Values::I64(vec![1]))],
        },
        Block {
            series_id: 1,
            timestamps: vec![1, 2],
            columns: vec![col(Some(vec![true, false]), Values::I64(vec![1, 2]))],
        },
        Block {
            series_id: 1,
            timestamps: vec![1, 2],
            columns: vec![
                col(None, Values::I64(vec![1, 2])),
                col(None, Values::Bool(vec![true, false])),
            ],
        },
    ];
    for b in cases {
        let mut out = Vec::new();
        assert!(
            matches!(b.encode(&mut out), Err(FormatError::Invalid(_))),
            "{b:?}"
        );
    }
}

#[test]
fn every_bit_flip_is_detected() {
    let mut rng = Rng(99);
    let b = random_block(&mut rng, 5, 1000, 40);
    let bytes = encode(&b);
    for bit in 0..bytes.len() * 8 {
        let mut m = bytes.clone();
        m[bit / 8] ^= 1 << (bit % 8);
        assert!(Block::decode(&m).is_err(), "flip of bit {bit} not detected");
        assert!(block::verify(&m).is_err());
    }
}

#[test]
fn block_decoder_survives_garbage_and_mutation() {
    let mut rng = Rng(1234);
    let good = encode(&random_block(&mut rng, 5, 0, 1500));
    for i in 0..3000 {
        let mut m = good.clone();
        match i % 4 {
            0 => {
                for _ in 0..1 + rng.below(8) {
                    let at = rng.below(m.len() as u64) as usize;
                    m[at] = rng.next() as u8;
                }
            }
            1 => m.truncate(rng.below(m.len() as u64) as usize),
            2 => m = (0..rng.below(4096)).map(|_| rng.next() as u8).collect(),
            _ => {
                // Garbage with a valid header prefix, to reach deeper than the magic check.
                let keep = rng.below(200) as usize;
                for b in m.iter_mut().skip(keep) {
                    *b = rng.next() as u8;
                }
            }
        }
        let _ = Block::decode(&m);
        let _ = block::verify(&m);
        // Meta decoding is CRC-free (the index relies on it): it must also never panic.
        let _ = tritan_format::BlockMeta::decode(&m);
    }
}

fn write_segment(dir: &TempDir, file_id: u32, blocks: &[Block]) -> (PathBuf, Vec<IndexEntry>) {
    let path = dir.0.join(segment::file_name(file_id));
    let mut w = SegmentWriter::create(&StdIo, &path, file_id).unwrap();
    for b in blocks {
        w.append(b).unwrap();
    }
    (path, w.finish().unwrap())
}

#[test]
fn segment_write_read_scan() {
    let dir = TempDir::new();
    let mut rng = Rng(5);
    let blocks: Vec<Block> = (0..20)
        .map(|i| {
            let n = 1 + rng.below(2500) as usize;
            random_block(&mut rng, i % 4, i as i64 * 10_000_000, n)
        })
        .collect();
    let (path, entries) = write_segment(&dir, 7, &blocks);
    assert!(
        SegmentWriter::create(&StdIo, &path, 7).is_err(),
        "create must not clobber"
    );
    let r = SegmentReader::open(&StdIo, &path).unwrap();
    assert_eq!(r.file_id(), 7);
    for (b, e) in blocks.iter().zip(&entries) {
        assert_same_block(b, &r.read_block(e, None).unwrap());
    }
    let scan = r.scan().unwrap();
    assert_same_entries(&scan.entries, &entries);
    assert!(scan.corrupt.is_empty());
    assert!(!scan.has_torn_tail());
    assert_eq!(scan.valid_len, r.len());
    assert_same_entries(&index::rebuild(&StdIo, &path).unwrap().entries, &entries);
}

#[test]
fn segment_scan_skips_corruption_and_finds_torn_tail() {
    let dir = TempDir::new();
    let mut rng = Rng(6);
    let blocks: Vec<Block> = (0..10)
        .map(|i| random_block(&mut rng, i, 0, 300 + i as usize * 50))
        .collect();
    let (path, entries) = write_segment(&dir, 1, &blocks);
    let mut bytes = std::fs::read(&path).unwrap();
    // Corrupt one byte in the middle of block 3 and the magic of block 6.
    let mid = entries[3].offset as usize + entries[3].meta.total_len as usize / 2;
    bytes[mid] ^= 0x40;
    bytes[entries[6].offset as usize] ^= 0xFF;
    // Tear the last block.
    let last = &entries[9];
    bytes.truncate(last.offset as usize + last.meta.total_len as usize / 3);
    std::fs::write(&path, &bytes).unwrap();

    let scan = SegmentReader::open(&StdIo, &path).unwrap().scan().unwrap();
    let expect: Vec<_> = entries
        .iter()
        .enumerate()
        .filter(|(i, _)| ![3, 6, 9].contains(i))
        .map(|(_, e)| e.clone())
        .collect();
    assert_same_entries(&scan.entries, &expect);
    let range = |i: usize| entries[i].offset..entries[i + 1].offset;
    assert_eq!(scan.corrupt, vec![range(3), range(6)]);
    assert!(scan.has_torn_tail());
    assert_eq!(scan.valid_len, last.offset);
    // A read through a stale index entry reports corruption, never panics.
    let r = SegmentReader::open(&StdIo, &path).unwrap();
    assert!(r.read_block(&entries[3], None).is_err());
    assert!(r.read_block(last, None).is_err());
}

#[test]
fn segment_scan_of_garbage_never_panics() {
    let dir = TempDir::new();
    let mut rng = Rng(77);
    let blocks: Vec<Block> = (0..4).map(|i| random_block(&mut rng, i, 0, 200)).collect();
    let (path, _) = write_segment(&dir, 2, &blocks);
    let good = std::fs::read(&path).unwrap();
    for _ in 0..200 {
        let mut m = good.clone();
        for _ in 0..1 + rng.below(20) {
            let at = 16 + rng.below((m.len() - 16) as u64) as usize;
            m[at] = rng.next() as u8;
        }
        m.truncate(16 + rng.below((m.len() - 15) as u64) as usize);
        std::fs::write(&path, &m).unwrap();
        let scan = SegmentReader::open(&StdIo, &path).unwrap().scan().unwrap();
        assert!(scan.valid_len <= scan.file_len);
    }
    std::fs::write(&path, b"TRSG garbage").unwrap();
    assert!(SegmentReader::open(&StdIo, &path).is_err());
}

#[test]
fn index_file_round_trip_and_corruption() {
    let dir = TempDir::new();
    let mut rng = Rng(8);
    let blocks: Vec<Block> = (0..12)
        .map(|i| random_block(&mut rng, i % 3, i as i64 * 1000, 100))
        .collect();
    let (seg, entries) = write_segment(&dir, 3, &blocks);
    let tix = dir.0.join(index::file_name(3));
    index::write(&StdIo, &tix, &entries).unwrap();
    assert_same_entries(&index::read(&StdIo, &tix).unwrap(), &entries);
    assert_same_entries(&index::rebuild(&StdIo, &seg).unwrap().entries, &entries); // rebuildable from segment alone
    let bytes = index::encode(&entries).unwrap();
    assert!(
        index::decode(&index::encode(&[]).unwrap())
            .unwrap()
            .is_empty()
    );
    for bit in (0..bytes.len() * 8).step_by(7) {
        let mut m = bytes.clone();
        m[bit / 8] ^= 1 << (bit % 8);
        assert!(index::decode(&m).is_err(), "flip of bit {bit} not detected");
    }
    for _ in 0..2000 {
        let mut m = bytes.clone();
        m.truncate(rng.below(m.len() as u64 + 1) as usize);
        if !m.is_empty() && rng.below(2) == 0 {
            let at = rng.below(m.len() as u64) as usize;
            m[at] = rng.next() as u8;
        }
        let _ = index::decode(&m);
        let g: Vec<u8> = (0..rng.below(512)).map(|_| rng.next() as u8).collect();
        let _ = index::decode(&g);
    }
}

#[test]
fn block_index_query_matches_brute_force() {
    let dir = TempDir::new();
    let mut rng = Rng(11);
    // Overlapping, out-of-order blocks (late data) across two segments.
    let mut all = Vec::new();
    for file_id in 0..2 {
        let blocks: Vec<Block> = (0..40)
            .map(|_| {
                let (s, t, n) = (
                    rng.below(3),
                    rng.below(1_000_000) as i64,
                    1 + rng.below(30) as usize,
                );
                random_block(&mut rng, s, t, n)
            })
            .collect();
        let (_, entries) = write_segment(&dir, file_id, &blocks);
        all.extend(entries);
    }
    let mut idx = BlockIndex::new();
    let (a, b) = all.split_at(37);
    idx.extend(b.iter().cloned());
    idx.extend(a.iter().cloned());
    assert_eq!(idx.len(), all.len());
    for _ in 0..2000 {
        let s = rng.below(4);
        let t0 = rng.below(1_200_000) as i64 - 100_000;
        let t1 = t0 + rng.below(300_000) as i64;
        let mut got: Vec<_> = idx
            .query(s, t0, t1)
            .map(|e| (e.file_id, e.offset))
            .collect();
        let mut want: Vec<_> = all
            .iter()
            .filter(|e| e.meta.series_id == s && e.meta.t_min <= t1 && e.meta.t_max >= t0)
            .map(|e| (e.file_id, e.offset))
            .collect();
        let sorted = idx
            .query(s, t0, t1)
            .map(|e| e.meta.t_min)
            .collect::<Vec<_>>();
        assert!(sorted.windows(2).all(|w| w[0] <= w[1]));
        got.sort_unstable();
        want.sort_unstable();
        assert_eq!(got, want, "series {s} [{t0}, {t1}]");
    }
    assert_eq!(idx.query(99, i64::MIN, i64::MAX).count(), 0);
    assert_eq!(
        idx.query(0, i64::MIN, i64::MAX).count(),
        idx.blocks(0).len()
    );
}

#[test]
fn manifest_round_trip_and_corruption() {
    let dir = TempDir::new();
    assert_eq!(Manifest::load(&StdIo, &dir.0).unwrap(), None);
    let m = Manifest {
        generation: 42,
        wal_lsn: 1 << 40,
        partition_floor: -3,
        files: vec![
            FileEntry {
                kind: FileKind::Segment,
                file_id: 1,
                partition: 20_000,
                len: 123_456,
            },
            FileEntry {
                kind: FileKind::Index,
                file_id: 1,
                partition: 20_000,
                len: 789,
            },
            FileEntry {
                kind: FileKind::Catalog,
                file_id: 9,
                partition: 0,
                len: 5,
            },
        ],
    };
    m.store(&StdIo, &dir.0).unwrap();
    assert_eq!(Manifest::load(&StdIo, &dir.0).unwrap(), Some(m.clone()));
    assert!(!dir.0.join("MANIFEST.tmp").exists());
    let next = Manifest {
        generation: 43,
        ..Manifest::default()
    };
    next.store(&StdIo, &dir.0).unwrap();
    assert_eq!(Manifest::load(&StdIo, &dir.0).unwrap(), Some(next));
    assert_eq!(m.files[0].file_name(), "seg-00000001.tsb");
    assert_eq!(m.files[1].file_name(), "seg-00000001.tix");
    assert_eq!(m.files[2].file_name(), "catalog-00000009.cat");
    assert_eq!(m.files[2].file_name(), "catalog-00000009.cat");

    let bytes = m.encode();
    for bit in 0..bytes.len() * 8 {
        let mut x = bytes.clone();
        x[bit / 8] ^= 1 << (bit % 8);
        assert!(
            Manifest::decode(&x).is_err(),
            "flip of bit {bit} not detected"
        );
    }
    for len in 0..bytes.len() {
        assert!(Manifest::decode(&bytes[..len]).is_err());
    }
    std::fs::write(dir.0.join("MANIFEST"), &bytes[..bytes.len() - 1]).unwrap();
    assert!(
        Manifest::load(&StdIo, &dir.0).is_err(),
        "corrupt manifest must be an error, not None"
    );
}

#[test]
fn cache_keys_projections_apart() {
    use tritan_format::cache::{ALL_COLUMNS, column_mask};
    assert_eq!(column_mask(&[]), 0);
    assert_eq!(column_mask(&[0, 2]), 0b101);
    assert_eq!(column_mask(&[62]), 1 << 62);
    assert_eq!(column_mask(&[1, 63]), ALL_COLUMNS); // does not fit: the whole block
    let mut rng = Rng(4);
    let block = random_block(&mut rng, 1, 0, 100);
    let cache = BlockCache::new(1 << 20);
    cache
        .get_or_load((0, 0, ALL_COLUMNS), || Ok(block.clone()))
        .unwrap();
    cache
        .get_or_load((0, 0, 0b1), || Ok(block.clone()))
        .unwrap();
    assert_eq!((cache.stats().entries, cache.stats().misses), (2, 2));
    cache.invalidate_file(0);
    assert_eq!(cache.stats().entries, 0);
}

#[test]
fn cache_respects_capacity_and_lru() {
    let mut rng = Rng(3);
    let blocks: Vec<Block> = (0..10).map(|i| random_block(&mut rng, i, 0, 500)).collect();
    let size = blocks.iter().map(Block::heap_size).max().unwrap();
    let cache = BlockCache::new(size * 3);
    let get = |i: usize| {
        cache
            .get_or_load((0, i as u64, 0), || Ok(blocks[i].clone()))
            .unwrap()
    };
    for i in 0..10 {
        get(i);
        assert!(cache.stats().used <= size * 3);
    }
    let before = cache.stats();
    assert!(before.entries <= 3);
    get(9); // most recent: hit
    assert_eq!(cache.stats().hits, before.hits + 1);
    get(0); // evicted long ago: miss
    assert_eq!(cache.stats().misses, before.misses + 1);
    // Errors are returned and not cached.
    assert!(
        cache
            .get_or_load((1, 0, 0), || Err(FormatError::Corrupt("x")))
            .is_err()
    );
    assert!(
        cache
            .get_or_load((1, 0, 0), || Ok(blocks[0].clone()))
            .is_ok()
    );
    // Oversized blocks bypass the cache.
    let tiny = BlockCache::new(1);
    tiny.get_or_load((0, 0, 0), || Ok(blocks[0].clone()))
        .unwrap();
    assert_eq!(tiny.stats().entries, 0);
    cache.invalidate_file(0);
    assert!(cache.stats().entries <= 1);
    cache.invalidate_file(1);
    assert_eq!(
        cache.stats(),
        tritan_format::cache::CacheStats {
            used: 0,
            entries: 0,
            ..cache.stats()
        }
    );
}

#[test]
fn sharded_cache_keeps_budget_and_hits() {
    let mut rng = Rng(5);
    let blocks: Vec<Block> = (0..64).map(|i| random_block(&mut rng, i, 0, 500)).collect();
    let cap = 64 << 20; // large enough for several shards
    let cache = BlockCache::new(cap);
    let mut first = Vec::new();
    for round in 0..2 {
        for (i, b) in blocks.iter().enumerate() {
            let got = cache
                .get_or_load((7, i as u64 * 4096, 0), || Ok(b.clone()))
                .unwrap();
            assert_eq!(got.timestamps, b.timestamps);
            if round == 0 {
                first.push(got);
            } else {
                assert!(
                    std::sync::Arc::ptr_eq(&got, &first[i]),
                    "a hit returns the cached block"
                );
            }
        }
        let s = cache.stats();
        assert!(s.used <= cap);
        assert_eq!(s.entries, 64);
        assert_eq!(s.hits, 64 * round);
    }
    cache.invalidate_file(7);
    assert_eq!((cache.stats().entries, cache.stats().used), (0, 0));
}

/// Rewrites a block in the version 1 layout (summaries without `increase`).
fn to_version_1(bytes: &[u8]) -> Vec<u8> {
    let meta = block::BlockMeta::decode(bytes).unwrap();
    let body = &bytes[meta.encoded_len()..bytes.len() - 4];
    let mut old = meta.clone();
    old.version = 1;
    old.total_len = (old.encoded_len() + body.len() + 4) as u32;
    let mut out = Vec::new();
    old.encode(&mut out);
    out.extend_from_slice(body);
    let crc = tritan_format::crc32c(&out);
    out.extend_from_slice(&crc.to_le_bytes());
    out
}

#[test]
fn version_1_blocks_still_read() {
    let b = Block {
        series_id: 7,
        timestamps: vec![1, 2, 3, 4],
        columns: vec![
            Column {
                field_id: 0,
                values: Values::F64(vec![1.0, 3.0, 2.0, 5.0]),
                validity: None,
            },
            Column {
                field_id: 1,
                values: Values::I64(vec![10, 20, 5, 6]),
                validity: None,
            },
            Column {
                field_id: 2,
                values: Values::Bool(vec![true, false, true, true]),
                validity: None,
            },
        ],
    };
    let mut v2 = Vec::new();
    let meta = b.encode(&mut v2).unwrap();
    assert_eq!(meta.version, block::VERSION);
    let inc = |s: &Stats| match *s {
        Stats::F64 { increase, .. } | Stats::I64 { increase, .. } => increase,
        _ => 0.0,
    };
    // 1 → 3 (+2), → 2 (restart: +2), → 5 (+3); 10 → 20 (+10), → 5 (+5), → 6 (+1).
    assert_eq!(inc(&meta.columns[0].summary.stats), 7.0);
    assert_eq!(inc(&meta.columns[1].summary.stats), 16.0);
    let v1 = to_version_1(&v2);
    assert_eq!(v1.len(), v2.len() - 16, "8 bytes less per numeric column");
    let old = block::BlockMeta::decode(&v1).unwrap();
    assert_eq!(old.version, 1);
    assert!(inc(&old.columns[0].summary.stats).is_nan());
    assert!(inc(&old.columns[1].summary.stats).is_nan());
    assert_eq!(Block::decode(&v1).unwrap(), Block::decode(&v2).unwrap());
    // Its meta re-encodes in its own layout, as a segment index stores it.
    let mut again = Vec::new();
    old.encode(&mut again);
    assert_eq!(again, v1[..old.encoded_len()]);
    // Versions past the current one are refused.
    let mut v3 = v2.clone();
    v3[8..10].copy_from_slice(&(block::VERSION + 1).to_le_bytes());
    assert!(block::BlockMeta::decode(&v3).is_err());
}

/// Bytes per row of a cumulative histogram stream (40 live buckets, ~100 observations a
/// step): the histogram column against the same data as one float column per bucket.
#[test]
#[ignore = "measurement: cargo test -p tritan-format --release -- --ignored --nocapture"]
fn histogram_column_size() {
    let mut rng = Rng(3);
    let n = 720;
    let mut h = Histogram {
        scale: 3,
        positive: Buckets {
            offset: 20,
            counts: vec![0; 40],
        },
        ..Histogram::default()
    };
    let mut rows = Vec::new();
    for _ in 0..n {
        for _ in 0..100 {
            // Roughly log-normal: most observations in the middle buckets.
            let k = ((rng.below(20) + rng.below(21)) as usize).min(39);
            h.positive.counts[k] += 1;
        }
        h.count = h.positive.counts.iter().sum();
        h.sum += 100.0 * 0.237;
        rows.push(h.clone());
    }
    let ts: Vec<i64> = (0..n as i64)
        .map(|i| 1_800_000_000_000 + i * 15_000)
        .collect();
    let hist = Block {
        series_id: 1,
        timestamps: ts.clone(),
        columns: vec![Column {
            field_id: 0,
            validity: None,
            values: Values::Histogram(rows.clone()),
        }],
    };
    let mut wide = Block {
        series_id: 1,
        timestamps: ts.clone(),
        columns: Vec::new(),
    };
    // Wide rows: count, sum and cumulative le_ buckets, as floats.
    let mut cols: Vec<Vec<f64>> = vec![Vec::new(); 42];
    for r in &rows {
        cols[0].push(r.count as f64);
        cols[1].push(r.sum);
        let mut acc = 0;
        for (k, &c) in r.positive.counts.iter().enumerate() {
            acc += c;
            cols[k + 2].push(acc as f64);
        }
    }
    for (i, c) in cols.into_iter().enumerate() {
        wide.columns.push(Column {
            field_id: i as u16,
            validity: None,
            values: Values::F64(c),
        });
    }
    let (a, b) = (encode(&hist).len(), encode(&wide).len());
    println!(
        "histogram column: {:.1} B/row; wide float rows: {:.1} B/row; raw counts: {} B/row",
        a as f64 / n as f64,
        b as f64 / n as f64,
        42 * 8
    );
    let t = std::time::Instant::now();
    for _ in 0..50 {
        let _ = Block::decode(&encode(&hist)).unwrap();
    }
    let per = t.elapsed().as_secs_f64() / 50.0;
    println!("histogram encode+decode: {:.0} rows/s", n as f64 / per);
    let t = std::time::Instant::now();
    for _ in 0..50 {
        let _ = Block::decode(&encode(&wide)).unwrap();
    }
    let per = t.elapsed().as_secs_f64() / 50.0;
    println!("wide encode+decode: {:.0} rows/s", n as f64 / per);
}
