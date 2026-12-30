//! Randomized round-trip tests over many seeds (deterministic, dependency-free).
//!
//! Each failure message names the seed, so any failure reproduces exactly.

use tritan_codec::{
    BitReader, BitWriter, ChimpDecoder, ChimpEncoder, DodDecoder, DodEncoder, VECTOR_SIZE, alp, int,
};

struct XorShift(u64);
impl XorShift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

const SPECIAL_F64: [f64; 10] = [
    0.0,
    -0.0,
    f64::NAN,
    f64::INFINITY,
    f64::NEG_INFINITY,
    f64::MIN_POSITIVE,
    5e-324,
    f64::MAX,
    f64::MIN,
    f64::EPSILON,
];

/// Timestamp generators: periodic, jittered, uneven, out of order, duplicates, extremes.
fn timestamps(rng: &mut XorShift, kind: u64, n: usize) -> Vec<i64> {
    let mut t = (rng.next() >> 20) as i64;
    (0..n)
        .map(|_| {
            t = match kind {
                0 => t + 1000,
                1 => t + 1000 + (rng.next() % 41) as i64 - 20,
                2 => t + [0, 1, 7, 5_000_000, 3_000_000_000, 1 << 40][(rng.next() % 6) as usize],
                3 => t + (rng.next() % 2001) as i64 - 1000,
                4 => rng.next() as i64,
                _ => [i64::MIN, i64::MAX, 0, -1][(rng.next() % 4) as usize],
            };
            t
        })
        .collect()
}

/// Value generators: decimal-origin sensor data, constant runs, random bits, special values.
fn values(rng: &mut XorShift, kind: u64, n: usize) -> Vec<u64> {
    (0..n)
        .map(|i| match kind {
            0 => (20.0 + (rng.next() % 500) as f64 / 10.0).to_bits(),
            1 => (if (i / 17) % 2 == 0 { 1.5f64 } else { -2.25 }).to_bits(),
            2 => rng.next(),
            3 => SPECIAL_F64[(rng.next() % SPECIAL_F64.len() as u64) as usize].to_bits(),
            _ => ((i as f64) * 0.001).sin().to_bits(),
        })
        .collect()
}

#[test]
fn timestamps_roundtrip() {
    for seed in 1..=600u64 {
        let mut rng = XorShift(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1);
        let ts = timestamps(&mut rng, seed % 6, 1 + (seed as usize * 7) % 3000);
        let mut w = BitWriter::new();
        let mut enc = DodEncoder::new();
        ts.iter().for_each(|&t| enc.encode(&mut w, t));
        let bytes = w.finish();
        let mut r = BitReader::new(&bytes);
        let mut dec = DodDecoder::new();
        for (i, &t) in ts.iter().enumerate() {
            assert_eq!(dec.decode(&mut r), Ok(t), "seed {seed}, index {i}");
        }
        assert!(r.remaining_bits() < 8, "seed {seed}: trailing bits");
    }
}

#[test]
fn values_roundtrip_bit_exact() {
    for seed in 1..=600u64 {
        let mut rng = XorShift(seed.wrapping_mul(0xD1B5_4A32_D192_ED03) | 1);
        let vals = values(&mut rng, seed % 5, 1 + (seed as usize * 11) % 3000);
        let mut w = BitWriter::new();
        let mut enc = ChimpEncoder::new();
        vals.iter().for_each(|&v| enc.encode(&mut w, v));
        let bytes = w.finish();
        let mut r = BitReader::new(&bytes);
        let mut dec = ChimpDecoder::new();
        for (i, &v) in vals.iter().enumerate() {
            assert_eq!(dec.decode(&mut r), Ok(v), "seed {seed}, index {i}");
        }
    }
}

/// Interleaved (row-major) and columnar layouts share codecs; both must round-trip.
#[test]
fn interleaved_rows_roundtrip() {
    for seed in 1..=200u64 {
        let mut rng = XorShift(seed | 1);
        let n = 1 + (seed as usize * 13) % 1000;
        let cols = 1 + (seed % 8) as usize;
        let ts = timestamps(&mut rng, seed % 4, n);
        let data: Vec<Vec<u64>> = (0..cols)
            .map(|c| values(&mut rng, c as u64 % 5, n))
            .collect();
        let mut w = BitWriter::new();
        let mut te = DodEncoder::new();
        let mut ve = vec![ChimpEncoder::new(); cols];
        for i in 0..n {
            te.encode(&mut w, ts[i]);
            for c in 0..cols {
                ve[c].encode(&mut w, data[c][i]);
            }
        }
        let bytes = w.finish();
        let mut r = BitReader::new(&bytes);
        let mut td = DodDecoder::new();
        let mut vd = vec![ChimpDecoder::new(); cols];
        for i in 0..n {
            assert_eq!(td.decode(&mut r), Ok(ts[i]), "seed {seed} row {i}");
            for c in 0..cols {
                assert_eq!(
                    vd[c].decode(&mut r),
                    Ok(data[c][i]),
                    "seed {seed} row {i} col {c}"
                );
            }
        }
    }
}

/// Decoders must return errors, never panic, on arbitrary bytes.
#[test]
fn decoders_never_panic_on_garbage() {
    let mut rng = XorShift(0xC0FFEE);
    for len in 0..2048usize {
        let data: Vec<u8> = (0..len).map(|_| rng.next() as u8).collect();
        let mut r = BitReader::new(&data);
        let mut d = DodDecoder::new();
        while d.decode(&mut r).is_ok() {}
        let mut r = BitReader::new(&data);
        let mut g = ChimpDecoder::new();
        while g.decode(&mut r).is_ok() {}
        let _ = int::decode(&data, &mut Vec::new());
        let _ = alp::decode(&data, &mut Vec::new());
    }
}

/// Mutated valid vectors (bit flips, truncation) must decode to an error or to some values, never panic.
#[test]
fn vector_decoders_never_panic_on_mutations() {
    let mut rng = XorShift(0xBADC_0DE5);
    for seed in 0..300u64 {
        let n = (rng.next() % (VECTOR_SIZE as u64 + 1)) as usize;
        let mut ib = Vec::new();
        int::encode(&timestamps(&mut rng, seed % 6, n), &mut ib);
        let mut ab = Vec::new();
        let floats: Vec<f64> = values(&mut rng, seed % 5, n)
            .into_iter()
            .map(f64::from_bits)
            .collect();
        alp::encode(&floats, &mut ab);
        for buf in [ib, ab] {
            for _ in 0..20 {
                let mut m = buf.clone();
                if !m.is_empty() {
                    let i = (rng.next() as usize) % m.len();
                    m[i] ^= 1 << (rng.next() % 8);
                    if rng.next().is_multiple_of(4) {
                        m.truncate(i);
                    }
                }
                let _ = int::decode(&m, &mut Vec::new());
                let _ = alp::decode(&m, &mut Vec::new());
            }
        }
    }
}

/// Integer vectors: every length 0..=1024 sampled, every generator, concatenated in one buffer.
#[test]
fn int_vectors_roundtrip_concatenated() {
    for seed in 1..=400u64 {
        let mut rng = XorShift(seed.wrapping_mul(0xA24B_AED4_963E_E407) | 1);
        let n = (rng.next() % (VECTOR_SIZE as u64 + 1)) as usize;
        let a = timestamps(&mut rng, seed % 6, n);
        let b = timestamps(&mut rng, (seed + 1) % 6, VECTOR_SIZE);
        let mut buf = Vec::new();
        int::encode(&a, &mut buf);
        int::encode(&b, &mut buf);
        let mut out = Vec::new();
        let used = int::decode(&buf, &mut out).expect("first vector");
        let used2 = int::decode(&buf[used..], &mut out).expect("second vector");
        assert_eq!(used + used2, buf.len(), "seed {seed}");
        assert_eq!(&out[..n], &a[..], "seed {seed}");
        assert_eq!(&out[n..], &b[..], "seed {seed}");
    }
}

/// Float vectors: bit-exact for every generator, including specials and random bit patterns.
#[test]
fn alp_vectors_roundtrip_bit_exact() {
    for seed in 1..=400u64 {
        let mut rng = XorShift(seed.wrapping_mul(0x9FB2_1C65_1E98_DF25) | 1);
        let n = (rng.next() % (VECTOR_SIZE as u64 + 1)) as usize;
        let bits = values(&mut rng, seed % 5, n);
        let floats: Vec<f64> = bits.iter().copied().map(f64::from_bits).collect();
        let mut buf = Vec::new();
        alp::encode(&floats, &mut buf);
        let mut out = Vec::new();
        assert_eq!(alp::decode(&buf, &mut out), Ok(buf.len()), "seed {seed}");
        let got: Vec<u64> = out.iter().map(|v| v.to_bits()).collect();
        assert_eq!(got, bits, "seed {seed}");
    }
}
