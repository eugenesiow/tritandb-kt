//! Delta-of-delta (ΔΔ) timestamp codec, using TritanDB's bucket scheme.
//!
//! The first timestamp is stored raw in 64 bits. Every later timestamp stores
//! `ΔΔ = (tₙ − tₙ₋₁) − (tₙ₋₁ − tₙ₋₂)`, where the delta before the first timestamp is taken as 0,
//! with this prefix code:
//!
//! | Prefix | Payload | Range |
//! |---|---|---|
//! | `0` | — | ΔΔ = 0 |
//! | `10` | 7 bits, ΔΔ + 63 | [−63, 64] |
//! | `110` | 24 bits, ΔΔ + 8 388 607 | [−8 388 607, 8 388 608] |
//! | `1110` | 32 bits, ΔΔ + 2 147 483 647 | [−2 147 483 647, 2 147 483 648] |
//! | `1111` | 64 bits, raw two's complement | anything |
//!
//! The scheme is bit-compatible with the Kotlin `CompressorFlatChunk.compressTimestamp`. Gorilla's
//! original 7/9/12/32 buckets suit second precision better; the codec lab (M1) picks the bucket set
//! from measurements. Arithmetic wraps, so any `i64` sequence round-trips, including decreasing,
//! repeated and extreme timestamps.

use crate::{BitReader, BitWriter, Result};

/// `(prefix, prefix_len, payload_bits, bias)` for the biased buckets, in order.
const BUCKETS: [(u64, u32, u32, i64); 3] = [
    (0b10, 2, 7, 63),
    (0b110, 3, 24, 8_388_607),
    (0b1110, 4, 32, 2_147_483_647),
];

#[inline]
fn write_dod(w: &mut BitWriter, dod: i64) {
    if dod == 0 {
        w.write_bit(false);
        return;
    }
    for (prefix, prefix_len, payload, bias) in BUCKETS {
        if dod >= -bias && dod <= bias + 1 {
            w.write_bits(prefix, prefix_len);
            w.write_bits((dod + bias) as u64, payload);
            return;
        }
    }
    w.write_bits(0b1111, 4);
    w.write_bits(dod as u64, 64);
}

#[inline]
fn read_dod(r: &mut BitReader<'_>) -> Result<i64> {
    let mut ones = 0;
    while ones < 4 && r.read_bit()? {
        ones += 1;
    }
    match ones {
        0 => Ok(0),
        4 => Ok(r.read_bits(64)? as i64),
        n => {
            let (_, _, payload, bias) = BUCKETS[n - 1];
            Ok(r.read_bits(payload)? as i64 - bias)
        }
    }
}

/// Streaming ΔΔ encoder.
#[derive(Debug, Clone, Default)]
pub struct DodEncoder {
    prev_ts: i64,
    prev_delta: i64,
    started: bool,
}

impl DodEncoder {
    /// Creates an encoder whose first [`encode`](Self::encode) writes the raw 64-bit timestamp.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an encoder for a stream whose first timestamp `first` is stored elsewhere (for
    /// example in a block header). The next timestamp is encoded as ΔΔ against `first`, with a
    /// previous delta of 0.
    pub fn starting_at(first: i64) -> Self {
        Self {
            prev_ts: first,
            prev_delta: 0,
            started: true,
        }
    }

    /// Encodes `ts`.
    #[inline]
    pub fn encode(&mut self, w: &mut BitWriter, ts: i64) {
        if !self.started {
            w.write_bits(ts as u64, 64);
            self.prev_ts = ts;
            self.started = true;
            return;
        }
        let delta = ts.wrapping_sub(self.prev_ts);
        write_dod(w, delta.wrapping_sub(self.prev_delta));
        self.prev_delta = delta;
        self.prev_ts = ts;
    }
}

/// Streaming ΔΔ decoder, the mirror of [`DodEncoder`].
#[derive(Debug, Clone, Default)]
pub struct DodDecoder {
    prev_ts: i64,
    prev_delta: i64,
    started: bool,
}

impl DodDecoder {
    /// Creates a decoder whose first [`decode`](Self::decode) reads a raw 64-bit timestamp.
    pub fn new() -> Self {
        Self::default()
    }

    /// Mirror of [`DodEncoder::starting_at`].
    pub fn starting_at(first: i64) -> Self {
        Self {
            prev_ts: first,
            prev_delta: 0,
            started: true,
        }
    }

    /// Decodes the next timestamp.
    #[inline]
    pub fn decode(&mut self, r: &mut BitReader<'_>) -> Result<i64> {
        if !self.started {
            self.prev_ts = r.read_bits(64)? as i64;
            self.started = true;
            return Ok(self.prev_ts);
        }
        let dod = read_dod(r)?;
        self.prev_delta = self.prev_delta.wrapping_add(dod);
        self.prev_ts = self.prev_ts.wrapping_add(self.prev_delta);
        Ok(self.prev_ts)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bits(s: &str) -> Vec<u8> {
        let mut w = BitWriter::new();
        for c in s.chars().filter(|c| !c.is_whitespace()) {
            w.write_bit(c == '1');
        }
        w.finish()
    }

    /// The worked example in the TritanDB paper, Fig. 3: 15:46:08.000, 11.602, 15.202, 18.802 (ms).
    #[test]
    fn paper_fig3_example() {
        let t0 = 1_496_331_968_000i64;
        let ts = [t0, t0 + 3602, t0 + 7202, t0 + 10_802];
        let mut w = BitWriter::new();
        let mut enc = DodEncoder::starting_at(t0);
        for &t in &ts[1..] {
            enc.encode(&mut w, t);
        }
        // ΔΔ = 3602 → '110' + 24 bits; ΔΔ = −2 → '10' + 7 bits (61); ΔΔ = 0 → '0'.
        let expect = format!("110{:024b} 10{:07b} 0", 3602 + 8_388_607, 61);
        assert_eq!(w.bit_len(), 3 + 24 + 2 + 7 + 1);
        assert_eq!(w.finish(), bits(&expect));
    }

    #[test]
    fn bucket_boundaries_roundtrip() {
        let edges = [
            0,
            1,
            -1,
            64,
            65,
            -63,
            -64,
            8_388_608,
            8_388_609,
            -8_388_607,
            -8_388_608,
            2_147_483_648,
            2_147_483_649,
            -2_147_483_647,
            -2_147_483_648,
            i64::MAX,
            i64::MIN,
        ];
        for dod in edges {
            let mut w = BitWriter::new();
            write_dod(&mut w, dod);
            let bytes = w.finish();
            assert_eq!(read_dod(&mut BitReader::new(&bytes)), Ok(dod), "ΔΔ {dod}");
        }
    }

    #[test]
    fn periodic_series_costs_one_bit_per_point() {
        let mut w = BitWriter::new();
        let mut enc = DodEncoder::new();
        for i in 0..1000i64 {
            enc.encode(&mut w, 1_000_000 + i * 10);
        }
        // 64 (first) + ~9 (first delta) + 998 × 1 bit.
        assert_eq!(w.bit_len(), 64 + 2 + 7 + 998);
    }
}
