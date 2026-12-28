//! Gorilla XOR codec for 64-bit floating-point values (TritanDB variant).
//!
//! Each value is XORed with the previous one. Control bits:
//! - `0`: identical to the previous value.
//! - `10` + meaningful bits: the XOR fits in the previous leading/trailing-zero window.
//! - `11` + 5-bit leading zeros + 6-bit meaningful length (64 stored as 0) + meaningful bits.
//!
//! The leading-zero count is capped at 31 to fit 5 bits. The first value is stored raw.
//! Bit-compatible with the Kotlin `CompressorFlatChunk.compressValues`. The codec works on raw
//! `u64` bit patterns, so every NaN payload, ±0 and subnormal round-trips exactly.

use crate::{BitReader, BitWriter, DecodeError, Result};

/// Window marker for "no window yet" (the Kotlin code uses `Integer.MAX_VALUE`).
const NO_WINDOW: u32 = u32::MAX;

/// Streaming Gorilla encoder for one column.
#[derive(Debug, Clone)]
pub struct GorillaEncoder {
    prev: u64,
    lead: u32,
    trail: u32,
    started: bool,
}

impl Default for GorillaEncoder {
    fn default() -> Self {
        Self {
            prev: 0,
            lead: NO_WINDOW,
            trail: 0,
            started: false,
        }
    }
}

impl GorillaEncoder {
    /// Creates an encoder whose first value is written raw (64 bits).
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an encoder for a stream whose first value `first` is stored elsewhere.
    pub fn starting_at(first: u64) -> Self {
        Self {
            prev: first,
            started: true,
            ..Self::default()
        }
    }

    /// Encodes an `f64`.
    #[inline]
    pub fn encode_f64(&mut self, w: &mut BitWriter, v: f64) {
        self.encode(w, v.to_bits());
    }

    /// Encodes a raw 64-bit pattern.
    #[inline]
    pub fn encode(&mut self, w: &mut BitWriter, bits: u64) {
        if !self.started {
            w.write_bits(bits, 64);
            self.prev = bits;
            self.started = true;
            return;
        }
        let x = self.prev ^ bits;
        self.prev = bits;
        if x == 0 {
            w.write_bit(false);
            return;
        }
        let lead = x.leading_zeros().min(31);
        let trail = x.trailing_zeros();
        w.write_bit(true);
        if self.lead != NO_WINDOW && lead >= self.lead && trail >= self.trail {
            w.write_bit(false);
            w.write_bits(x >> self.trail, 64 - self.lead - self.trail);
        } else {
            let meaningful = 64 - lead - trail;
            w.write_bit(true);
            w.write_bits(u64::from(lead), 5);
            w.write_bits(u64::from(meaningful & 0x3F), 6);
            w.write_bits(x >> trail, meaningful);
            self.lead = lead;
            self.trail = trail;
        }
    }
}

/// Streaming Gorilla decoder, the mirror of [`GorillaEncoder`].
#[derive(Debug, Clone)]
pub struct GorillaDecoder {
    prev: u64,
    lead: u32,
    trail: u32,
    started: bool,
}

impl Default for GorillaDecoder {
    fn default() -> Self {
        Self {
            prev: 0,
            lead: NO_WINDOW,
            trail: 0,
            started: false,
        }
    }
}

impl GorillaDecoder {
    /// Creates a decoder whose first value is read raw (64 bits).
    pub fn new() -> Self {
        Self::default()
    }

    /// Mirror of [`GorillaEncoder::starting_at`].
    pub fn starting_at(first: u64) -> Self {
        Self {
            prev: first,
            started: true,
            ..Self::default()
        }
    }

    /// Decodes the next value as an `f64`.
    #[inline]
    pub fn decode_f64(&mut self, r: &mut BitReader<'_>) -> Result<f64> {
        self.decode(r).map(f64::from_bits)
    }

    /// Decodes the next raw 64-bit pattern.
    #[inline]
    pub fn decode(&mut self, r: &mut BitReader<'_>) -> Result<u64> {
        if !self.started {
            self.prev = r.read_bits(64)?;
            self.started = true;
            return Ok(self.prev);
        }
        if !r.read_bit()? {
            return Ok(self.prev);
        }
        if r.read_bit()? {
            let lead = r.read_bits(5)? as u32;
            let meaningful = match r.read_bits(6)? as u32 {
                0 => 64,
                m => m,
            };
            if lead + meaningful > 64 {
                return Err(DecodeError::Corrupt(
                    "gorilla: leading zeros + length exceed 64",
                ));
            }
            self.lead = lead;
            self.trail = 64 - meaningful - lead;
        } else if self.lead == NO_WINDOW {
            return Err(DecodeError::Corrupt(
                "gorilla: window reused before it was set",
            ));
        }
        let x = r.read_bits(64 - self.lead - self.trail)? << self.trail;
        self.prev ^= x;
        Ok(self.prev)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn known_answer_12_24_24() {
        // 12.0 = 0x4028…, 24.0 = 0x4038…: XOR = 0x0010_0000_0000_0000 → lead 11, trail 52, 1 bit.
        let mut w = BitWriter::new();
        let mut enc = GorillaEncoder::new();
        for v in [12.0, 24.0, 24.0] {
            enc.encode_f64(&mut w, v);
        }
        assert_eq!(w.bit_len(), 64 + (2 + 5 + 6 + 1) + 1);
        let bytes = w.finish();
        let mut r = BitReader::new(&bytes);
        assert_eq!(r.read_bits(64), Ok(12.0f64.to_bits()));
        assert_eq!(r.read_bits(2), Ok(0b11));
        assert_eq!(r.read_bits(5), Ok(11));
        assert_eq!(r.read_bits(6), Ok(1));
        assert_eq!(r.read_bits(1), Ok(1));
        assert_eq!(r.read_bits(1), Ok(0));
    }

    #[test]
    fn full_width_xor_stores_length_64_as_zero() {
        let mut w = BitWriter::new();
        let mut enc = GorillaEncoder::new();
        enc.encode(&mut w, 0);
        enc.encode(&mut w, 0x8000_0000_0000_0001); // lead 0, trail 0 → 64 meaningful bits
        let bytes = w.finish();
        let mut r = BitReader::new(&bytes);
        let mut dec = GorillaDecoder::new();
        assert_eq!(dec.decode(&mut r), Ok(0));
        assert_eq!(dec.decode(&mut r), Ok(0x8000_0000_0000_0001));
    }

    #[test]
    fn rejects_window_reuse_before_set() {
        // raw 64-bit zero, then '10' (reuse window) with no window set.
        let mut w = BitWriter::new();
        w.write_bits(0, 64);
        w.write_bits(0b10, 2);
        w.write_bits(0, 8);
        let bytes = w.finish();
        let mut r = BitReader::new(&bytes);
        let mut dec = GorillaDecoder::new();
        assert_eq!(dec.decode(&mut r), Ok(0));
        assert!(matches!(dec.decode(&mut r), Err(DecodeError::Corrupt(_))));
    }
}
