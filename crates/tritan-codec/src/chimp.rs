//! Chimp XOR codec for streaming doubles (Liakos, Papakonstantinopoulou & Kotidis, VLDB 2022).
//!
//! Chimp improves on Gorilla for the in-memory head, where values arrive one at a time and
//! per-series state must stay tiny (16 bytes here, against about 33 KB for Chimp128). Each value
//! is XORed with the previous one. The leading-zero count is rounded down to one of 8 levels,
//! coded in 3 bits.
//!
//! | Control | Meaning | Payload |
//! |---|---|---|
//! | `00` | identical to previous | — |
//! | `01` | > 6 trailing zeros | 3-bit lead level, 6-bit centre length, centre bits |
//! | `10` | same lead level as previous | `64 − lead` bits |
//! | `11` | new lead level | 3-bit lead level, `64 − lead` bits |
//!
//! The first value is stored raw. Works on raw bit patterns, so NaN payloads, ±0 and subnormals
//! round-trip exactly. Sealed blocks re-encode with [`crate::alp`].

use crate::{BitReader, BitWriter, DecodeError, Result};

const THRESHOLD: u32 = 6;
/// Lead-level index → leading zeros.
const LEVELS: [u32; 8] = [0, 8, 12, 16, 18, 20, 22, 24];
/// "No previous lead level" (forces `11` on the first non-trivial XOR).
const NO_LEVEL: u32 = u32::MAX;

#[inline(always)]
fn level_of(leading_zeros: u32) -> u32 {
    match leading_zeros {
        0..=7 => 0,
        8..=11 => 1,
        12..=15 => 2,
        16..=17 => 3,
        18..=19 => 4,
        20..=21 => 5,
        22..=23 => 6,
        _ => 7,
    }
}

/// Streaming Chimp encoder for one column.
#[derive(Debug, Clone)]
pub struct ChimpEncoder {
    prev: u64,
    level: u32,
    started: bool,
}

impl Default for ChimpEncoder {
    fn default() -> Self {
        Self {
            prev: 0,
            level: NO_LEVEL,
            started: false,
        }
    }
}

impl ChimpEncoder {
    /// Creates an encoder whose first value is written raw (64 bits).
    pub fn new() -> Self {
        Self::default()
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
            w.write_bits(0b00, 2);
            self.level = NO_LEVEL;
            return;
        }
        let level = level_of(x.leading_zeros());
        let lead = LEVELS[level as usize];
        let trail = x.trailing_zeros();
        if trail > THRESHOLD {
            let centre = 64 - lead - trail;
            w.write_bits(0b01, 2);
            w.write_bits(u64::from(level), 3);
            w.write_bits(u64::from(centre), 6);
            w.write_bits(x >> trail, centre);
            self.level = NO_LEVEL;
        } else if level == self.level {
            w.write_bits(0b10, 2);
            w.write_bits(x, 64 - lead);
        } else {
            w.write_bits(0b11, 2);
            w.write_bits(u64::from(level), 3);
            w.write_bits(x, 64 - lead);
            self.level = level;
        }
    }
}

/// Streaming Chimp decoder, the mirror of [`ChimpEncoder`]. On error the decoder state is
/// unchanged, but the reader may have advanced: discard both.
#[derive(Debug, Clone)]
pub struct ChimpDecoder {
    prev: u64,
    level: u32,
    started: bool,
}

impl Default for ChimpDecoder {
    fn default() -> Self {
        Self {
            prev: 0,
            level: NO_LEVEL,
            started: false,
        }
    }
}

impl ChimpDecoder {
    /// Creates a decoder whose first value is read raw (64 bits).
    pub fn new() -> Self {
        Self::default()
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
        let (x, level) = match r.read_bits(2)? {
            0b00 => (0, NO_LEVEL),
            0b01 => {
                let lead = LEVELS[r.read_bits(3)? as usize];
                let centre = r.read_bits(6)? as u32;
                if centre == 0 || lead + centre > 64 - (THRESHOLD + 1) {
                    return Err(DecodeError::Corrupt("chimp: centre length out of range"));
                }
                let trail = 64 - lead - centre;
                (r.read_bits(centre)? << trail, NO_LEVEL)
            }
            0b10 => {
                if self.level == NO_LEVEL {
                    return Err(DecodeError::Corrupt(
                        "chimp: lead level reused before it was set",
                    ));
                }
                (r.read_bits(64 - LEVELS[self.level as usize])?, self.level)
            }
            _ => {
                let level = r.read_bits(3)? as u32;
                (r.read_bits(64 - LEVELS[level as usize])?, level)
            }
        };
        self.prev ^= x;
        self.level = level;
        Ok(self.prev)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn control_codes() {
        let mut w = BitWriter::new();
        let mut enc = ChimpEncoder::new();
        // 1.0 → 1.0 ('00'); 1.0 → 2.0 XOR has many trailing zeros ('01').
        for v in [1.0, 1.0, 2.0] {
            enc.encode_f64(&mut w, v);
        }
        let bytes = w.finish();
        let mut r = BitReader::new(&bytes);
        assert_eq!(r.read_bits(64), Ok(1.0f64.to_bits()));
        assert_eq!(r.read_bits(2), Ok(0b00));
        assert_eq!(r.read_bits(2), Ok(0b01));
    }

    #[test]
    fn rejects_level_reuse_before_set() {
        let mut w = BitWriter::new();
        w.write_bits(0, 64);
        w.write_bits(0b10, 2);
        w.write_bits(0, 64);
        let bytes = w.finish();
        let mut r = BitReader::new(&bytes);
        let mut dec = ChimpDecoder::new();
        assert_eq!(dec.decode(&mut r), Ok(0));
        assert!(matches!(dec.decode(&mut r), Err(DecodeError::Corrupt(_))));
    }
}
