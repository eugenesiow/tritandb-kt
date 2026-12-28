//! MSB-first bit I/O, bit-compatible with the legacy Kotlin `BufferWriter` / `BufferReader`.

use crate::{DecodeError, Result};

#[inline]
const fn mask(bits: u32) -> u64 {
    if bits >= 64 {
        u64::MAX
    } else {
        (1u64 << bits) - 1
    }
}

/// Appends bits, most significant bit first, to a growable byte buffer.
#[derive(Debug, Default, Clone)]
pub struct BitWriter {
    buf: Vec<u8>,
    /// Pending bits not yet forming a whole byte (always fewer than 8, right-aligned).
    acc: u64,
    pending: u32,
}

impl BitWriter {
    /// Creates an empty writer.
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates an empty writer with room for `bytes` bytes.
    pub fn with_capacity(bytes: usize) -> Self {
        Self {
            buf: Vec::with_capacity(bytes),
            acc: 0,
            pending: 0,
        }
    }

    /// Writes one bit.
    #[inline]
    pub fn write_bit(&mut self, bit: bool) {
        self.write_bits(u64::from(bit), 1);
    }

    /// Writes the low `bits` bits of `value` (`bits` ≤ 64). Higher bits of `value` are ignored.
    #[inline]
    pub fn write_bits(&mut self, value: u64, bits: u32) {
        debug_assert!(bits <= 64, "write_bits: {bits} > 64");
        if bits > 56 {
            // Keep pending + bits ≤ 63 so the accumulator never overflows.
            self.write_bits(value >> 32, bits - 32);
            self.write_bits(value, 32);
            return;
        }
        if bits == 0 {
            return;
        }
        self.acc = (self.acc << bits) | (value & mask(bits));
        self.pending += bits;
        while self.pending >= 8 {
            self.pending -= 8;
            self.buf.push((self.acc >> self.pending) as u8);
        }
        self.acc &= mask(self.pending);
    }

    /// Number of bits written so far.
    pub fn bit_len(&self) -> u64 {
        self.buf.len() as u64 * 8 + u64::from(self.pending)
    }

    /// Bytes that are complete so far (excludes a trailing partial byte).
    pub fn complete_bytes(&self) -> &[u8] {
        &self.buf
    }

    /// Pads the final partial byte with zero bits and returns the buffer.
    pub fn finish(mut self) -> Vec<u8> {
        if self.pending > 0 {
            self.buf.push((self.acc << (8 - self.pending)) as u8);
        }
        self.buf
    }
}

/// Reads bits, most significant bit first, from a byte slice.
#[derive(Debug, Clone)]
pub struct BitReader<'a> {
    data: &'a [u8],
    /// Position in bits from the start of `data`.
    pos: u64,
}

impl<'a> BitReader<'a> {
    /// Creates a reader over `data`.
    pub fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    /// Bits left to read.
    pub fn remaining_bits(&self) -> u64 {
        self.data.len() as u64 * 8 - self.pos
    }

    /// Current position in bits.
    pub fn position(&self) -> u64 {
        self.pos
    }

    /// Reads one bit.
    #[inline]
    pub fn read_bit(&mut self) -> Result<bool> {
        Ok(self.read_bits(1)? == 1)
    }

    /// Reads `bits` bits (`bits` ≤ 64) as an unsigned integer.
    #[inline]
    pub fn read_bits(&mut self, bits: u32) -> Result<u64> {
        debug_assert!(bits <= 64, "read_bits: {bits} > 64");
        if bits > 56 {
            let hi = self.read_bits(bits - 32)?;
            let lo = self.read_bits(32)?;
            return Ok((hi << 32) | lo);
        }
        if bits == 0 {
            return Ok(0);
        }
        if u64::from(bits) > self.remaining_bits() {
            return Err(DecodeError::UnexpectedEof);
        }
        let byte = (self.pos / 8) as usize;
        let offset = (self.pos % 8) as u32;
        // Load an 8-byte big-endian window (zero-padded past the end); offset + bits ≤ 63.
        let mut window = [0u8; 8];
        let end = (byte + 8).min(self.data.len());
        window[..end - byte].copy_from_slice(&self.data[byte..end]);
        let w = u64::from_be_bytes(window);
        self.pos += u64::from(bits);
        Ok((w << offset) >> (64 - bits))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn msb_first_layout() {
        let mut w = BitWriter::new();
        w.write_bits(0b101, 3);
        w.write_bit(true);
        w.write_bits(0xABCD, 16);
        assert_eq!(w.bit_len(), 20);
        assert_eq!(w.finish(), vec![0b1011_1010, 0xBC, 0xD0]);
    }

    #[test]
    fn roundtrip_all_widths() {
        let mut w = BitWriter::new();
        for bits in 0..=64u32 {
            w.write_bits(0xDEAD_BEEF_CAFE_F00D ^ u64::from(bits), bits);
        }
        let bytes = w.finish();
        let mut r = BitReader::new(&bytes);
        for bits in 0..=64u32 {
            let expect = (0xDEAD_BEEF_CAFE_F00D ^ u64::from(bits)) & mask(bits);
            assert_eq!(r.read_bits(bits), Ok(expect), "width {bits}");
        }
        assert!(r.remaining_bits() < 8);
    }

    #[test]
    fn eof_is_an_error_not_a_panic() {
        let mut r = BitReader::new(&[0xFF]);
        assert_eq!(r.read_bits(4), Ok(0xF));
        assert_eq!(r.read_bits(5), Err(DecodeError::UnexpectedEof));
        assert_eq!(r.read_bits(4), Ok(0xF));
        assert_eq!(r.read_bit(), Err(DecodeError::UnexpectedEof));
    }

    #[test]
    fn complete_bytes_excludes_partial() {
        let mut w = BitWriter::new();
        w.write_bits(0xFF, 8);
        w.write_bits(0b1, 1);
        assert_eq!(w.complete_bytes(), &[0xFF]);
    }
}
