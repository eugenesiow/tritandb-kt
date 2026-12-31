//! Fixed-width bit-packing of up to [`VECTOR_SIZE`] `u64` values.
//!
//! **Full vectors (1024 values)** use the FastLanes interleaved layout (Afroozeh & Boncz, VLDB
//! 2023): 16 lanes of 64 values, where value `i` lives in lane `i % 16`, row `i / 16`. Word `w` of
//! every lane is stored contiguously, so packing and unpacking are branch-free loops over 16
//! independent lanes, which the compiler auto-vectorises (NEON, SSE, AVX2, AVX-512). The width is
//! a const generic, so every bit offset is a compile-time constant. Output: `16 × width` words.
//!
//! **Partial vectors** (fewer than 1024 values, e.g. the tail of a block from a slow sensor) are
//! packed sequentially, LSB-first within little-endian words, so they never pay for 1024 slots.
//! Output: `ceil(n × width / 64)` words.
//!
//! See `wiki/concepts/fastlanes.md`.

use crate::{DecodeError, Result, VECTOR_SIZE};

const LANES: usize = 16;
const ROWS: usize = VECTOR_SIZE / LANES; // 64

/// Number of 64-bit words needed to pack `n` values at `width` bits.
pub fn packed_words(n: usize, width: u32) -> usize {
    if n == VECTOR_SIZE {
        LANES * width as usize
    } else {
        (n * width as usize).div_ceil(64)
    }
}

/// Bits needed to represent `max` (0 for 0).
#[inline]
pub fn width_of(max: u64) -> u32 {
    64 - max.leading_zeros()
}

#[inline(always)]
const fn mask(width: usize) -> u64 {
    if width >= 64 {
        u64::MAX
    } else {
        (1u64 << width) - 1
    }
}

#[inline(always)]
fn pack_fl<const W: usize>(input: &[u64; VECTOR_SIZE], out: &mut [u64]) {
    if W == 0 {
        return;
    }
    let out = &mut out[..LANES * W];
    let m = mask(W);
    let mut acc = [0u64; LANES];
    let mut word = 0;
    for row in 0..ROWS {
        let shift = (row * W) % 64;
        let src = &input[row * LANES..(row + 1) * LANES];
        for l in 0..LANES {
            acc[l] |= (src[l] & m) << shift;
        }
        if shift + W >= 64 {
            out[word * LANES..(word + 1) * LANES].copy_from_slice(&acc);
            word += 1;
            let spill = shift + W - 64;
            for l in 0..LANES {
                acc[l] = if spill > 0 {
                    (src[l] & m) >> (W - spill)
                } else {
                    0
                };
            }
        }
    }
}

#[inline(always)]
fn unpack_fl<const W: usize>(input: &[u64], out: &mut [u64; VECTOR_SIZE]) {
    if W == 0 {
        out.fill(0);
        return;
    }
    let input = &input[..LANES * W];
    let m = mask(W);
    for row in 0..ROWS {
        let bit = row * W;
        let (word, shift) = (bit / 64, bit % 64);
        let dst = &mut out[row * LANES..(row + 1) * LANES];
        let lo = &input[word * LANES..(word + 1) * LANES];
        if shift + W > 64 {
            let hi = &input[(word + 1) * LANES..(word + 2) * LANES];
            for l in 0..LANES {
                dst[l] = ((lo[l] >> shift) | (hi[l] << (64 - shift))) & m;
            }
        } else {
            for l in 0..LANES {
                dst[l] = (lo[l] >> shift) & m;
            }
        }
    }
}

macro_rules! dispatch {
    ($f:ident, $w:expr, $a:expr, $b:expr; $($n:literal)*) => {
        match $w { $($n => $f::<$n>($a, $b),)* _ => unreachable!("width ≤ 64 checked by caller") }
    };
}

/// Packs `values` (at most 1024) at `width` bits (≤ 64), appending little-endian words to `out`.
/// Bits of each value above `width` are ignored.
pub fn pack(values: &[u64], width: u32, out: &mut Vec<u8>) {
    assert!(
        values.len() <= VECTOR_SIZE && width <= 64,
        "pack: {} values at width {width}",
        values.len()
    );
    let words = packed_words(values.len(), width);
    let mut packed = [0u64; VECTOR_SIZE]; // 16 lanes × ≤ 64 words always fits
    let packed = &mut packed[..words];
    if values.len() == VECTOR_SIZE {
        let mut input = [0u64; VECTOR_SIZE];
        input.copy_from_slice(values);
        dispatch!(pack_fl, width as usize, &input, packed;
            0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32
            33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61
            62 63 64);
    } else if width > 0 {
        let m = mask(width as usize);
        for (i, &v) in values.iter().enumerate() {
            let bit = i * width as usize;
            let (word, shift) = (bit / 64, bit % 64);
            packed[word] |= (v & m) << shift;
            if shift + width as usize > 64 {
                packed[word + 1] |= (v & m) >> (64 - shift);
            }
        }
    }
    out.reserve(words * 8);
    for w in packed.iter() {
        out.extend_from_slice(&w.to_le_bytes());
    }
}

/// Unpacks `n` values (≤ 1024) of `width` bits from `input` (little-endian words, length
/// [`packed_words`]` × 8` bytes) into `out[..n]`.
pub fn unpack(input: &[u8], n: usize, width: u32, out: &mut [u64; VECTOR_SIZE]) -> Result<()> {
    if n > VECTOR_SIZE || width > 64 {
        return Err(DecodeError::Corrupt(
            "bitpack: length or width out of range",
        ));
    }
    let words = packed_words(n, width);
    if input.len() != words * 8 {
        return Err(DecodeError::Corrupt("bitpack: payload length mismatch"));
    }
    // Exactly the words this width needs: zeroing a whole vector's worth cost as much as
    // unpacking it.
    let packed: Vec<u64> = input
        .as_chunks::<8>()
        .0
        .iter()
        .map(|c| u64::from_le_bytes(*c))
        .collect();
    let packed = &packed[..words];
    if n == VECTOR_SIZE {
        dispatch!(unpack_fl, width as usize, packed, out;
            0 1 2 3 4 5 6 7 8 9 10 11 12 13 14 15 16 17 18 19 20 21 22 23 24 25 26 27 28 29 30 31 32
            33 34 35 36 37 38 39 40 41 42 43 44 45 46 47 48 49 50 51 52 53 54 55 56 57 58 59 60 61
            62 63 64);
    } else {
        let w = width as usize;
        let m = mask(w);
        for (i, o) in out.iter_mut().enumerate().take(n) {
            if w == 0 {
                *o = 0;
                continue;
            }
            let bit = i * w;
            let (word, shift) = (bit / 64, bit % 64);
            let mut v = packed[word] >> shift;
            if shift + w > 64 {
                v |= packed[word + 1] << (64 - shift);
            }
            *o = v & m;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rng(seed: &mut u64) -> u64 {
        *seed ^= *seed << 13;
        *seed ^= *seed >> 7;
        *seed ^= *seed << 17;
        *seed
    }

    #[test]
    fn roundtrip_every_width_full_and_partial() {
        let mut seed = 0x1234_5678_9ABC_DEF1;
        for width in 0..=64u32 {
            for n in [0, 1, 2, 63, 64, 65, 511, 1023, 1024] {
                let values: Vec<u64> = (0..n)
                    .map(|_| rng(&mut seed) & mask(width as usize))
                    .collect();
                let mut bytes = Vec::new();
                pack(&values, width, &mut bytes);
                assert_eq!(
                    bytes.len(),
                    packed_words(n, width) * 8,
                    "width {width} n {n}"
                );
                let mut out = [0u64; VECTOR_SIZE];
                unpack(&bytes, n, width, &mut out).expect("unpack");
                assert_eq!(&out[..n], &values[..], "width {width} n {n}");
            }
        }
    }

    #[test]
    fn full_vector_layout_is_lane_interleaved() {
        // width 64 is a pure transpose: word w of lane l holds value w*16 + l.
        let values: Vec<u64> = (0..VECTOR_SIZE as u64).collect();
        let mut bytes = Vec::new();
        pack(&values, 64, &mut bytes);
        let word = |i: usize| u64::from_le_bytes(bytes[i * 8..i * 8 + 8].try_into().expect("8"));
        assert_eq!(word(0), 0);
        assert_eq!(word(1), 1);
        assert_eq!(word(16), 16);
    }

    #[test]
    fn rejects_bad_lengths() {
        let mut out = [0u64; VECTOR_SIZE];
        assert!(unpack(&[0; 7], 1, 3, &mut out).is_err());
        assert!(unpack(&[], 1025, 0, &mut out).is_err());
        assert!(unpack(&[], 4, 65, &mut out).is_err());
    }
}
