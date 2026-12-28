//! Integer vector codec: Frame-of-Reference (FOR) or delta + FOR, then bit-packing.
//!
//! Each vector (≤ 1024 values) independently picks the smaller of:
//! - **FOR**: `x − min`, bit-packed at `width(max − min)`.
//! - **DELTA**: first value, then `Δ − min(Δ)`, bit-packed. Timestamps, counters and any
//!   monotonic series land here. A constant step (an evenly spaced series) packs at width 0, so a
//!   full vector of 1024 timestamps costs 21 bytes.
//!
//! Arithmetic wraps, so every `i64` sequence round-trips exactly, including extremes.
//!
//! Layout (little-endian): `kind:u8 n:u16 width:u8 base:i64 [min_delta:i64] packed…`
//! (see [`crate::bitpack`]).

use crate::bitpack::{pack, packed_words, unpack, width_of};
use crate::bytes::ByteReader;
use crate::{DecodeError, Result, VECTOR_SIZE};

const FOR: u8 = 0;
const DELTA: u8 = 1;

fn range_width(values: impl Iterator<Item = i64> + Clone) -> (i64, u32) {
    let min = values.clone().min().unwrap_or(0);
    let max = values.max().unwrap_or(0);
    (min, width_of(max.wrapping_sub(min) as u64))
}

/// Appends the encoding of `values` (at most [`VECTOR_SIZE`]) to `out`.
pub fn encode(values: &[i64], out: &mut Vec<u8>) {
    assert!(
        values.len() <= VECTOR_SIZE,
        "int::encode: {} > {VECTOR_SIZE} values",
        values.len()
    );
    let n = values.len();
    let (min, for_width) = range_width(values.iter().copied());
    let deltas = values.windows(2).map(|w| w[1].wrapping_sub(w[0]));
    let (min_delta, delta_width) = range_width(deltas.clone());

    let mut residuals = [0u64; VECTOR_SIZE];
    if n > 1 && delta_width < for_width {
        out.extend_from_slice(&[DELTA]);
        out.extend_from_slice(&(n as u16).to_le_bytes());
        out.push(delta_width as u8);
        out.extend_from_slice(&values[0].to_le_bytes());
        out.extend_from_slice(&min_delta.to_le_bytes());
        for (r, d) in residuals[1..n].iter_mut().zip(deltas) {
            *r = d.wrapping_sub(min_delta) as u64;
        }
        pack(&residuals[..n], delta_width, out);
    } else {
        out.extend_from_slice(&[FOR]);
        out.extend_from_slice(&(n as u16).to_le_bytes());
        out.push(for_width as u8);
        out.extend_from_slice(&min.to_le_bytes());
        for (r, &v) in residuals.iter_mut().zip(values) {
            *r = v.wrapping_sub(min) as u64;
        }
        pack(&residuals[..n], for_width, out);
    }
}

/// Decodes one vector from the front of `input`, appending its values to `out`.
/// Returns the number of bytes consumed.
pub fn decode(input: &[u8], out: &mut Vec<i64>) -> Result<usize> {
    let mut r = ByteReader::new(input);
    let kind = r.u8()?;
    let n = r.u16()? as usize;
    let width = u32::from(r.u8()?);
    if n > VECTOR_SIZE || width > 64 {
        return Err(DecodeError::Corrupt("int: length or width out of range"));
    }
    let base = r.u64()? as i64;
    let min_delta = match kind {
        FOR => 0,
        DELTA => r.u64()? as i64,
        _ => return Err(DecodeError::Corrupt("int: unknown vector kind")),
    };
    let mut residuals = [0u64; VECTOR_SIZE];
    unpack(
        r.take(packed_words(n, width) * 8)?,
        n,
        width,
        &mut residuals,
    )?;
    out.reserve(n);
    if kind == FOR {
        out.extend(residuals[..n].iter().map(|&x| base.wrapping_add(x as i64)));
    } else if n > 0 {
        let mut prev = base;
        out.push(prev);
        for &x in &residuals[1..n] {
            prev = prev.wrapping_add(min_delta.wrapping_add(x as i64));
            out.push(prev);
        }
    }
    Ok(r.position())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn roundtrip(values: &[i64]) -> usize {
        let mut buf = Vec::new();
        encode(values, &mut buf);
        let mut out = Vec::new();
        assert_eq!(decode(&buf, &mut out), Ok(buf.len()));
        assert_eq!(out, values);
        buf.len()
    }

    #[test]
    fn evenly_spaced_timestamps_cost_21_bytes_per_vector() {
        let ts: Vec<i64> = (0..1024).map(|i| 1_700_000_000_000 + i * 1000).collect();
        assert_eq!(roundtrip(&ts), 1 + 2 + 1 + 8 + 8);
    }

    #[test]
    fn jittered_timestamps_pick_delta() {
        let ts: Vec<i64> = (0..1024)
            .map(|i| 1_700_000_000_000 + i * 1000 + (i * 7919) % 50)
            .collect();
        let size = roundtrip(&ts);
        assert!(
            size < 20 + 1024 * 7 / 8 + 8,
            "{size} bytes: delta width should be ≤ 7 bits"
        );
    }

    #[test]
    fn extremes_and_edge_lengths() {
        roundtrip(&[]);
        roundtrip(&[i64::MIN]);
        roundtrip(&[i64::MIN, i64::MAX, 0, -1, i64::MAX, i64::MIN]);
        roundtrip(&vec![42; 1024]);
        roundtrip(
            &(0..1000)
                .map(|i| if i % 2 == 0 { i64::MAX } else { i64::MIN })
                .collect::<Vec<_>>(),
        );
    }
}
