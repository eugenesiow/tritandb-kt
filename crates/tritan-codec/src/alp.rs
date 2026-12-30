//! ALP: Adaptive Lossless floating-Point compression (Afroozeh, Kuffó & Boncz, SIGMOD 2024),
//! with the ALP-RD fallback for "real" doubles.
//!
//! **ALP** exploits the fact that most sensor doubles began as short decimals (`23.4`). Per
//! vector it picks exponents `(e, f)` by sampling, and encodes `d = round(v · 10^e · 10^−f)`.
//! A value is kept only if `d · 10^f · 10^−e` reproduces the exact IEEE-754 bits; otherwise it is
//! stored as an exception (position + raw bits). The integers are FOR + bit-packed
//! ([`crate::bitpack`]). Decoding is a branch-free multiply over the vector, then patching.
//!
//! **ALP-RD** (for high-precision doubles that are not decimals) splits each value's bits at
//! position `p`. The high `64 − p` bits (low variance) are dictionary-coded with at most 8
//! entries, and the low `p` bits are bit-packed. Each vector uses whichever scheme is smaller.
//!
//! Every value round-trips bit-exactly, including NaN payloads, ±0, ±∞ and subnormals.
//!
//! Layouts (little-endian):
//! - ALP:    `0:u8 n:u16 e:u8 f:u8 width:u8 base:i64 exc:u16 packed… pos:u16×exc bits:u64×exc`
//! - ALP-RD: `1:u8 n:u16 p:u8 code_width:u8 dict_len:u8 dict:u16×dict_len right… codes… exc:u16
//!   pos:u16×exc left:u16×exc`
//!
//! See `wiki/concepts/alp-compression.md`.

use crate::bitpack::{pack, packed_words, unpack, width_of};
use crate::bytes::ByteReader;
use crate::{DecodeError, Result, VECTOR_SIZE};

const ALP: u8 = 0;
const ALP_RD: u8 = 1;
const MAX_EXP: usize = 18;
/// 2^52 + 2^51: adding then subtracting rounds to the nearest integer for |x| < 2^51.
const MAGIC: f64 = 6_755_399_441_055_744.0;
const ROUND_LIMIT: f64 = 2_251_799_813_685_248.0; // 2^51

const POW10: [f64; MAX_EXP + 1] = [
    1e0, 1e1, 1e2, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9, 1e10, 1e11, 1e12, 1e13, 1e14, 1e15, 1e16,
    1e17, 1e18,
];
const NEG_POW10: [f64; MAX_EXP + 1] = [
    1e0, 1e-1, 1e-2, 1e-3, 1e-4, 1e-5, 1e-6, 1e-7, 1e-8, 1e-9, 1e-10, 1e-11, 1e-12, 1e-13, 1e-14,
    1e-15, 1e-16, 1e-17, 1e-18,
];

/// Encodes `v` under `(e, f)`, or `None` if the value would be an exception.
#[inline(always)]
fn alp_encode_one(v: f64, e: usize, f: usize) -> Option<i64> {
    let scaled = v * POW10[e] * NEG_POW10[f];
    if scaled.is_nan() || scaled.abs() >= ROUND_LIMIT {
        return None; // NaN, ±∞ or too large for the fast rounding trick
    }
    let d = ((scaled + MAGIC) - MAGIC) as i64;
    (alp_decode_one(d, e, f).to_bits() == v.to_bits()).then_some(d)
}

#[inline(always)]
fn alp_decode_one(d: i64, e: usize, f: usize) -> f64 {
    d as f64 * POW10[f] * NEG_POW10[e]
}

/// Bits charged per exception: a u16 position plus the raw f64.
const EXCEPTION_BITS: u64 = 16 + 64;

/// Estimated encoded bits for `sample` under `(e, f)`: packed width plus exception cost.
fn estimate(sample: &[f64], e: usize, f: usize) -> u64 {
    estimate_within(sample, e, f, u64::MAX).unwrap_or(u64::MAX)
}

/// [`estimate`], or `None` as soon as the exceptions alone cost more than `bound`.
fn estimate_within(sample: &[f64], e: usize, f: usize, bound: u64) -> Option<u64> {
    let (mut min, mut max, mut exceptions) = (i64::MAX, i64::MIN, 0u64);
    for &v in sample {
        match alp_encode_one(v, e, f) {
            Some(d) => {
                min = min.min(d);
                max = max.max(d);
            }
            None => {
                exceptions += 1;
                if exceptions * EXCEPTION_BITS > bound {
                    return None;
                }
            }
        }
    }
    let width = if min > max {
        0
    } else {
        u64::from(width_of(max.wrapping_sub(min) as u64))
    };
    Some(width * sample.len() as u64 + exceptions * EXCEPTION_BITS)
}

fn sample(values: &[f64], k: usize) -> Vec<f64> {
    let step = (values.len() / k).max(1);
    values.iter().step_by(step).take(k).copied().collect()
}

/// First level of the ALP paper's two-level search: rank all `(e, f)` with `f ≤ e` on 8 samples
/// and keep the best 5, best first. [`pick`] is the second level.
fn candidates(values: &[f64]) -> Candidates {
    let coarse = sample(values, 8);
    // Ties prefer larger e then larger f, matching the paper's preference for exact scaling.
    let better = |a: &(u64, usize, usize), b: &(u64, usize, usize)| {
        a.0.cmp(&b.0)
            .then(b.1.cmp(&a.1))
            .then(b.2.cmp(&a.2))
            .is_lt()
    };
    // Keep the 5 best candidates by insertion: same result as a full sort, without allocating.
    let mut top = [(u64::MAX, 0usize, 0usize); 5];
    let mut len = 0;
    for e in 0..=MAX_EXP {
        for f in 0..=e {
            // Later candidates win ties, so one is out only if it costs more than the 5th best:
            // stopping once its exceptions alone do so changes nothing.
            let bound = if len == top.len() {
                top[len - 1].0
            } else {
                u64::MAX
            };
            let Some(cost) = estimate_within(&coarse, e, f, bound) else {
                continue;
            };
            let c = (cost, e, f);
            if len == top.len() && !better(&c, &top[len - 1]) {
                continue;
            }
            let mut i = len.min(top.len() - 1);
            while i > 0 && better(&c, &top[i - 1]) {
                top[i] = top[i - 1];
                i -= 1;
            }
            top[i] = c;
            len = (len + 1).min(top.len());
        }
    }
    let mut c = Candidates::default();
    for (slot, &(_, e, f)) in c.list.iter_mut().zip(&top[..len]) {
        *slot = (e as u8, f as u8);
    }
    c.len = len;
    c
}

/// The second level: the best of `cands` on 32 samples, and whether it encodes all of them.
fn pick(values: &[f64], cands: &Candidates) -> ((usize, usize), bool) {
    let fine = sample(values, 32);
    let best = cands.list[..cands.len]
        .iter()
        .map(|&(e, f)| (usize::from(e), usize::from(f)))
        .map(|(e, f)| (estimate(&fine, e, f), e, f))
        .min_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)).then(b.2.cmp(&a.2)))
        .map_or((0, 0), |(_, e, f)| (e, f));
    let clean = fine
        .iter()
        .all(|&v| alp_encode_one(v, best.0, best.1).is_some());
    (best, clean)
}

/// Candidate exponent pairs from a first-level search.
#[derive(Default)]
struct Candidates {
    list: [(u8, u8); 5],
    len: usize,
}

/// Two-level search for one vector: the best of the top 5 on 32 samples.
fn choose_exponents(values: &[f64]) -> (usize, usize) {
    pick(values, &candidates(values)).0
}

fn encode_alp(values: &[f64], (e, f): (usize, usize), out: &mut Vec<u8>) {
    let n = values.len();
    // Pass 1, branch-free so it vectorises: every value's integer and whether it round-trips
    // (the same test as `alp_encode_one`).
    // Same multiplication order as `alp_encode_one`/`alp_decode_one`: folding the two factors
    // into one would round differently.
    let (up, down, back) = ((POW10[e], NEG_POW10[f]), POW10[f], NEG_POW10[e]);
    let mut ints = [0i64; VECTOR_SIZE];
    let mut ok = [false; VECTOR_SIZE];
    for ((&v, d), ok) in values.iter().zip(&mut ints).zip(&mut ok) {
        let scaled = v * up.0 * up.1;
        let x = ((scaled + MAGIC) - MAGIC) as i64;
        *d = x;
        *ok = scaled.abs() < ROUND_LIMIT && (x as f64 * down * back).to_bits() == v.to_bits();
    }
    let ok = &ok[..n];
    let mut exc_pos: Vec<u16> = Vec::new();
    if ok.iter().any(|&b| !b) {
        exc_pos.extend((0..n).filter(|&i| !ok[i]).map(|i| i as u16));
        // Exceptions take a value already in range so they do not widen the frame.
        let fill = (0..n).find(|&i| ok[i]).map_or(0, |i| ints[i]);
        for &p in &exc_pos {
            ints[p as usize] = fill;
        }
    }
    let ints = &ints[..n];
    let (min, max) = ints
        .iter()
        .fold((i64::MAX, i64::MIN), |(lo, hi), &d| (lo.min(d), hi.max(d)));
    let (min, max) = if n == 0 { (0, 0) } else { (min, max) };
    let width = width_of(max.wrapping_sub(min) as u64);
    out.push(ALP);
    out.extend_from_slice(&(n as u16).to_le_bytes());
    out.extend_from_slice(&[e as u8, f as u8, width as u8]);
    out.extend_from_slice(&min.to_le_bytes());
    out.extend_from_slice(&(exc_pos.len() as u16).to_le_bytes());
    let mut residuals = [0u64; VECTOR_SIZE];
    for (r, &d) in residuals.iter_mut().zip(ints) {
        *r = d.wrapping_sub(min) as u64;
    }
    pack(&residuals[..n], width, out);
    for &p in &exc_pos {
        out.extend_from_slice(&p.to_le_bytes());
    }
    for &p in &exc_pos {
        out.extend_from_slice(&values[p as usize].to_bits().to_le_bytes());
    }
}

/// Chooses the split `p` and dictionary for ALP-RD from a sample. Returns `(p, dict)`.
fn choose_rd(values: &[f64]) -> (u32, Vec<u16>) {
    let s = sample(values, 64);
    let mut best = (u64::MAX, 63u32, Vec::new());
    for p in 48..=63u32 {
        let mut lefts: Vec<u16> = s.iter().map(|v| (v.to_bits() >> p) as u16).collect();
        lefts.sort_unstable();
        let mut freq: Vec<(usize, u16)> = Vec::new();
        for chunk in lefts.chunk_by(|a, b| a == b) {
            freq.push((chunk.len(), chunk[0]));
        }
        freq.sort_unstable_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)));
        freq.truncate(8);
        let covered: usize = freq.iter().map(|x| x.0).sum();
        let code_width = u64::from(width_of(freq.len().saturating_sub(1) as u64));
        let cost =
            s.len() as u64 * (u64::from(p) + code_width) + (s.len() - covered) as u64 * (16 + 16);
        if cost < best.0 {
            best = (cost, p, freq.iter().map(|x| x.1).collect());
        }
    }
    (best.1, best.2)
}

fn encode_alp_rd(values: &[f64], out: &mut Vec<u8>) {
    let n = values.len();
    let (p, dict) = choose_rd(values);
    let code_width = width_of(dict.len().saturating_sub(1) as u64);
    let right_mask = (1u64 << p) - 1;
    let mut rights = Vec::with_capacity(n);
    let mut codes = Vec::with_capacity(n);
    let mut exceptions: Vec<(u16, u16)> = Vec::new();
    for (i, v) in values.iter().enumerate() {
        let bits = v.to_bits();
        let left = (bits >> p) as u16;
        rights.push(bits & right_mask);
        match dict.iter().position(|&d| d == left) {
            Some(c) => codes.push(c as u64),
            None => {
                codes.push(0);
                exceptions.push((i as u16, left));
            }
        }
    }
    out.push(ALP_RD);
    out.extend_from_slice(&(n as u16).to_le_bytes());
    out.extend_from_slice(&[p as u8, code_width as u8, dict.len() as u8]);
    for d in &dict {
        out.extend_from_slice(&d.to_le_bytes());
    }
    pack(&rights, p, out);
    pack(&codes, code_width, out);
    out.extend_from_slice(&(exceptions.len() as u16).to_le_bytes());
    for (pos, _) in &exceptions {
        out.extend_from_slice(&pos.to_le_bytes());
    }
    for (_, left) in &exceptions {
        out.extend_from_slice(&left.to_le_bytes());
    }
}

/// Appends the encoding of `values` (at most [`VECTOR_SIZE`]) to `out`, choosing ALP or ALP-RD,
/// whichever is smaller.
pub fn encode(values: &[f64], out: &mut Vec<u8>) {
    assert!(
        values.len() <= VECTOR_SIZE,
        "alp::encode: {} > {VECTOR_SIZE} values",
        values.len()
    );
    encode_with(values, choose_exponents(values), out);
}

/// Appends `values` (any length) as consecutive vectors, each decodable with [`decode`].
///
/// Like the paper's row-group search, the first level runs once and later vectors only choose
/// among its candidates. A vector that one of them cannot encode exactly on the sample (the
/// data changed) gets a fresh first level, which later vectors then use.
pub fn encode_column(values: &[f64], out: &mut Vec<u8>) {
    let mut cands: Option<Candidates> = None;
    for chunk in values.chunks(VECTOR_SIZE) {
        let (ef, clean) = match &cands {
            Some(c) => pick(chunk, c),
            None => ((0, 0), false),
        };
        let ef = if clean {
            ef
        } else {
            let c = cands.insert(candidates(chunk));
            pick(chunk, c).0
        };
        encode_with(chunk, ef, out);
    }
}

fn encode_with(values: &[f64], ef: (usize, usize), out: &mut Vec<u8>) {
    let start = out.len();
    encode_alp(values, ef, out);
    let alp_len = out.len() - start;
    // ALP-RD only pays off when ALP degrades (many exceptions or wide integers): > 48 bits/value.
    if !values.is_empty() && alp_len * 8 > values.len() * 48 {
        let mut rd = Vec::new();
        encode_alp_rd(values, &mut rd);
        if rd.len() < alp_len {
            out.truncate(start);
            out.extend_from_slice(&rd);
        }
    }
}

/// Decodes one vector from the front of `input`, appending its values to `out`.
/// Returns the number of bytes consumed.
pub fn decode(input: &[u8], out: &mut Vec<f64>) -> Result<usize> {
    let mut r = ByteReader::new(input);
    let kind = r.u8()?;
    let n = r.u16()? as usize;
    if n > VECTOR_SIZE {
        return Err(DecodeError::Corrupt("alp: vector length out of range"));
    }
    let start = out.len();
    match kind {
        ALP => {
            let (e, f, width) = (r.u8()? as usize, r.u8()? as usize, u32::from(r.u8()?));
            if e > MAX_EXP || f > e || width > 64 {
                return Err(DecodeError::Corrupt("alp: exponent or width out of range"));
            }
            let base = r.u64()? as i64;
            let exc = r.u16()? as usize;
            if exc > n {
                return Err(DecodeError::Corrupt("alp: more exceptions than values"));
            }
            let mut residuals = [0u64; VECTOR_SIZE];
            unpack(
                r.take(packed_words(n, width) * 8)?,
                n,
                width,
                &mut residuals,
            )?;
            out.extend(
                residuals[..n]
                    .iter()
                    .map(|&x| alp_decode_one(base.wrapping_add(x as i64), e, f)),
            );
            let positions = r.take(exc * 2)?;
            let bits = r.take(exc * 8)?;
            for (p, b) in positions
                .as_chunks::<2>()
                .0
                .iter()
                .zip(bits.as_chunks::<8>().0)
            {
                let p = u16::from_le_bytes(*p) as usize;
                let v = f64::from_bits(u64::from_le_bytes(*b));
                *out.get_mut(start + p)
                    .filter(|_| p < n)
                    .ok_or(DecodeError::Corrupt("alp: exception position"))? = v;
            }
        }
        ALP_RD => {
            let (p, code_width, dict_len) =
                (u32::from(r.u8()?), u32::from(r.u8()?), r.u8()? as usize);
            if !(48..=63).contains(&p) || dict_len > 8 || code_width > 3 {
                return Err(DecodeError::Corrupt("alp-rd: parameters out of range"));
            }
            let dict: Vec<u16> = (0..dict_len).map(|_| r.u16()).collect::<Result<_>>()?;
            let mut rights = [0u64; VECTOR_SIZE];
            unpack(r.take(packed_words(n, p) * 8)?, n, p, &mut rights)?;
            let mut codes = [0u64; VECTOR_SIZE];
            unpack(
                r.take(packed_words(n, code_width) * 8)?,
                n,
                code_width,
                &mut codes,
            )?;
            let exc = r.u16()? as usize;
            if exc > n {
                return Err(DecodeError::Corrupt("alp-rd: more exceptions than values"));
            }
            let positions = r.take(exc * 2)?;
            let lefts = r.take(exc * 2)?;
            let mut left_of = [0u16; VECTOR_SIZE];
            for i in 0..n {
                // A code with no dictionary entry is only valid if an exception overrides it.
                left_of[i] = dict.get(codes[i] as usize).copied().unwrap_or(u16::MAX);
            }
            let mut patched = [false; VECTOR_SIZE];
            for (pc, lc) in positions
                .as_chunks::<2>()
                .0
                .iter()
                .zip(lefts.as_chunks::<2>().0)
            {
                let pos = u16::from_le_bytes(*pc) as usize;
                if pos >= n {
                    return Err(DecodeError::Corrupt("alp-rd: exception position"));
                }
                left_of[pos] = u16::from_le_bytes(*lc);
                patched[pos] = true;
            }
            for i in 0..n {
                if codes[i] as usize >= dict.len() && !patched[i] {
                    return Err(DecodeError::Corrupt("alp-rd: dictionary code out of range"));
                }
                if u64::from(left_of[i]) >> (64 - p) != 0 {
                    return Err(DecodeError::Corrupt("alp-rd: left part too wide"));
                }
                out.push(f64::from_bits((u64::from(left_of[i]) << p) | rights[i]));
            }
        }
        _ => return Err(DecodeError::Corrupt("alp: unknown vector kind")),
    }
    Ok(r.position())
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The full-sort search `choose_exponents` must match exactly (it prunes and selects).
    fn choose_exponents_by_sort(values: &[f64]) -> (usize, usize) {
        let coarse = sample(values, 8);
        let mut ranked: Vec<(u64, usize, usize)> = (0..=MAX_EXP)
            .flat_map(|e| (0..=e).map(move |f| (e, f)))
            .map(|(e, f)| (estimate(&coarse, e, f), e, f))
            .collect();
        ranked.sort_unstable_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)).then(b.2.cmp(&a.2)));
        let fine = sample(values, 32);
        ranked
            .iter()
            .take(5)
            .map(|&(_, e, f)| (estimate(&fine, e, f), e, f))
            .min_by(|a, b| a.0.cmp(&b.0).then(b.1.cmp(&a.1)).then(b.2.cmp(&a.2)))
            .map_or((0, 0), |(_, e, f)| (e, f))
    }

    /// The per-value encoder `encode_alp` must match byte for byte (it is branch-free).
    fn encode_alp_by_value(values: &[f64], out: &mut Vec<u8>) {
        let n = values.len();
        let (e, f) = choose_exponents(values);
        let mut ints = [0i64; VECTOR_SIZE];
        let mut exc_pos: Vec<u16> = Vec::new();
        let mut fill = None;
        for (i, &v) in values.iter().enumerate() {
            match alp_encode_one(v, e, f) {
                Some(d) => {
                    ints[i] = d;
                    fill.get_or_insert(d);
                }
                None => exc_pos.push(i as u16),
            }
        }
        let fill = fill.unwrap_or(0);
        for &p in &exc_pos {
            ints[p as usize] = fill;
        }
        let min = ints[..n].iter().copied().min().unwrap_or(0);
        let max = ints[..n].iter().copied().max().unwrap_or(0);
        let width = width_of(max.wrapping_sub(min) as u64);
        out.push(ALP);
        out.extend_from_slice(&(n as u16).to_le_bytes());
        out.extend_from_slice(&[e as u8, f as u8, width as u8]);
        out.extend_from_slice(&min.to_le_bytes());
        out.extend_from_slice(&(exc_pos.len() as u16).to_le_bytes());
        let residuals: Vec<u64> = ints[..n]
            .iter()
            .map(|&d| d.wrapping_sub(min) as u64)
            .collect();
        pack(&residuals, width, out);
        for &p in &exc_pos {
            out.extend_from_slice(&p.to_le_bytes());
        }
        for &p in &exc_pos {
            out.extend_from_slice(&values[p as usize].to_bits().to_le_bytes());
        }
    }

    fn random_vectors(cases: usize) -> impl Iterator<Item = Vec<f64>> {
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        (0..cases).map(move |case| {
            let n = (next() % (VECTOR_SIZE as u64 + 1)) as usize;
            let decimals = case as i32 % 8;
            (0..n)
                .map(|_| match next() % 12 {
                    0 => f64::from_bits(next()),
                    1 => f64::NAN,
                    2 => [0.0, -0.0, f64::INFINITY, 3e15, -2.5e18][(next() % 5) as usize],
                    _ => (next() % 1_000_000) as f64 / 10f64.powi(decimals),
                })
                .collect()
        })
    }

    #[test]
    fn column_roundtrips_and_stays_compact_when_data_changes() {
        // Vectors of different kinds back to back: 1 decimal, 3 decimals, raw doubles, NaNs.
        let mut column = Vec::new();
        for (i, values) in random_vectors(64).enumerate() {
            column.extend(values.into_iter().take(if i % 3 == 0 { 1024 } else { 700 }));
        }
        let mut got = Vec::new();
        encode_column(&column, &mut got);
        let mut decoded = Vec::new();
        let mut pos = 0;
        while pos < got.len() {
            pos += decode(&got[pos..], &mut decoded).expect("decode");
        }
        let bits = |v: &[f64]| v.iter().map(|x| x.to_bits()).collect::<Vec<_>>();
        assert_eq!(bits(&decoded), bits(&column));
        // Never much worse than searching every vector afresh.
        let mut fresh = Vec::new();
        for chunk in column.chunks(VECTOR_SIZE) {
            encode(chunk, &mut fresh);
        }
        assert!(
            got.len() <= fresh.len() + fresh.len() / 50,
            "{} vs {}",
            got.len(),
            fresh.len()
        );
    }

    #[test]
    fn vector_encoder_matches_per_value() {
        for (case, values) in random_vectors(2000).enumerate() {
            let (mut got, mut want) = (Vec::new(), Vec::new());
            encode_alp(&values, choose_exponents(&values), &mut got);
            encode_alp_by_value(&values, &mut want);
            assert_eq!(got, want, "case {case}");
        }
    }

    #[test]
    fn exponent_search_matches_full_sort() {
        let mut x = 0x9E37_79B9_7F4A_7C15u64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        for case in 0..2000 {
            let n = 1 + (next() % VECTOR_SIZE as u64) as usize;
            let decimals = case % 8;
            let values: Vec<f64> = (0..n)
                .map(|_| match next() % 10 {
                    0 => f64::from_bits(next()),
                    1 => f64::NAN,
                    _ => (next() % 1_000_000) as f64 / 10f64.powi(decimals),
                })
                .collect();
            assert_eq!(
                choose_exponents(&values),
                choose_exponents_by_sort(&values),
                "case {case}"
            );
        }
    }

    fn roundtrip(values: &[f64]) -> Vec<u8> {
        let mut buf = Vec::new();
        encode(values, &mut buf);
        let mut out = Vec::new();
        assert_eq!(decode(&buf, &mut out), Ok(buf.len()));
        let got: Vec<u64> = out.iter().map(|v| v.to_bits()).collect();
        let want: Vec<u64> = values.iter().map(|v| v.to_bits()).collect();
        assert_eq!(got, want);
        buf
    }

    #[test]
    fn decimal_sensor_data_packs_tightly_without_exceptions() {
        // One decimal place in [20.0, 71.1]: 512 distinct integers → 9 bits/value.
        let v: Vec<f64> = (0..1024)
            .map(|i| 20.0 + ((i * 37) % 512) as f64 / 10.0)
            .collect();
        let buf = roundtrip(&v);
        assert_eq!(buf[0], ALP);
        assert_eq!(u16::from_le_bytes([buf[14], buf[15]]), 0, "no exceptions");
        assert!(buf.len() <= 16 + 1024 * 9 / 8, "{} bytes", buf.len());
    }

    #[test]
    fn special_values_roundtrip_as_exceptions() {
        let specials = [
            0.0,
            -0.0,
            f64::NAN,
            -f64::NAN,
            f64::INFINITY,
            f64::NEG_INFINITY,
            5e-324,
            f64::MAX,
            f64::MIN_POSITIVE,
        ];
        let v: Vec<f64> = (0..1024)
            .map(|i| {
                if i % 10 == 0 {
                    specials[i / 10 % specials.len()]
                } else {
                    i as f64 * 0.25
                }
            })
            .collect();
        roundtrip(&v);
        roundtrip(&specials);
    }

    #[test]
    fn high_precision_doubles_fall_back_to_rd() {
        let mut x = 0x2545_F491_4F6C_DD1Du64;
        let v: Vec<f64> = (0..1024)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                1000.0 + (x >> 11) as f64 / (1u64 << 53) as f64 // full 52-bit mantissas
            })
            .collect();
        let buf = roundtrip(&v);
        assert_eq!(buf[0], ALP_RD);
        assert!(
            buf.len() < 1024 * 8,
            "RD must beat raw: {} bytes",
            buf.len()
        );
    }

    #[test]
    fn edge_lengths() {
        roundtrip(&[]);
        roundtrip(&[1.5]);
        roundtrip(&[f64::NAN]);
        roundtrip(&vec![3.25; 1024]);
        roundtrip(&(0..777).map(|i| i as f64 / 3.0).collect::<Vec<_>>());
    }
}
