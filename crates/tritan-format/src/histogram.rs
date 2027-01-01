//! Native (exponential) histograms: the value of a `Histogram` column, and its column codec.
//!
//! One value is a whole histogram at one instant, in the OpenTelemetry exponential layout:
//! at scale `s` the base is `2^(2^-s)` and bucket `i` holds observations in
//! `(base^i, base^(i+1)]`. Prometheus native histograms (schema −4..8) use the same bases; their
//! bucket index is one more than ours, converted at ingest. Counts are integers.
//!
//! Column encoding (the non-null values, in row order), as sections of `u32` byte length plus
//! codec vectors:
//!
//! ```text
//! int:  scale, count, zero_count, positive offset, positive length, negative offset,
//!       negative length
//! alp:  sum, min, max, zero_threshold
//! int:  positive bucket counts, then negative, flattened; each the difference from the
//!       previous row's count for the same bucket (same scale), else from zero
//! ```
//!
//! Cumulative histograms change little between rows, so the differences are small and the
//! integer codec packs them tightly.

use crate::{Cursor, FormatError, Result};
use tritan_codec::{VECTOR_SIZE, alp, int};

/// Lowest scale (OpenTelemetry's lower bound).
pub const MIN_SCALE: i8 = -10;
/// Highest scale (OpenTelemetry's upper bound).
pub const MAX_SCALE: i8 = 20;
/// Most buckets one side of a histogram may span.
pub const MAX_BUCKETS: usize = 1 << 14;
/// The Prometheus stale marker: a histogram whose `sum` has these bits is a staleness marker.
pub const STALE_NAN: u64 = 0x7ff0_0000_0000_0002;

/// Consecutive buckets starting at index `offset`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Buckets {
    /// Index of the first bucket.
    pub offset: i32,
    /// Observation count of each bucket.
    pub counts: Vec<u64>,
}

impl Buckets {
    /// Count of bucket `i` (zero outside the span).
    pub fn get(&self, i: i64) -> u64 {
        usize::try_from(i - i64::from(self.offset))
            .ok()
            .and_then(|k| self.counts.get(k))
            .copied()
            .unwrap_or(0)
    }

    /// The buckets at a scale `by` steps coarser: `2^by` neighbours merge into one.
    pub fn downscale(&self, by: u32) -> Buckets {
        if by == 0 || self.counts.is_empty() {
            return self.clone();
        }
        let first = i64::from(self.offset) >> by;
        let last = (i64::from(self.offset) + self.counts.len() as i64 - 1) >> by;
        let mut counts = vec![0u64; (last - first + 1) as usize];
        for (k, &c) in self.counts.iter().enumerate() {
            let i = (i64::from(self.offset) + k as i64) >> by;
            counts[(i - first) as usize] += c;
        }
        Buckets {
            offset: first as i32,
            counts,
        }
    }
}

/// One exponential histogram.
#[derive(Debug, Clone, PartialEq)]
pub struct Histogram {
    /// Resolution: [`MIN_SCALE`]..=[`MAX_SCALE`].
    pub scale: i8,
    /// Total observations (zero bucket and both sides included).
    pub count: u64,
    /// Sum of observations (NaN if unknown; [`STALE_NAN`] marks a stale histogram).
    pub sum: f64,
    /// Smallest observation (NaN if unknown).
    pub min: f64,
    /// Largest observation (NaN if unknown).
    pub max: f64,
    /// Width of the zero bucket: observations with `|x| ≤ zero_threshold` count there.
    pub zero_threshold: f64,
    /// Observations in the zero bucket.
    pub zero_count: u64,
    /// Buckets of positive observations.
    pub positive: Buckets,
    /// Buckets of negative observations, indexed by magnitude.
    pub negative: Buckets,
}

impl Default for Histogram {
    fn default() -> Self {
        Histogram {
            scale: 0,
            count: 0,
            sum: 0.0,
            min: f64::NAN,
            max: f64::NAN,
            zero_threshold: 0.0,
            zero_count: 0,
            positive: Buckets::default(),
            negative: Buckets::default(),
        }
    }
}

impl Histogram {
    /// Most buckets one side may span ([`MAX_BUCKETS`]).
    pub const MAX_BUCKETS: usize = MAX_BUCKETS;
    /// Highest scale ([`MAX_SCALE`]).
    pub const MAX_SCALE: i8 = MAX_SCALE;

    /// True if this is a Prometheus staleness marker.
    pub fn is_stale(&self) -> bool {
        self.sum.to_bits() == STALE_NAN
    }

    /// A staleness marker.
    pub fn stale() -> Histogram {
        Histogram {
            sum: f64::from_bits(STALE_NAN),
            ..Histogram::default()
        }
    }

    /// Checks the scale and bucket spans.
    pub fn validate(&self) -> std::result::Result<(), String> {
        if !(MIN_SCALE..=MAX_SCALE).contains(&self.scale) {
            return Err(format!("histogram scale {} out of range", self.scale));
        }
        for b in [&self.positive, &self.negative] {
            if b.counts.len() > MAX_BUCKETS {
                return Err(format!(
                    "histogram spans {} buckets, over {MAX_BUCKETS}",
                    b.counts.len()
                ));
            }
            if i64::from(b.offset) + b.counts.len() as i64 > i64::from(i32::MAX) {
                return Err("histogram bucket index overflows".into());
            }
        }
        Ok(())
    }

    /// True if `self`, following `prev` in a cumulative stream, starts a new count: its
    /// observation count fell.
    pub fn is_reset_after(&self, prev: &Histogram) -> bool {
        self.count < prev.count
    }

    /// Approximate heap footprint in bytes.
    pub fn heap_size(&self) -> usize {
        std::mem::size_of::<Histogram>()
            + 8 * (self.positive.counts.len() + self.negative.counts.len())
    }
}

fn section(out: &mut Vec<u8>, f: impl FnOnce(&mut Vec<u8>)) {
    let at = out.len();
    out.extend_from_slice(&[0; 4]);
    f(out);
    let len = (out.len() - at - 4) as u32;
    out[at..at + 4].copy_from_slice(&len.to_le_bytes());
}

fn ints(out: &mut Vec<u8>, v: impl Iterator<Item = i64>) {
    let v: Vec<i64> = v.collect();
    section(out, |out| {
        for chunk in v.chunks(VECTOR_SIZE) {
            int::encode(chunk, out);
        }
    });
}

fn floats(out: &mut Vec<u8>, v: impl Iterator<Item = f64>) {
    let v: Vec<f64> = v.collect();
    section(out, |out| alp::encode_column(&v, out));
}

/// Each bucket's count minus the previous row's for the same bucket (same scale), flattened.
fn deltas<'a>(
    rows: &'a [Histogram],
    side: impl Fn(&Histogram) -> &Buckets + 'a,
) -> impl Iterator<Item = i64> + 'a {
    rows.iter().enumerate().flat_map(move |(r, h)| {
        let prev = r
            .checked_sub(1)
            .map(|p| &rows[p])
            .filter(|p| p.scale == h.scale)
            .map(&side);
        let b = side(h);
        b.counts.iter().enumerate().map(move |(k, &c)| {
            let before = prev.map_or(0, |p| p.get(i64::from(b.offset) + k as i64));
            c.wrapping_sub(before) as i64
        })
    })
}

/// Appends the column encoding of `rows` (validated) to `out`.
pub(crate) fn encode_column(rows: &[Histogram], out: &mut Vec<u8>) {
    ints(out, rows.iter().map(|h| i64::from(h.scale)));
    ints(out, rows.iter().map(|h| h.count as i64));
    ints(out, rows.iter().map(|h| h.zero_count as i64));
    ints(out, rows.iter().map(|h| i64::from(h.positive.offset)));
    ints(out, rows.iter().map(|h| h.positive.counts.len() as i64));
    ints(out, rows.iter().map(|h| i64::from(h.negative.offset)));
    ints(out, rows.iter().map(|h| h.negative.counts.len() as i64));
    floats(out, rows.iter().map(|h| h.sum));
    floats(out, rows.iter().map(|h| h.min));
    floats(out, rows.iter().map(|h| h.max));
    floats(out, rows.iter().map(|h| h.zero_threshold));
    ints(
        out,
        deltas(rows, |h| &h.positive).chain(deltas(rows, |h| &h.negative)),
    );
}

fn take_section<'a>(c: &mut Cursor<'a>) -> Result<&'a [u8]> {
    let len = c.u32()? as usize;
    c.take(len)
}

fn read_ints(c: &mut Cursor<'_>, n: usize) -> Result<Vec<i64>> {
    let data = take_section(c)?;
    let mut out = Vec::with_capacity(n);
    let mut pos = 0;
    while out.len() < n {
        pos += int::decode(&data[pos..], &mut out)?;
    }
    if out.len() != n || pos != data.len() {
        return Err(FormatError::Corrupt(
            "histogram: integer stream length mismatch",
        ));
    }
    Ok(out)
}

fn read_floats(c: &mut Cursor<'_>, n: usize) -> Result<Vec<f64>> {
    let data = take_section(c)?;
    let mut out = Vec::with_capacity(n);
    let mut pos = 0;
    while out.len() < n {
        pos += alp::decode(&data[pos..], &mut out)?;
    }
    if out.len() != n || pos != data.len() {
        return Err(FormatError::Corrupt(
            "histogram: float stream length mismatch",
        ));
    }
    Ok(out)
}

fn lengths(v: &[i64]) -> Result<Vec<usize>> {
    v.iter()
        .map(|&x| {
            usize::try_from(x)
                .ok()
                .filter(|&x| x <= MAX_BUCKETS)
                .ok_or(FormatError::Corrupt("histogram: bucket span out of range"))
        })
        .collect()
}

fn offsets(v: &[i64], lens: &[usize]) -> Result<Vec<i32>> {
    v.iter()
        .zip(lens)
        .map(|(&x, &n)| {
            i32::try_from(x)
                .ok()
                .filter(|&o| i64::from(o) + n as i64 <= i64::from(i32::MAX))
                .ok_or(FormatError::Corrupt(
                    "histogram: bucket offset out of range",
                ))
        })
        .collect()
}

/// Decodes `n` histograms from a column encoding.
pub(crate) fn decode_column(data: &[u8], n: usize) -> Result<Vec<Histogram>> {
    let mut c = Cursor::new(data);
    let scale = read_ints(&mut c, n)?;
    let count = read_ints(&mut c, n)?;
    let zero_count = read_ints(&mut c, n)?;
    let pos_offset = read_ints(&mut c, n)?;
    let pos_len = lengths(&read_ints(&mut c, n)?)?;
    let neg_offset = read_ints(&mut c, n)?;
    let neg_len = lengths(&read_ints(&mut c, n)?)?;
    let pos_offset = offsets(&pos_offset, &pos_len)?;
    let neg_offset = offsets(&neg_offset, &neg_len)?;
    let sum = read_floats(&mut c, n)?;
    let min = read_floats(&mut c, n)?;
    let max = read_floats(&mut c, n)?;
    let zero_threshold = read_floats(&mut c, n)?;
    let total: usize = pos_len.iter().chain(&neg_len).sum();
    if total > crate::block::MAX_BLOCK_BUCKETS {
        return Err(FormatError::Corrupt("histogram: too many buckets"));
    }
    let counts = read_ints(&mut c, total)?;
    if c.position() != data.len() {
        return Err(FormatError::Corrupt("histogram: trailing bytes"));
    }
    let mut rows: Vec<Histogram> = Vec::with_capacity(n);
    for r in 0..n {
        let scale = i8::try_from(scale[r])
            .ok()
            .filter(|s| (MIN_SCALE..=MAX_SCALE).contains(s))
            .ok_or(FormatError::Corrupt("histogram: scale out of range"))?;
        rows.push(Histogram {
            scale,
            count: count[r] as u64,
            sum: sum[r],
            min: min[r],
            max: max[r],
            zero_threshold: zero_threshold[r],
            zero_count: zero_count[r] as u64,
            positive: Buckets {
                offset: pos_offset[r],
                counts: Vec::with_capacity(pos_len[r]),
            },
            negative: Buckets {
                offset: neg_offset[r],
                counts: Vec::with_capacity(neg_len[r]),
            },
        });
    }
    // Undo the differences, positive side of every row first, then negative.
    let mut k = 0;
    for negative in [false, true] {
        for r in 0..n {
            let (done, rest) = rows.split_at_mut(r);
            let h = &mut rest[0];
            let prev = done
                .last()
                .filter(|p| p.scale == h.scale)
                .map(|p| if negative { &p.negative } else { &p.positive });
            let (len, b) = if negative {
                (neg_len[r], &mut h.negative)
            } else {
                (pos_len[r], &mut h.positive)
            };
            for j in 0..len {
                let before = prev.map_or(0, |p| p.get(i64::from(b.offset) + j as i64));
                b.counts.push(before.wrapping_add(counts[k] as u64));
                k += 1;
            }
        }
    }
    Ok(rows)
}
