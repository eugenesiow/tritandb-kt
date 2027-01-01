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
//!
//! [`FloatHistogram`] is the query-time form: float counts (rates are not whole), merging
//! across scales and zero-bucket widths, and Prometheus 3's quantile, fraction and variance
//! estimates. At scale `s`, positive bucket `i` holds `(2^(i·2^-s), 2^((i+1)·2^-s)]`, negative
//! bucket `i` the same magnitudes below zero, and the zero bucket
//! `[-zero_threshold, zero_threshold]`.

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

/// Consecutive float bucket counts starting at index `offset`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct FloatBuckets {
    /// Index of the first bucket.
    pub offset: i32,
    /// Counts.
    pub counts: Vec<f64>,
}

impl FloatBuckets {
    fn of(b: &Buckets) -> FloatBuckets {
        FloatBuckets {
            offset: b.offset,
            counts: b.counts.iter().map(|&c| c as f64).collect(),
        }
    }

    /// `2^by` neighbouring buckets merge into one.
    fn downscale(&mut self, by: u32) {
        if by == 0 || self.counts.is_empty() {
            return;
        }
        let first = i64::from(self.offset) >> by;
        let last = (i64::from(self.offset) + self.counts.len() as i64 - 1) >> by;
        let mut counts = vec![0.0; (last - first + 1) as usize];
        for (k, &c) in self.counts.iter().enumerate() {
            counts[(((i64::from(self.offset) + k as i64) >> by) - first) as usize] += c;
        }
        (self.offset, self.counts) = (first as i32, counts);
    }

    /// Adds `sign · other` (same scale).
    fn add(&mut self, other: &FloatBuckets, sign: f64) {
        if other.counts.is_empty() {
            return;
        }
        if self.counts.is_empty() {
            self.offset = other.offset;
        }
        let lo = self.offset.min(other.offset);
        let hi = (i64::from(self.offset) + self.counts.len() as i64)
            .max(i64::from(other.offset) + other.counts.len() as i64);
        if lo < self.offset {
            let mut v = vec![0.0; (self.offset - lo) as usize];
            v.append(&mut self.counts);
            self.counts = v;
            self.offset = lo;
        }
        self.counts.resize((hi - i64::from(lo)) as usize, 0.0);
        let at = (other.offset - self.offset) as usize;
        for (k, &c) in other.counts.iter().enumerate() {
            self.counts[at + k] += sign * c;
        }
    }
}

/// A histogram with float counts.
#[derive(Debug, Clone, PartialEq)]
pub struct FloatHistogram {
    /// Scale.
    pub scale: i8,
    /// Observation count.
    pub count: f64,
    /// Sum of observations.
    pub sum: f64,
    /// Zero bucket half-width.
    pub zero_threshold: f64,
    /// Zero bucket count.
    pub zero_count: f64,
    /// Positive buckets.
    pub positive: FloatBuckets,
    /// Negative buckets.
    pub negative: FloatBuckets,
}

/// Upper bound of (positive) bucket `i` at `scale`.
fn upper(i: i64, scale: i8) -> f64 {
    ((i + 1) as f64 * (-f64::from(scale)).exp2()).exp2()
}

impl FloatHistogram {
    /// The stored histogram with float counts.
    pub fn of(h: &Histogram) -> FloatHistogram {
        FloatHistogram {
            scale: h.scale,
            count: h.count as f64,
            sum: h.sum,
            zero_threshold: h.zero_threshold,
            zero_count: h.zero_count as f64,
            positive: FloatBuckets::of(&h.positive),
            negative: FloatBuckets::of(&h.negative),
        }
    }

    /// An empty histogram at the finest scale (adding to it takes the other's scale).
    pub fn empty() -> FloatHistogram {
        FloatHistogram {
            scale: Histogram::MAX_SCALE,
            count: 0.0,
            sum: 0.0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            positive: FloatBuckets::default(),
            negative: FloatBuckets::default(),
        }
    }

    fn downscale(&mut self, scale: i8) {
        if scale < self.scale {
            let by = (self.scale - scale) as u32;
            self.positive.downscale(by);
            self.negative.downscale(by);
            self.scale = scale;
        }
    }

    /// Widens the zero bucket to `t`: buckets entirely inside it move into it.
    fn widen_zero(&mut self, t: f64) {
        if t <= self.zero_threshold {
            return;
        }
        self.zero_threshold = t;
        for side in [&mut self.positive, &mut self.negative] {
            let mut k = 0;
            while k < side.counts.len() && upper(i64::from(side.offset) + k as i64, self.scale) <= t
            {
                self.zero_count += side.counts[k];
                k += 1;
            }
            side.counts.drain(..k);
            side.offset += k as i32;
        }
    }

    /// Adds `sign · other`, at the coarser scale and wider zero bucket of the two.
    pub fn add(&mut self, other: &FloatHistogram, sign: f64) {
        let mut o = other.clone();
        let scale = self.scale.min(o.scale);
        self.downscale(scale);
        o.downscale(scale);
        let t = self.zero_threshold.max(o.zero_threshold);
        self.widen_zero(t);
        o.widen_zero(t);
        self.count += sign * o.count;
        self.sum += sign * o.sum;
        self.zero_count += sign * o.zero_count;
        self.positive.add(&o.positive, sign);
        self.negative.add(&o.negative, sign);
    }

    /// Every count and the sum times `f`.
    pub fn mul(&mut self, f: f64) {
        self.count *= f;
        self.sum *= f;
        self.zero_count *= f;
        for c in self
            .positive
            .counts
            .iter_mut()
            .chain(&mut self.negative.counts)
        {
            *c *= f;
        }
    }

    /// Buckets in ascending order of value: (lower, upper, count, exponential).
    fn buckets(&self) -> Vec<(f64, f64, f64, bool)> {
        let mut out = Vec::new();
        let n = &self.negative;
        for k in (0..n.counts.len()).rev() {
            let i = i64::from(n.offset) + k as i64;
            out.push((
                -upper(i, self.scale),
                -upper(i - 1, self.scale),
                n.counts[k],
                true,
            ));
        }
        let has_neg = n.counts.iter().any(|&c| c > 0.0);
        let has_pos = self.positive.counts.iter().any(|&c| c > 0.0);
        let t = self.zero_threshold;
        let lo = if has_neg || !has_pos { -t } else { 0.0 };
        let hi = if has_pos || !has_neg { t } else { 0.0 };
        out.push((lo, hi, self.zero_count, false));
        let p = &self.positive;
        for (k, &c) in p.counts.iter().enumerate() {
            let i = i64::from(p.offset) + k as i64;
            out.push((upper(i - 1, self.scale), upper(i, self.scale), c, true));
        }
        out
    }

    /// The histogram as Prometheus' query API shows one: `{"count", "sum", "buckets"}`, each
    /// non-empty bucket as `[boundary_rule, lower, upper, count]` (rule 0: open on the left,
    /// positive buckets; 1: open on the right, negative; 3: closed, the zero bucket).
    /// Numbers are strings, formatted by `fmt`.
    pub fn to_prometheus_json(&self, fmt: impl Fn(f64) -> String) -> String {
        let mut out = format!(
            r#"{{"count":"{}","sum":"{}""#,
            fmt(self.count),
            fmt(self.sum)
        );
        let mut first = true;
        for (lo, hi, c, exp) in self.buckets() {
            if c == 0.0 {
                continue;
            }
            out.push_str(if first { r#","buckets":["# } else { "," });
            first = false;
            let rule = match (exp, lo < 0.0) {
                (false, _) => 3,
                (true, true) => 1,
                (true, false) => 0,
            };
            out.push_str(&format!(
                r#"[{rule},"{}","{}","{}"]"#,
                fmt(lo),
                fmt(hi),
                fmt(c)
            ));
        }
        if !first {
            out.push(']');
        }
        out.push('}');
        out
    }

    /// The estimated variance of the observations, taking each bucket's observations at its
    /// midpoint (geometric for exponential buckets, 0 in the zero bucket), as Prometheus'
    /// `histogram_stdvar` does.
    pub fn stdvar(&self) -> f64 {
        if self.count <= 0.0 {
            return f64::NAN;
        }
        let mean = self.sum / self.count;
        let mut v = 0.0;
        for (lo, hi, c, exp) in self.buckets() {
            if c == 0.0 {
                continue;
            }
            let mid = if !exp {
                0.0
            } else if lo > 0.0 {
                (lo * hi).sqrt()
            } else {
                -(lo * hi).sqrt()
            };
            v += c * (mid - mean) * (mid - mean);
        }
        v / self.count
    }

    /// The `q`-quantile, interpolated exponentially within a bucket (linearly in the zero
    /// bucket), as Prometheus 3 does.
    pub fn quantile(&self, q: f64) -> f64 {
        if q.is_nan() || self.count <= 0.0 || self.count.is_nan() {
            return f64::NAN;
        }
        if q < 0.0 {
            return f64::NEG_INFINITY;
        }
        if q > 1.0 {
            return f64::INFINITY;
        }
        let rank = q * self.count;
        let buckets = self.buckets();
        let mut cum = 0.0;
        let mut last = None;
        for &(lo, hi, c, exp) in &buckets {
            if c <= 0.0 {
                continue;
            }
            last = Some(hi);
            if cum + c >= rank {
                let f = ((rank - cum) / c).clamp(0.0, 1.0);
                return interpolate(lo, hi, f, exp);
            }
            cum += c;
        }
        last.unwrap_or(f64::NAN)
    }

    /// Estimated observations at or below `x`.
    fn rank(&self, x: f64) -> f64 {
        let mut r = 0.0;
        for (lo, hi, c, exp) in self.buckets() {
            if x >= hi {
                r += c;
            } else if x > lo {
                r += c * position(lo, hi, x, exp);
            }
        }
        r
    }

    /// The estimated fraction of observations in `[lo, hi]`.
    pub fn fraction(&self, lo: f64, hi: f64) -> f64 {
        if self.count <= 0.0 || lo.is_nan() || hi.is_nan() {
            return f64::NAN;
        }
        if lo >= hi {
            return 0.0;
        }
        (self.rank(hi) - self.rank(lo)) / self.count
    }
}

/// The value a fraction `f` of the way through a bucket.
fn interpolate(lo: f64, hi: f64, f: f64, exp: bool) -> f64 {
    if !exp || lo == 0.0 || hi == 0.0 || (lo < 0.0) != (hi < 0.0) {
        return lo + (hi - lo) * f;
    }
    let (l, h) = (lo.abs().log2(), hi.abs().log2());
    if lo > 0.0 {
        (l + (h - l) * f).exp2()
    } else {
        -(h + (l - h) * (1.0 - f)).exp2()
    }
}

/// How far `x` lies through a bucket, the inverse of [`interpolate`].
fn position(lo: f64, hi: f64, x: f64, exp: bool) -> f64 {
    if !exp || lo == 0.0 || hi == 0.0 || (lo < 0.0) != (hi < 0.0) {
        return (x - lo) / (hi - lo);
    }
    let (l, h, v) = (lo.abs().log2(), hi.abs().log2(), x.abs().log2());
    if lo > 0.0 {
        (v - l) / (h - l)
    } else {
        1.0 - (v - h) / (l - h)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]
    use super::*;

    fn h(scale: i8, offset: i32, counts: &[u64], zero: u64) -> FloatHistogram {
        FloatHistogram::of(&Histogram {
            scale,
            count: counts.iter().sum::<u64>() + zero,
            sum: 0.0,
            zero_count: zero,
            positive: Buckets {
                offset,
                counts: counts.to_vec(),
            },
            ..Histogram::default()
        })
    }

    fn close(a: f64, b: f64) -> bool {
        (a - b).abs() <= 1e-9 * b.abs().max(1.0)
    }

    #[test]
    fn adding_across_scales_is_exact() {
        // Scale 1: buckets (2^0.5, 2], (2, 2^1.5], (2^1.5, 4]; scale 0 halves the resolution.
        let mut a = h(1, 1, &[1, 2, 3], 0);
        let b = h(0, 1, &[10], 1);
        a.add(&b, 1.0);
        assert_eq!(a.scale, 0);
        // Scale-1 index 1 → 0, 2 and 3 → 1: (1, 2] holds 1, (2, 4] holds 5 + 10.
        assert_eq!(
            a.positive,
            FloatBuckets {
                offset: 0,
                counts: vec![1.0, 15.0]
            }
        );
        assert_eq!((a.count, a.zero_count), (17.0, 1.0));
        let mut c = a.clone();
        c.add(&b, -1.0);
        assert_eq!(c.positive.counts, vec![1.0, 5.0]);
    }

    #[test]
    fn a_wider_zero_bucket_absorbs_buckets() {
        let mut a = h(0, -2, &[4, 1, 1], 0); // (1/4, 1/2], (1/2, 1], (1, 2]
        let mut z = h(0, 0, &[], 2);
        z.zero_threshold = 1.0;
        a.add(&z, 1.0);
        assert_eq!((a.zero_threshold, a.zero_count), (1.0, 7.0));
        // (1/4, 1/2] and (1/2, 1] fit inside [-1, 1]; (1, 2] stays.
        assert_eq!(
            a.positive,
            FloatBuckets {
                offset: 0,
                counts: vec![1.0]
            }
        );
    }

    #[test]
    fn quantiles_interpolate_exponentially() {
        // One bucket (1, 2] holding everything: the median is its geometric midpoint.
        let x = h(0, 0, &[10], 0);
        assert!(close(x.quantile(0.5), 2f64.sqrt()), "{}", x.quantile(0.5));
        assert!(close(x.quantile(1.0), 2.0));
        assert!(x.quantile(-0.1) == f64::NEG_INFINITY && x.quantile(1.1) == f64::INFINITY);
        // Zero bucket then (1, 2]: rank 1 of 4 lands at the zero bucket's top.
        let mut y = h(0, 0, &[3], 1);
        y.zero_threshold = 0.5;
        assert!(close(y.quantile(0.25), 0.5));
        // No negatives: the zero bucket spans [0, 0.5], so rank 0.5 of it is 0.25.
        assert!(close(y.quantile(0.125), 0.25), "{}", y.quantile(0.125));
        // Negative side mirrors.
        let mut n = h(0, 0, &[], 0);
        n.negative = FloatBuckets {
            offset: 0,
            counts: vec![10.0],
        };
        n.count = 10.0;
        assert!(close(n.quantile(0.5), -(2f64.sqrt())));
        assert!(h(0, 0, &[], 0).quantile(0.5).is_nan());
    }

    #[test]
    fn json_as_prometheus_shows_it() {
        let mut x = h(0, 0, &[2, 0, 1], 3);
        x.zero_threshold = 0.5;
        x.sum = 7.5;
        assert_eq!(
            x.to_prometheus_json(|v| format!("{v}")),
            r#"{"count":"6","sum":"7.5","buckets":[[3,"0","0.5","3"],[0,"1","2","2"],[0,"4","8","1"]]}"#
        );
        assert_eq!(
            h(0, 0, &[], 0).to_prometheus_json(|v| format!("{v}")),
            r#"{"count":"0","sum":"0"}"#
        );
    }

    #[test]
    fn variance_from_bucket_midpoints() {
        // Two observations in (1, 2] (midpoint √2) and two in (4, 8] (midpoint √32), mean 3.
        let mut x = h(0, 0, &[2, 0, 2], 0);
        x.sum = 12.0;
        let (a, b) = (2f64.sqrt(), 32f64.sqrt());
        let want = ((a - 3.0).powi(2) * 2.0 + (b - 3.0).powi(2) * 2.0) / 4.0;
        assert!(close(x.stdvar(), want));
    }

    #[test]
    fn fractions_invert_quantiles() {
        let x = h(2, -3, &[1, 4, 9, 4, 1], 1);
        for q in [0.1, 0.33, 0.5, 0.9] {
            let v = x.quantile(q);
            assert!(close(x.fraction(f64::NEG_INFINITY, v), q), "q {q}");
        }
        assert_eq!(x.fraction(3.0, 1.0), 0.0);
        assert!(close(x.fraction(f64::NEG_INFINITY, f64::INFINITY), 1.0));
    }
}
