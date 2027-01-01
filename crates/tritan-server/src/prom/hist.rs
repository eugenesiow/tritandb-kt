//! Native histograms at query time: float counts (rates are not whole), merging across scales
//! and zero-bucket widths, and Prometheus 3's quantile and fraction estimates.
//!
//! Buckets use the OpenTelemetry layout of [`tritan::Histogram`]: at scale `s`, positive
//! bucket `i` holds `(2^(i·2^-s), 2^((i+1)·2^-s)]`, negative bucket `i` the same magnitudes
//! below zero, and the zero bucket `[-zero_threshold, zero_threshold]`.

use tritan::Histogram;

/// Consecutive float bucket counts starting at index `offset`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Side {
    /// Index of the first bucket.
    pub offset: i32,
    /// Counts.
    pub counts: Vec<f64>,
}

impl Side {
    fn of(b: &tritan::Buckets) -> Side {
        Side {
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
    fn add(&mut self, other: &Side, sign: f64) {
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
pub struct FHist {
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
    pub positive: Side,
    /// Negative buckets.
    pub negative: Side,
}

/// Upper bound of (positive) bucket `i` at `scale`.
fn upper(i: i64, scale: i8) -> f64 {
    ((i + 1) as f64 * (-f64::from(scale)).exp2()).exp2()
}

impl FHist {
    /// The stored histogram with float counts.
    pub fn of(h: &Histogram) -> FHist {
        FHist {
            scale: h.scale,
            count: h.count as f64,
            sum: h.sum,
            zero_threshold: h.zero_threshold,
            zero_count: h.zero_count as f64,
            positive: Side::of(&h.positive),
            negative: Side::of(&h.negative),
        }
    }

    /// An empty histogram at the finest scale (adding to it takes the other's scale).
    pub fn empty() -> FHist {
        FHist {
            scale: Histogram::MAX_SCALE,
            count: 0.0,
            sum: 0.0,
            zero_threshold: 0.0,
            zero_count: 0.0,
            positive: Side::default(),
            negative: Side::default(),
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
    pub fn add(&mut self, other: &FHist, sign: f64) {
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
    pub fn to_json(&self, fmt: impl Fn(f64) -> String) -> String {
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
    use super::*;

    fn h(scale: i8, offset: i32, counts: &[u64], zero: u64) -> FHist {
        FHist::of(&Histogram {
            scale,
            count: counts.iter().sum::<u64>() + zero,
            sum: 0.0,
            zero_count: zero,
            positive: tritan::Buckets {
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
            Side {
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
            Side {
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
        n.negative = Side {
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
            x.to_json(|v| format!("{v}")),
            r#"{"count":"6","sum":"7.5","buckets":[[3,"0","0.5","3"],[0,"1","2","2"],[0,"4","8","1"]]}"#
        );
        assert_eq!(
            h(0, 0, &[], 0).to_json(|v| format!("{v}")),
            r#"{"count":"0","sum":"0"}"#
        );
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
