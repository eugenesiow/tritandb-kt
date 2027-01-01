//! Per-field, per-block summary statistics (small materialised aggregates / zone maps).
//!
//! These let a query answer `count`, `sum`, `avg`, `min`, `max`, `first`, `last`, the
//! time-weighted average and M4 for a fully covered block without decoding it (see
//! `wiki/concepts/zone-maps.md`, `wiki/concepts/time-weighted-aggregation.md`).
//!
//! Definitions, over the field's non-null values in timestamp order:
//! - `count`: number of non-null values (NaN included). `t_first` and `t_last` are the timestamps
//!   of the first and last non-null values.
//! - Floats: `nans` counts NaN values. `sum`, `min`, `max` and `integral` ignore NaN. `first`
//!   and `last` are the raw first and last values (possibly NaN). `t_min` and `t_max` are the
//!   timestamps of the first occurrence of the minimum and maximum.
//! - `integral`: the LOCF (step-function) integral `Σ vᵢ · (tᵢ₊₁ − tᵢ)` over consecutive non-null
//!   values, in value × timestamp units. Time-weighted average = `integral / (t_last − t_first)`.
//!   The step after the block's last value is not included; it is completed at query time from
//!   the next block's `t_first`.
//! - `increase` (block version 2 and later): the reset-adjusted increase of a counter,
//!   `Σ step(vᵢ₋₁, vᵢ)` over pairs of consecutive values that are both non-NaN (a NaN, such as
//!   a Prometheus stale marker, breaks the chain), where `step(a, b)` is `b − a` if
//!   `b ≥ a` and `b` otherwise (the counter restarted from zero). NaN when unknown: summaries
//!   of version 1 blocks.
//! - Integers: `sum` is exact (`i128`).
//! - Booleans: `trues`, `first`, `last`.
//! - Histograms: a staleness marker (see `histogram::STALE_NAN`) is counted in `count` and
//!   `stale` and left out of everything else. `count_sum` and `sum_sum` add up the observation
//!   counts and sums (the increase of a delta series); `count_increase` and `sum_increase` are
//!   the reset-adjusted increases of a cumulative series, over consecutive pairs of non-stale
//!   histograms, a fall in the observation count being a reset. `first` and `last` are the
//!   first and last histograms' counts and sums (a stale one's sum is the marker); `min` and `max` the extremes of the
//!   observations (NaN when unknown). An unknown (NaN) histogram sum makes the sum statistics
//!   NaN.

use crate::{ColumnType, Cursor, Histogram, Result, Values};

/// Summary of one column in one block.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Summary {
    /// Non-null value count.
    pub count: u32,
    /// Timestamp of the first non-null value (0 when `count == 0`).
    pub t_first: i64,
    /// Timestamp of the last non-null value (0 when `count == 0`).
    pub t_last: i64,
    /// Type-specific statistics.
    pub stats: Stats,
}

/// Type-specific statistics.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum Stats {
    /// Floating-point column.
    F64 {
        /// NaN values (counted in `count`, excluded from the other statistics).
        nans: u32,
        /// Sum of non-NaN values.
        sum: f64,
        /// Minimum non-NaN value (NaN if there is none).
        min: f64,
        /// Maximum non-NaN value (NaN if there is none).
        max: f64,
        /// First value.
        first: f64,
        /// Last value.
        last: f64,
        /// Timestamp of the first occurrence of `min`.
        t_min: i64,
        /// Timestamp of the first occurrence of `max`.
        t_max: i64,
        /// LOCF integral of non-NaN values.
        integral: f64,
        /// Reset-adjusted increase (NaN if unknown).
        increase: f64,
    },
    /// Integer column.
    I64 {
        /// Exact sum.
        sum: i128,
        /// Minimum value.
        min: i64,
        /// Maximum value.
        max: i64,
        /// First value.
        first: i64,
        /// Last value.
        last: i64,
        /// Timestamp of the first occurrence of `min`.
        t_min: i64,
        /// Timestamp of the first occurrence of `max`.
        t_max: i64,
        /// LOCF integral.
        integral: f64,
        /// Reset-adjusted increase (NaN if unknown).
        increase: f64,
    },
    /// Boolean column.
    Bool {
        /// Number of `true` values.
        trues: u32,
        /// First value.
        first: bool,
        /// Last value.
        last: bool,
    },
    /// String column (count and timestamps only).
    Str,
    /// Histogram column.
    Histogram(HistStats),
}

/// Statistics of a histogram column.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct HistStats {
    /// Staleness markers (counted in `count`, excluded from the rest).
    pub stale: u32,
    /// Sum of the histograms' observation counts.
    pub count_sum: f64,
    /// Sum of the histograms' sums.
    pub sum_sum: f64,
    /// Reset-adjusted increase of the observation count.
    pub count_increase: f64,
    /// Increase of the sum (restarting from zero where the count resets).
    pub sum_increase: f64,
    /// Observation count of the first histogram (0 if none).
    pub first_count: u64,
    /// Sum of the first histogram (NaN if none).
    pub first_sum: f64,
    /// Observation count of the last histogram (0 if none).
    pub last_count: u64,
    /// Sum of the last histogram (NaN if none).
    pub last_sum: f64,
    /// Smallest observation (NaN if unknown).
    pub min: f64,
    /// Largest observation (NaN if unknown).
    pub max: f64,
}

impl HistStats {
    fn compute(v: &[Histogram]) -> HistStats {
        let mut s = HistStats {
            stale: 0,
            count_sum: 0.0,
            sum_sum: 0.0,
            count_increase: 0.0,
            sum_increase: 0.0,
            first_count: 0,
            first_sum: f64::NAN,
            last_count: 0,
            last_sum: f64::NAN,
            min: f64::NAN,
            max: f64::NAN,
        };
        if let (Some(f), Some(l)) = (v.first(), v.last()) {
            (s.first_count, s.first_sum) = (f.count, f.sum);
            (s.last_count, s.last_sum) = (l.count, l.sum);
        }
        let mut prev: Option<&Histogram> = None;
        for h in v {
            if h.is_stale() {
                s.stale += 1;
                prev = None;
                continue;
            }
            s.count_sum += h.count as f64;
            s.sum_sum += h.sum;
            if let Some(p) = prev {
                let (dc, ds) = hist_step(p.count, p.sum, h.count, h.sum);
                s.count_increase += dc;
                s.sum_increase += ds;
            }
            s.min = min_nan(s.min, h.min);
            s.max = max_nan(s.max, h.max);
            prev = Some(h);
        }
        s
    }

    /// Merges `next`'s statistics into `self`'s, `last` included. `appended`: `next`'s
    /// histograms directly follow `self`'s in the same series, so the step between them counts.
    fn merge(&mut self, next: &HistStats, appended: bool) {
        if appended && !is_stale(self.last_sum) && !is_stale(next.first_sum) {
            let (dc, ds) = hist_step(
                self.last_count,
                self.last_sum,
                next.first_count,
                next.first_sum,
            );
            self.count_increase += dc;
            self.sum_increase += ds;
        }
        self.stale += next.stale;
        self.count_sum += next.count_sum;
        self.sum_sum += next.sum_sum;
        self.count_increase += next.count_increase;
        self.sum_increase += next.sum_increase;
        self.min = min_nan(self.min, next.min);
        self.max = max_nan(self.max, next.max);
        (self.last_count, self.last_sum) = (next.last_count, next.last_sum);
    }
}

fn is_stale(sum: f64) -> bool {
    sum.to_bits() == crate::histogram::STALE_NAN
}

/// The increases of a cumulative histogram's count and sum from one histogram to the next.
fn hist_step(c0: u64, s0: f64, c1: u64, s1: f64) -> (f64, f64) {
    if c1 < c0 {
        (c1 as f64, s1)
    } else {
        ((c1 - c0) as f64, s1 - s0)
    }
}

fn min_nan(a: f64, b: f64) -> f64 {
    if a.is_nan() || b < a { b } else { a }
}

fn max_nan(a: f64, b: f64) -> f64 {
    if a.is_nan() || b > a { b } else { a }
}

/// Encoded summary size in bytes for a column type, in a block of format `version`.
pub(crate) fn encoded_len(ty: ColumnType, version: u16) -> usize {
    let increase = if version >= 2 { 8 } else { 0 };
    16 + match ty {
        ColumnType::F64 => 4 + 8 * 8 + increase,
        ColumnType::I64 => 16 + 8 * 7 + increase,
        ColumnType::Bool => 4 + 2,
        ColumnType::Str => 0,
        ColumnType::Histogram => 4 + 8 * 10,
    }
}

/// A counter's increase from `a` to the next value `b`: a fall is a restart from zero.
fn step(a: f64, b: f64) -> f64 {
    if b >= a { b - a } else { b }
}

impl Summary {
    /// The summary of no values of type `ty`.
    pub fn empty(ty: ColumnType) -> Summary {
        Summary::compute(
            &[],
            &match ty {
                ColumnType::F64 => Values::F64(Vec::new()),
                ColumnType::I64 => Values::I64(Vec::new()),
                ColumnType::Bool => Values::Bool(Vec::new()),
                ColumnType::Str => Values::Str(Vec::new()),
                ColumnType::Histogram => Values::Histogram(Vec::new()),
            },
        )
    }

    /// Extends `self` with `next`, the summary of values that all come after `self`'s in time
    /// (`next.t_first > self.t_last`). The result equals [`compute`](Self::compute) over both
    /// sequences concatenated, up to floating-point rounding of sums: the integral gains the
    /// step from `self`'s last value to `next`'s first timestamp.
    pub fn append(&mut self, next: &Summary) {
        if next.count == 0 {
            return;
        }
        if self.count == 0 {
            *self = *next;
            return;
        }
        let gap = next.t_first.wrapping_sub(self.t_last) as u64 as f64;
        self.merge_stats(next, Some(gap));
        self.count += next.count;
        self.t_last = next.t_last;
    }

    /// Combines `self` with `other`, values of another series over the same span, in any time
    /// order: counts, sums, minima and maxima merge, first and last go by timestamp (ties keep
    /// `self`), and the integral is no longer meaningful (it is set to NaN).
    pub fn combine(&mut self, other: &Summary) {
        if other.count == 0 {
            self.drop_integral();
            return;
        }
        if self.count == 0 {
            *self = *other;
            self.drop_integral();
            return;
        }
        let first = if other.t_first < self.t_first {
            *other
        } else {
            *self
        };
        let last = if other.t_last > self.t_last {
            *other
        } else {
            *self
        };
        self.merge_stats(other, None);
        self.set_ends(&first, &last);
        self.count += other.count;
        self.t_first = first.t_first;
        self.t_last = last.t_last;
        self.drop_integral();
    }

    fn drop_integral(&mut self) {
        match &mut self.stats {
            Stats::F64 { integral, .. } | Stats::I64 { integral, .. } => *integral = f64::NAN,
            Stats::Bool { .. } | Stats::Str | Stats::Histogram(_) => {}
        }
    }

    /// Takes `first` from `a` and `last` from `b`.
    fn set_ends(&mut self, a: &Summary, b: &Summary) {
        match (&mut self.stats, a.stats, b.stats) {
            (
                Stats::F64 { first, last, .. },
                Stats::F64 { first: f, .. },
                Stats::F64 { last: l, .. },
            ) => {
                (*first, *last) = (f, l);
            }
            (
                Stats::I64 { first, last, .. },
                Stats::I64 { first: f, .. },
                Stats::I64 { last: l, .. },
            ) => {
                (*first, *last) = (f, l);
            }
            (
                Stats::Bool { first, last, .. },
                Stats::Bool { first: f, .. },
                Stats::Bool { last: l, .. },
            ) => {
                (*first, *last) = (f, l);
            }
            (Stats::Histogram(h), Stats::Histogram(f), Stats::Histogram(l)) => {
                (h.first_count, h.first_sum) = (f.first_count, f.first_sum);
                (h.last_count, h.last_sum) = (l.last_count, l.last_sum);
            }
            _ => {}
        }
    }

    /// Merges counts, sums, extremes (ties keep `self`'s, the earlier) and `last` from `next`.
    /// With `gap`, `next` follows `self` in time and the integral is extended across the gap.
    fn merge_stats(&mut self, next: &Summary, gap: Option<f64>) {
        match (&mut self.stats, next.stats) {
            (
                Stats::F64 {
                    nans,
                    sum,
                    min,
                    max,
                    last,
                    t_min,
                    t_max,
                    integral,
                    increase,
                    ..
                },
                Stats::F64 {
                    nans: n2,
                    sum: s2,
                    min: mn2,
                    max: mx2,
                    first: f2,
                    last: l2,
                    t_min: tmn2,
                    t_max: tmx2,
                    integral: i2,
                    increase: inc2,
                },
            ) => {
                // Appended: the step across the boundary counts (not from or to a NaN).
                // Combined (other series): increases add.
                let across = match gap {
                    Some(_) if !last.is_nan() && !f2.is_nan() => step(*last, f2),
                    _ => 0.0,
                };
                *increase += across + inc2;
                if let Some(gap) = gap {
                    // As in `compute`: a NaN holds for its step but adds nothing.
                    let step = if last.is_nan() { 0.0 } else { *last * gap };
                    *integral += step + i2;
                }
                *nans += n2;
                if !mn2.is_nan() && (min.is_nan() || mn2 < *min || (mn2 == *min && tmn2 < *t_min)) {
                    (*min, *t_min) = (mn2, tmn2);
                }
                if !mx2.is_nan() && (max.is_nan() || mx2 > *max || (mx2 == *max && tmx2 < *t_max)) {
                    (*max, *t_max) = (mx2, tmx2);
                }
                *sum += s2;
                *last = l2;
            }
            (
                Stats::I64 {
                    sum,
                    min,
                    max,
                    last,
                    t_min,
                    t_max,
                    integral,
                    increase,
                    ..
                },
                Stats::I64 {
                    sum: s2,
                    min: mn2,
                    max: mx2,
                    first: f2,
                    last: l2,
                    t_min: tmn2,
                    t_max: tmx2,
                    integral: i2,
                    increase: inc2,
                },
            ) => {
                let across = match gap {
                    Some(_) => step(*last as f64, f2 as f64),
                    None => 0.0,
                };
                *increase += across + inc2;
                if let Some(gap) = gap {
                    *integral += *last as f64 * gap + i2;
                }
                *sum += s2;
                if mn2 < *min || (mn2 == *min && tmn2 < *t_min) {
                    (*min, *t_min) = (mn2, tmn2);
                }
                if mx2 > *max || (mx2 == *max && tmx2 < *t_max) {
                    (*max, *t_max) = (mx2, tmx2);
                }
                *last = l2;
            }
            (
                Stats::Bool { trues, last, .. },
                Stats::Bool {
                    trues: t2,
                    last: l2,
                    ..
                },
            ) => {
                *trues += t2;
                *last = l2;
            }
            (Stats::Histogram(h), Stats::Histogram(h2)) => h.merge(&h2, gap.is_some()),
            _ => {}
        }
    }

    /// Computes the summary of `values` at timestamps `ts` (same length, non-decreasing).
    pub fn compute(ts: &[i64], values: &Values) -> Summary {
        let count = ts.len() as u32;
        let (t_first, t_last) = match (ts.first(), ts.last()) {
            (Some(&a), Some(&b)) => (a, b),
            _ => (0, 0),
        };
        // `ts` is non-decreasing, so the gap fits in a u64 exactly (and converts like the i128 would).
        let dt = |i: usize| ts[i + 1].wrapping_sub(ts[i]) as u64 as f64;
        let stats = match values {
            Values::F64(v) => {
                // -0.0 is the additive identity: a sum of only -0.0 values stays -0.0.
                let (mut nans, mut sum, mut integral) = (0u32, -0.0f64, 0.0f64);
                let (mut min, mut max, mut t_min, mut t_max) = (f64::NAN, f64::NAN, 0, 0);
                // The increase's steps are selected, not branched on, to keep this loop fast.
                let (mut increase, mut prev, mut have) = (0.0f64, 0.0f64, false);
                for (i, &x) in v.iter().enumerate() {
                    if x.is_nan() {
                        nans += 1;
                        have = false;
                        continue;
                    }
                    let s = if x >= prev { x - prev } else { x };
                    increase += if have { s } else { 0.0 };
                    (prev, have) = (x, true);
                    sum += x;
                    if min.is_nan() || x < min {
                        (min, t_min) = (x, ts[i]);
                    }
                    if max.is_nan() || x > max {
                        (max, t_max) = (x, ts[i]);
                    }
                    if i + 1 < v.len() {
                        integral += x * dt(i);
                    }
                }
                let first = v.first().copied().unwrap_or(f64::NAN);
                let last = v.last().copied().unwrap_or(f64::NAN);
                Stats::F64 {
                    nans,
                    sum,
                    min,
                    max,
                    first,
                    last,
                    t_min,
                    t_max,
                    integral,
                    increase,
                }
            }
            Values::I64(v) => {
                let (mut sum, mut integral) = (0i128, 0.0f64);
                let mut increase = 0.0f64;
                let (mut min, mut max, mut t_min, mut t_max) = (i64::MAX, i64::MIN, 0, 0);
                for (i, &x) in v.iter().enumerate() {
                    if i > 0 {
                        increase += step(v[i - 1] as f64, x as f64);
                    }
                    sum += i128::from(x);
                    if i == 0 || x < min {
                        (min, t_min) = (x, ts[i]);
                    }
                    if i == 0 || x > max {
                        (max, t_max) = (x, ts[i]);
                    }
                    if i + 1 < v.len() {
                        integral += x as f64 * dt(i);
                    }
                }
                if v.is_empty() {
                    (min, max) = (0, 0);
                }
                let first = v.first().copied().unwrap_or(0);
                let last = v.last().copied().unwrap_or(0);
                Stats::I64 {
                    sum,
                    min,
                    max,
                    first,
                    last,
                    t_min,
                    t_max,
                    integral,
                    increase,
                }
            }
            Values::Bool(v) => Stats::Bool {
                trues: v.iter().filter(|&&b| b).count() as u32,
                first: v.first().copied().unwrap_or(false),
                last: v.last().copied().unwrap_or(false),
            },
            Values::Str(_) => Stats::Str,
            Values::Histogram(v) => Stats::Histogram(HistStats::compute(v)),
        };
        Summary {
            count,
            t_first,
            t_last,
            stats,
        }
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>, version: u16) {
        out.extend_from_slice(&self.t_first.to_le_bytes());
        out.extend_from_slice(&self.t_last.to_le_bytes());
        match self.stats {
            Stats::F64 {
                nans,
                sum,
                min,
                max,
                first,
                last,
                t_min,
                t_max,
                integral,
                increase,
            } => {
                out.extend_from_slice(&nans.to_le_bytes());
                for x in [sum, min, max, first, last] {
                    out.extend_from_slice(&x.to_bits().to_le_bytes());
                }
                out.extend_from_slice(&t_min.to_le_bytes());
                out.extend_from_slice(&t_max.to_le_bytes());
                out.extend_from_slice(&integral.to_bits().to_le_bytes());
                if version >= 2 {
                    out.extend_from_slice(&increase.to_bits().to_le_bytes());
                }
            }
            Stats::I64 {
                sum,
                min,
                max,
                first,
                last,
                t_min,
                t_max,
                integral,
                increase,
            } => {
                out.extend_from_slice(&sum.to_le_bytes());
                for x in [min, max, first, last, t_min, t_max] {
                    out.extend_from_slice(&x.to_le_bytes());
                }
                out.extend_from_slice(&integral.to_bits().to_le_bytes());
                if version >= 2 {
                    out.extend_from_slice(&increase.to_bits().to_le_bytes());
                }
            }
            Stats::Bool { trues, first, last } => {
                out.extend_from_slice(&trues.to_le_bytes());
                out.extend_from_slice(&[u8::from(first), u8::from(last)]);
            }
            Stats::Str => {}
            Stats::Histogram(h) => {
                out.extend_from_slice(&h.stale.to_le_bytes());
                out.extend_from_slice(&h.first_count.to_le_bytes());
                out.extend_from_slice(&h.last_count.to_le_bytes());
                for x in [
                    h.count_sum,
                    h.sum_sum,
                    h.count_increase,
                    h.sum_increase,
                    h.first_sum,
                    h.last_sum,
                    h.min,
                    h.max,
                ] {
                    out.extend_from_slice(&x.to_bits().to_le_bytes());
                }
            }
        }
    }

    pub(crate) fn decode(
        c: &mut Cursor<'_>,
        ty: ColumnType,
        count: u32,
        version: u16,
    ) -> Result<Summary> {
        let (t_first, t_last) = (c.i64()?, c.i64()?);
        let stats = match ty {
            ColumnType::F64 => {
                let nans = c.u32()?;
                let (sum, min, max, first, last) =
                    (c.f64()?, c.f64()?, c.f64()?, c.f64()?, c.f64()?);
                let (t_min, t_max, integral) = (c.i64()?, c.i64()?, c.f64()?);
                let increase = if version >= 2 { c.f64()? } else { f64::NAN };
                if nans > count {
                    return Err(crate::FormatError::Corrupt("summary: nans > count"));
                }
                Stats::F64 {
                    nans,
                    sum,
                    min,
                    max,
                    first,
                    last,
                    t_min,
                    t_max,
                    integral,
                    increase,
                }
            }
            ColumnType::I64 => {
                let sum = c.i128()?;
                let (min, max, first, last) = (c.i64()?, c.i64()?, c.i64()?, c.i64()?);
                let (t_min, t_max, integral) = (c.i64()?, c.i64()?, c.f64()?);
                let increase = if version >= 2 { c.f64()? } else { f64::NAN };
                Stats::I64 {
                    sum,
                    min,
                    max,
                    first,
                    last,
                    t_min,
                    t_max,
                    integral,
                    increase,
                }
            }
            ColumnType::Bool => {
                let trues = c.u32()?;
                let (first, last) = (c.u8()?, c.u8()?);
                if trues > count || first > 1 || last > 1 {
                    return Err(crate::FormatError::Corrupt(
                        "summary: invalid bool statistics",
                    ));
                }
                Stats::Bool {
                    trues,
                    first: first == 1,
                    last: last == 1,
                }
            }
            ColumnType::Str => Stats::Str,
            ColumnType::Histogram => {
                let stale = c.u32()?;
                if stale > count {
                    return Err(crate::FormatError::Corrupt("summary: stale > count"));
                }
                let (first_count, last_count) = (c.u64()?, c.u64()?);
                Stats::Histogram(HistStats {
                    stale,
                    first_count,
                    last_count,
                    count_sum: c.f64()?,
                    sum_sum: c.f64()?,
                    count_increase: c.f64()?,
                    sum_increase: c.f64()?,
                    first_sum: c.f64()?,
                    last_sum: c.f64()?,
                    min: c.f64()?,
                    max: c.f64()?,
                })
            }
        };
        Ok(Summary {
            count,
            t_first,
            t_last,
            stats,
        })
    }
}
