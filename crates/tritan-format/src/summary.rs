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
//! - Integers: `sum` is exact (`i128`).
//! - Booleans: `trues`, `first`, `last`.

use crate::{ColumnType, Cursor, Result, Values};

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
}

/// Encoded summary size in bytes for a column type.
pub(crate) fn encoded_len(ty: ColumnType) -> usize {
    16 + match ty {
        ColumnType::F64 => 4 + 8 * 8,
        ColumnType::I64 => 16 + 8 * 7,
        ColumnType::Bool => 4 + 2,
        ColumnType::Str => 0,
    }
}

impl Summary {
    /// Computes the summary of `values` at timestamps `ts` (same length, non-decreasing).
    pub(crate) fn compute(ts: &[i64], values: &Values) -> Summary {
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
                for (i, &x) in v.iter().enumerate() {
                    if x.is_nan() {
                        nans += 1;
                        continue;
                    }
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
                }
            }
            Values::I64(v) => {
                let (mut sum, mut integral) = (0i128, 0.0f64);
                let (mut min, mut max, mut t_min, mut t_max) = (i64::MAX, i64::MIN, 0, 0);
                for (i, &x) in v.iter().enumerate() {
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
                }
            }
            Values::Bool(v) => Stats::Bool {
                trues: v.iter().filter(|&&b| b).count() as u32,
                first: v.first().copied().unwrap_or(false),
                last: v.last().copied().unwrap_or(false),
            },
            Values::Str(_) => Stats::Str,
        };
        Summary {
            count,
            t_first,
            t_last,
            stats,
        }
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>) {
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
            } => {
                out.extend_from_slice(&nans.to_le_bytes());
                for x in [sum, min, max, first, last] {
                    out.extend_from_slice(&x.to_bits().to_le_bytes());
                }
                out.extend_from_slice(&t_min.to_le_bytes());
                out.extend_from_slice(&t_max.to_le_bytes());
                out.extend_from_slice(&integral.to_bits().to_le_bytes());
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
            } => {
                out.extend_from_slice(&sum.to_le_bytes());
                for x in [min, max, first, last, t_min, t_max] {
                    out.extend_from_slice(&x.to_le_bytes());
                }
                out.extend_from_slice(&integral.to_bits().to_le_bytes());
            }
            Stats::Bool { trues, first, last } => {
                out.extend_from_slice(&trues.to_le_bytes());
                out.extend_from_slice(&[u8::from(first), u8::from(last)]);
            }
            Stats::Str => {}
        }
    }

    pub(crate) fn decode(c: &mut Cursor<'_>, ty: ColumnType, count: u32) -> Result<Summary> {
        let (t_first, t_last) = (c.i64()?, c.i64()?);
        let stats = match ty {
            ColumnType::F64 => {
                let nans = c.u32()?;
                let (sum, min, max, first, last) =
                    (c.f64()?, c.f64()?, c.f64()?, c.f64()?, c.f64()?);
                let (t_min, t_max, integral) = (c.i64()?, c.i64()?, c.f64()?);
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
                }
            }
            ColumnType::I64 => {
                let sum = c.i128()?;
                let (min, max, first, last) = (c.i64()?, c.i64()?, c.i64()?, c.i64()?);
                let (t_min, t_max, integral) = (c.i64()?, c.i64()?, c.f64()?);
                Stats::I64 {
                    sum,
                    min,
                    max,
                    first,
                    last,
                    t_min,
                    t_max,
                    integral,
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
        };
        Ok(Summary {
            count,
            t_first,
            t_last,
            stats,
        })
    }
}
