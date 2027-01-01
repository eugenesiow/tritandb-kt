//! Summary merging: `append` over split sequences equals `compute` over the whole, and
//! `combine` matches the definitions over the union.

#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

use tritan_format::{ColumnType, Histogram, Stats, Summary, Values};

struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
}

fn close(a: f64, b: f64) -> bool {
    (a.is_nan() && b.is_nan()) || a == b || (a - b).abs() <= 1e-9 * a.abs().max(b.abs()).max(1.0)
}

/// Equal, except sums and integrals within rounding.
fn assert_same(got: &Summary, want: &Summary, ctx: &str) {
    assert_eq!(
        (got.count, got.t_first, got.t_last),
        (want.count, want.t_first, want.t_last),
        "{ctx}"
    );
    match (got.stats, want.stats) {
        (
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
            assert!(close(increase, inc2), "{ctx}: increase {increase} {inc2}");
            assert_eq!(nans, n2, "{ctx}");
            let bits = |x: f64| if x.is_nan() { u64::MAX } else { x.to_bits() };
            assert_eq!(
                (bits(min), bits(max), bits(first), bits(last), t_min, t_max),
                (bits(mn2), bits(mx2), bits(f2), bits(l2), tmn2, tmx2),
                "{ctx}"
            );
            assert!(
                close(sum, s2) && close(integral, i2),
                "{ctx}: {sum} {s2} {integral} {i2}"
            );
        }
        (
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
            assert!(close(increase, inc2), "{ctx}: increase {increase} {inc2}");
            assert_eq!(
                (sum, min, max, first, last, t_min, t_max),
                (s2, mn2, mx2, f2, l2, tmn2, tmx2),
                "{ctx}"
            );
            assert!(close(integral, i2), "{ctx}: {integral} {i2}");
        }
        (Stats::Histogram(a), Stats::Histogram(b)) => {
            let bits = |x: f64| if x.is_nan() { u64::MAX } else { x.to_bits() };
            assert_eq!(
                (
                    a.stale,
                    a.first_count,
                    a.last_count,
                    bits(a.min),
                    bits(a.max)
                ),
                (
                    b.stale,
                    b.first_count,
                    b.last_count,
                    bits(b.min),
                    bits(b.max)
                ),
                "{ctx}"
            );
            // Staleness survives exactly; other NaNs just stay NaN.
            assert_eq!(a.first_sum.to_bits(), b.first_sum.to_bits(), "{ctx}");
            assert_eq!(a.last_sum.to_bits(), b.last_sum.to_bits(), "{ctx}");
            for (x, y) in [
                (a.count_sum, b.count_sum),
                (a.sum_sum, b.sum_sum),
                (a.count_increase, b.count_increase),
                (a.sum_increase, b.sum_increase),
            ] {
                assert!(close(x, y), "{ctx}: {x} {y}");
            }
        }
        (a, b) => assert_eq!(a, b, "{ctx}"),
    }
}

fn random(rng: &mut Rng, ty: ColumnType, n: usize) -> (Vec<i64>, Values) {
    let mut t = rng.below(1000) as i64 - 500;
    let ts: Vec<i64> = (0..n)
        .map(|_| {
            t += 1 + rng.below(50) as i64;
            t
        })
        .collect();
    let values = match ty {
        ColumnType::F64 => Values::F64(
            (0..n)
                .map(|_| match rng.below(12) {
                    0 => f64::NAN,
                    1 => -0.0,
                    _ => (rng.below(41) as f64 - 20.0) / 4.0, // repeats: ties for min/max
                })
                .collect(),
        ),
        ColumnType::I64 => Values::I64((0..n).map(|_| rng.below(21) as i64 - 10).collect()),
        ColumnType::Bool => Values::Bool((0..n).map(|_| rng.below(2) == 0).collect()),
        ColumnType::Str => Values::Str((0..n).map(|i| format!("s{i}")).collect()),
        ColumnType::Histogram => {
            let mut count = 0u64;
            Values::Histogram(
                (0..n)
                    .map(|_| match rng.below(8) {
                        0 => Histogram::stale(),
                        k => {
                            count = if k == 1 {
                                rng.below(3)
                            } else {
                                count + rng.below(4)
                            };
                            Histogram {
                                count,
                                sum: if k == 2 { f64::NAN } else { count as f64 * 0.5 },
                                min: if k == 3 {
                                    f64::NAN
                                } else {
                                    -(rng.below(5) as f64)
                                },
                                max: rng.below(9) as f64,
                                ..Histogram::default()
                            }
                        }
                    })
                    .collect(),
            )
        }
    };
    (ts, values)
}

fn slice(v: &Values, r: std::ops::Range<usize>) -> Values {
    match v {
        Values::F64(x) => Values::F64(x[r].to_vec()),
        Values::I64(x) => Values::I64(x[r].to_vec()),
        Values::Bool(x) => Values::Bool(x[r].to_vec()),
        Values::Str(x) => Values::Str(x[r].to_vec()),
        Values::Histogram(x) => Values::Histogram(x[r].to_vec()),
    }
}

const TYPES: [ColumnType; 5] = [
    ColumnType::F64,
    ColumnType::I64,
    ColumnType::Bool,
    ColumnType::Str,
    ColumnType::Histogram,
];

#[test]
fn append_equals_compute_over_the_whole() {
    let mut rng = Rng(1);
    for case in 0..3000 {
        let ty = TYPES[case % TYPES.len()];
        let n = rng.below(40) as usize;
        let (ts, values) = random(&mut rng, ty, n);
        let whole = Summary::compute(&ts, &values);
        // Split at random cut points (empty pieces included).
        let mut cuts: Vec<usize> = (0..rng.below(5))
            .map(|_| rng.below(n as u64 + 1) as usize)
            .collect();
        cuts.extend([0, n]);
        cuts.sort_unstable();
        let mut acc = Summary::empty(ty);
        for w in cuts.windows(2) {
            acc.append(&Summary::compute(
                &ts[w[0]..w[1]],
                &slice(&values, w[0]..w[1]),
            ));
        }
        assert_same(&acc, &whole, &format!("case {case} {ty:?} cuts {cuts:?}"));
    }
}

#[test]
fn combine_matches_the_union() {
    let mut rng = Rng(2);
    for case in 0..3000 {
        let ty = TYPES[case % 3]; // F64, I64, Bool
        let (na, nb) = (rng.below(20) as usize, rng.below(20) as usize);
        let (ta, va) = random(&mut rng, ty, na);
        let (tb, vb) = random(&mut rng, ty, nb);
        let (a, b) = (Summary::compute(&ta, &va), Summary::compute(&tb, &vb));
        let mut got = a;
        got.combine(&b);
        // Reference: counts, sums and extremes over the union; ends by timestamp.
        let mut want = a;
        if b.count > 0 && (a.count == 0 || b.t_first < a.t_first) {
            want.t_first = b.t_first;
        }
        if b.count > 0 && (a.count == 0 || b.t_last > a.t_last) {
            want.t_last = b.t_last;
        }
        assert_eq!(got.count, a.count + b.count, "case {case}");
        // Other series: their increases add, with no step between them.
        let inc = |s: &Summary| match s.stats {
            Stats::F64 { increase, .. } | Stats::I64 { increase, .. } => increase,
            _ => 0.0,
        };
        assert!(close(inc(&got), inc(&a) + inc(&b)), "case {case}: increase");
        assert_eq!(
            (got.t_first, got.t_last),
            (want.t_first, want.t_last),
            "case {case}"
        );
        match (got.stats, a.stats, b.stats) {
            (
                Stats::F64 {
                    sum,
                    min,
                    max,
                    nans,
                    integral,
                    ..
                },
                Stats::F64 { .. },
                Stats::F64 { .. },
            ) => {
                let all: Vec<f64> = [&va, &vb]
                    .iter()
                    .flat_map(|v| match v {
                        Values::F64(x) => x.clone(),
                        _ => unreachable!(),
                    })
                    .collect();
                let real: Vec<f64> = all.iter().copied().filter(|x| !x.is_nan()).collect();
                assert_eq!(nans as usize, all.len() - real.len(), "case {case}");
                assert!(close(sum, real.iter().sum::<f64>() + -0.0), "case {case}");
                let lo = real
                    .iter()
                    .copied()
                    .fold(f64::NAN, |m, x| if m.is_nan() || x < m { x } else { m });
                let hi = real
                    .iter()
                    .copied()
                    .fold(f64::NAN, |m, x| if m.is_nan() || x > m { x } else { m });
                assert!(close(min, lo) && close(max, hi), "case {case}");
                assert!(integral.is_nan(), "case {case}");
            }
            (Stats::I64 { sum, min, max, .. }, Stats::I64 { .. }, Stats::I64 { .. }) => {
                let all: Vec<i64> = [&va, &vb]
                    .iter()
                    .flat_map(|v| match v {
                        Values::I64(x) => x.clone(),
                        _ => unreachable!(),
                    })
                    .collect();
                if !all.is_empty() {
                    assert_eq!(sum, all.iter().map(|&x| i128::from(x)).sum::<i128>());
                    assert_eq!(
                        (min, max),
                        (*all.iter().min().unwrap(), *all.iter().max().unwrap())
                    );
                }
            }
            (
                Stats::Bool { trues, .. },
                Stats::Bool { trues: t1, .. },
                Stats::Bool { trues: t2, .. },
            ) => {
                assert_eq!(trues, t1 + t2);
            }
            other => panic!("case {case}: {other:?}"),
        }
    }
}
