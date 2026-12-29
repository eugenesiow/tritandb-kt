//! Moving averages for unevenly spaced series (Eckner 2017, last-point interpolation: each
//! value holds until the next).

/// `sma[i]`: the time average of the step function over `[ts[i] - window, ts[i]]`, clipped to
/// the history (`ts[0]` onwards); `xs[0]` at the first point. `ts` strictly increasing.
pub(crate) fn sma(ts: &[i64], xs: &[f64], window: i64) -> Vec<f64> {
    let n = ts.len();
    // prefix[i] = integral from ts[0] to ts[i].
    let mut prefix = vec![0.0f64; n];
    for i in 1..n {
        prefix[i] = prefix[i - 1] + xs[i - 1] * span(ts[i - 1], ts[i]);
    }
    let mut out = Vec::with_capacity(n);
    let mut j = 0; // last index with ts[j] <= start
    for i in 0..n {
        let start = ts[i].saturating_sub(window);
        if i == 0 {
            out.push(xs[0]);
            continue;
        }
        if start <= ts[0] {
            out.push(prefix[i] / span(ts[0], ts[i]));
            continue;
        }
        while j + 1 < n && ts[j + 1] <= start {
            j += 1;
        }
        let before = prefix[j] + xs[j] * span(ts[j], start);
        out.push((prefix[i] - before) / span(start, ts[i]));
    }
    out
}

/// `ema[0] = xs[0]`; then `ema[i] = w·ema[i-1] + (1-w)·xs[i-1]` with `w = exp(-Δt/tau)`.
pub(crate) fn ema(ts: &[i64], xs: &[f64], tau: i64) -> Vec<f64> {
    let mut out = Vec::with_capacity(ts.len());
    for i in 0..ts.len() {
        let v = match i {
            0 => xs[0],
            _ => {
                let w = (-span(ts[i - 1], ts[i]) / tau as f64).exp();
                w * out[i - 1] + (1.0 - w) * xs[i - 1]
            }
        };
        out.push(v);
    }
    out
}

/// `b - a` for `a <= b`, exactly as a float.
fn span(a: i64, b: i64) -> f64 {
    b.wrapping_sub(a) as u64 as f64
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The definitions, computed directly.
    fn sma_naive(ts: &[i64], xs: &[f64], window: i64) -> Vec<f64> {
        (0..ts.len())
            .map(|i| {
                if i == 0 {
                    return xs[0];
                }
                let start = (ts[i] - window).max(ts[0]);
                let mut area = 0.0;
                for k in 0..i {
                    let (a, b) = (ts[k].max(start), ts[k + 1].min(ts[i]));
                    if b > a {
                        area += xs[k] * (b - a) as f64;
                    }
                }
                area / (ts[i] - start) as f64
            })
            .collect()
    }

    #[test]
    fn sma_matches_the_definition() {
        let ts = [0, 1, 3, 4, 10, 11, 20, 26, 27, 40];
        let xs = [1.0, 5.0, -2.0, 4.0, 0.5, 8.0, 3.0, -1.0, 2.0, 6.0];
        for window in [1, 2, 3, 5, 9, 100] {
            let (got, want) = (sma(&ts, &xs, window), sma_naive(&ts, &xs, window));
            for (g, w) in got.iter().zip(&want) {
                assert!(
                    (g - w).abs() < 1e-12,
                    "window {window}: {got:?} vs {want:?}"
                );
            }
        }
    }

    #[test]
    fn ema_decays_towards_the_previous_value() {
        let got = ema(&[0, 10, 20], &[0.0, 10.0, 99.0], 10);
        let w = (-1.0f64).exp();
        assert_eq!(got[0], 0.0);
        assert!(
            (got[1] - 0.0).abs() < 1e-12,
            "the value at t holds from t onwards"
        );
        assert!((got[2] - (1.0 - w) * 10.0).abs() < 1e-12);
    }
}
