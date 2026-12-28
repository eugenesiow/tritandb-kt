---
title: "Eckner 2014–2017 — Unevenly spaced time series framework and rolling operators"
type: source
tags: [unevenly-spaced, analytics, sma, ema, rolling-operators]
sources: [http://www.eckner.com/papers/Algorithms%20for%20Unevenly%20Spaced%20Time%20Series.pdf, http://www.eckner.com/papers/unevenly_spaced_time_series_analysis.pdf, https://rdrr.io/github/andreas50/utsOperators, siow-2018-tritandb]
updated: 2026-12-28
---

# Eckner. *A Framework for the Analysis of Unevenly Spaced Time Series Data* (2014) and *Algorithms for Unevenly Spaced Time Series: Moving Averages and Other Rolling Operators* (2017)

**TL;DR.** Andreas Eckner argues that converting unevenly spaced series to evenly spaced ones by resampling or interpolation, then applying classical methods, causes **data loss** (dense regions), **dilution** (sparse regions), loss of timing information, and **bias** that is hard to quantify. He defines operators that work directly on the irregular timestamps. His 2017 paper gives **O(N) rolling algorithms** (SMA, EMA, rolling sums and max) under explicit interpolation schemes ("last", "linear", "next"). They are implemented in the R packages `uts`/`utsOperators`. TritanDB adopted Eckner's SMA as its `sma(?time, τ)` SPARQL extension ([[siow-2018-tritandb]], §8.1).

> **Note on sourcing.** The eckner.com PDFs could not be fetched during this ingest (TLS certificate mismatch on 2026-12-28). The definitions below come from the TritanDB paper's reproduction of Eckner's algorithm (Definition 8.1, Listing 7) and from the `utsOperators` package documentation. Re-ingest from the PDF when it becomes reachable.

## Key content
| Item | Detail |
|---|---|
| Why uneven spacing matters | Classical TS theory was built "when limitations in computing resources favoured the analysis of equally spaced data" (quoted in [[siow-2018-tritandb]]) |
| SMA definition | `SMA(X,τ)_t = (1/τ) ∫₀^τ X[t−s] ds`: a time-weighted mean over the trailing window, with X sampled by the interpolation scheme |
| Algorithm | A single pass that expands the window on the right (add area `X[r−1]·(T[r]−T[r−1])`), removes points that fell off the left, and adds the truncated left area. O(N) total |
| Interpolation types | `last` (LOCF step) and `linear` documented in `utsOperators` (`sma_last_R`, `sma_linear_R`) ([rdrr](https://rdrr.io/github/andreas50/utsOperators)) |
| Other operators | EMA for uneven spacing, `rolling_apply` with arbitrary functions over time windows |
| Related | Menth & Hauser (ICPE 2017) show bias in common uneven EMA variants and propose unbiased ones ([PDF](https://research.spec.org/icpe_proceedings/2017/proceedings/p103.pdf)) |

## Relevance to a lightweight TSDB
62% of IoT series are unevenly spaced ([[iot-data-characteristics]]), so Eckner-style operators belong in the core operator set. They are also **compatible with block summaries**: the window integral is mergeable if blocks store first/last values and an LOCF integral ([[time-weighted-aggregation]]). **Adopt** `sma`, `ema` and `time_weight` with an explicit interpolation argument. Make the interpolation rule a property of the field (`state` → LOCF, `signal` → linear).

## See also
[[unevenly-spaced-time-series]] · [[time-weighted-aggregation]] · [[time-series-sql-extensions]] · [[in-database-forecasting]] · [[siow-2018-tritandb]]

## References
- Eckner 2017 (rolling operators): http://www.eckner.com/papers/Algorithms%20for%20Unevenly%20Spaced%20Time%20Series.pdf
- Eckner 2014 (framework): http://www.eckner.com/papers/unevenly_spaced_time_series_analysis.pdf
- utsOperators: https://rdrr.io/github/andreas50/utsOperators
- Wikipedia overview: https://en.wikipedia.org/wiki/Unevenly_spaced_time_series
