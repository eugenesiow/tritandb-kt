---
title: Time-weighted aggregation (integrals, LOCF and linear) for unevenly spaced data
type: concept
tags: [analytics, unevenly-spaced, aggregates, time-weighted-average, sma, interpolation]
sources: [eckner-unevenly-spaced, siow-2018-tritandb, https://docs.timescale.com/api/latest/hyperfunctions/time-weighted-averages]
updated: 2026-12-28
---

# Time-weighted aggregation

**TL;DR.** For unevenly spaced series, `AVG(v)` weights each *sample* equally. A sensor that reports 100× during a spike and once during a calm hour gives a badly biased mean. The correct statistic is the **time-weighted average** `(1/Δ)∫v(t)dt` under an interpolation rule: **LOCF / "last"** (step function, right for state-like values and event-triggered sensors) or **linear** (right for continuously varying signals). Eckner's SMA for unevenly spaced data ([[eckner-unevenly-spaced]]), which TritanDB implemented as `sma(?time, τ)`, is exactly a *rolling* time-weighted average under "last" interpolation. TimescaleDB Toolkit exposes it as `time_weight('LOCF'|'Linear', ts, v)` with `average()`, `integral()` and mergeable `rollup()`. The key insight for a TSDB: **the integral is mergeable across blocks** if each block also stores its first and last points. So time-weighted averages, bucketed SMAs and the inputs to forecasting can be answered from block summaries.

## Mergeable state per block
`(t_first, v_first, t_last, v_last, I_locf, I_lin)` where `I_locf = Σ v_i·(t_{i+1}−t_i)` and `I_lin = Σ (v_i+v_{i+1})/2·(t_{i+1}−t_i)` over the points *inside* the block.

Merging blocks A then B:
- `I_locf(A∪B) = I_locf(A) + I_locf(B) + v_last(A)·(t_first(B) − t_last(A))`
- `I_lin(A∪B) = I_lin(A) + I_lin(B) + (v_last(A)+v_first(B))/2·(t_first(B) − t_last(A))`

A bucket boundary inside a block needs one decode, or an interpolated split if the block's points are known to be regular. This is the same "summaries for the middle, decode the edges" pattern as [[zone-maps]]. TimescaleDB's `rollup()` of `time_weight` summaries implements the same algebra ([docs](https://docs.timescale.com/api/latest/hyperfunctions/time-weighted-averages)).

## Relation to Eckner's SMA
TritanDB's Listing 7 ([[siow-2018-tritandb]], §8.1) computes `SMA(X,τ)_t = (1/τ)∫₀^τ X[t−s] ds` in O(N) for all observation times. It is a sliding window that adds the right area and trims the left area under last-point interpolation. Variants:
- **SMA_last** (LOCF), **SMA_linear** and **SMA_next**: Eckner's `utsOperators` R package provides at least `last` and `linear` ([rdrr](https://rdrr.io/github/andreas50/utsOperators)).
- **EMA for uneven spacing**: `α_i = 1 − exp(−Δt_i/τ)` style decay (Müller 1991, Eckner). Menth & Hauser (ICPE 2017) note initial and persistent bias in common variants and propose unbiased ones ([ICPE 2017](https://research.spec.org/icpe_proceedings/2017/proceedings/p103.pdf)).
- Evaluated at **bucket ends** rather than at every observation, a rolling SMA equals a time-weighted average over `[t−τ, t]`. It is then answerable from summaries.

## Relevance to a lightweight TSDB
**Adopt.** Store `v_first`, `v_last` and `I_locf` (optionally `I_lin`) per block per numeric field: 24–32 bytes. Provide `time_weight(method)`, `twavg()`, `integral()`, and `sma(τ)` / `ema(τ)` as streaming operators over decoded vectors. Use summaries when output points are coarser than blocks. This makes unevenly spaced data, the IoT majority, first-class rather than an afterthought.

## See also
[[unevenly-spaced-time-series]] · [[eckner-unevenly-spaced]] · [[zone-maps]] · [[time-series-sql-extensions]] · [[in-database-forecasting]] · [[downsampling-and-rollups]] · [[query-and-indexing-landscape]]

## References
- TimescaleDB time_weight: https://docs.timescale.com/api/latest/hyperfunctions/time-weighted-averages
- Eckner, *Algorithms for Unevenly Spaced Time Series: Moving Averages and Other Rolling Operators* (2017): http://www.eckner.com/papers/Algorithms%20for%20Unevenly%20Spaced%20Time%20Series.pdf
- utsOperators R package: https://rdrr.io/github/andreas50/utsOperators
- Menth & Hauser, ICPE 2017 (unbiased EMAs): https://research.spec.org/icpe_proceedings/2017/proceedings/p103.pdf
