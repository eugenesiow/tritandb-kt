---
title: Unevenly-spaced time series (resampling, SMA, forecasting)
type: concept
tags: [analytics, unevenly-spaced, sma, resampling, arima, tritandb]
sources: [siow-2018-tritandb, eckner-unevenly-spaced]
updated: 2026-12-28
---

# Unevenly-spaced time series

**TL;DR.** 62% of sampled IoT series are **unevenly spaced** (event-triggered). Classical time-series analysis assumes equal spacing. TritanDB offers two ways to bridge the gap. One is **resampling**: bucket by time, aggregate, and interpolate. It is easy, but it biases results and loses information about observation timing. The other is Eckner's **Simple Moving Average for unevenly spaced series**, `SMA(X, τ)`, an O(N) incremental algorithm that treats the series as a step function and averages the area under it over a trailing window τ. Forecasting (seasonal ARIMA) then runs on the regularised output, exposed as SPARQL function extensions.

## Resampling ([[siow-2018-tritandb]], Section 8.1, Listing 6)
```sparql
SELECT (AVG(?wsVal) AS ?val) WHERE { ?sensor isA windSensor; has ?obs. ?obs hasValue ?wsVal; hasTime ?time.
  FILTER(?time > "2003-04-01T00:00:00" && ?time < "2003-04-01T01:00:00"^^xsd:dateTime) } GROUP BY hours(?time)
```
- Blocks are size-based, not hour-aligned, so the block index can't answer hourly buckets. In the worst case every block is scanned. **Lesson: align blocks or partitions to time** ([[time-partitioning]], [[downsampling-and-rollups]]).
- Eckner's caution: resampling loses data when points are dense and dilutes it when they are sparse. It discards observation frequency and can distort causality. Linear interpolation "ignores the stochasticity around the conditional mean", which biases correlation analysis (Rehfeld et al.).

## SMA for unevenly spaced series (Definition 8.1, Listing 7)
`SMA(X, τ)_t = (1/τ) ∫₀^τ X[t − s] ds`, using the last-observation-carried-forward step function.

```
left = 1; area = left_area = X[1]*τ; SMA[1] = X[1]
for right in 2..N:
    area += X[right-1] * (T[right] - T[right-1])          # expand right end
    area -= left_area                                     # remove truncated left piece
    t_left_new = T[right] - τ
    while T[left] <= t_left_new:                          # shrink left end
        area -= X[left] * (T[left+1] - T[left]); left++
    left_area = X[max(1,left-1)] * (T[left] - t_left_new)  # add truncated left piece
    area += left_area
    SMA[right] = area / τ
```
This is amortised O(N), with one pass and constant state. That makes it a good fit for a **streaming operator** over the decode iterator.

## Forecasting (Section 8.2, Listing 8)
`SELECT (FORECAST(?tVal,30) AS ?val) … GROUP BY ARIMA_S(sma(?time,1d),4w)` fits a seasonal ARIMA with a 4-week cycle on a daily SMA of a year of data, and returns 30 forecast points. It used the `jrachiele/java-timeseries` library.

## In this repo
- `src/main/kotlin/com/tritandb/engine/experimental/op/SMA.kt` is a **stub that passes rows through**. Eckner's algorithm is not implemented.
- `src/main/kotlin/com/tritandb/engine/experimental/analytics/ArimaModel.kt` holds the ARIMA experiment.

## Relevance to a lightweight TSDB
**Adopt.** Unevenly spaced data is first-class in IoT, so provide:
- Time-weighted aggregates (time-weighted average, integral, LOCF and linear interpolation) as built-ins. TimescaleDB Toolkit's `time_weight()` and QuestDB `SAMPLE BY … FILL` are prior art. See [[time-series-sql-extensions]].
- Eckner's operators (SMA, EMA, rolling time-window operators) as streaming operators that run directly on decoded vectors.
- Forecasting as an *optional plug-in or UDF*, not in the core. Today that would be foundation models or ONNX ([[in-database-forecasting]]), or export to Python through Arrow.

## See also
[[eckner-unevenly-spaced]] · [[iot-data-characteristics]] · [[downsampling-and-rollups]] · [[in-database-forecasting]] · [[time-series-sql-extensions]]

## References
- [[siow-2018-tritandb]], Section 8
- Eckner, *Algorithms for Unevenly Spaced Time Series: Moving Averages and Other Rolling Operators* (2012/2017): http://eckner.com/papers/Algorithms%20for%20Unevenly%20Spaced%20Time%20Series.pdf
- Rehfeld et al., *Comparison of correlation analysis techniques for irregularly sampled time series*, Nonlinear Processes in Geophysics, 2011
