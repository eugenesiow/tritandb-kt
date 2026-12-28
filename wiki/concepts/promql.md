---
title: PromQL
type: concept
tags: [query-language, promql, prometheus, metrics]
sources: [https://prometheus.io/docs/prometheus/latest/querying/basics/, https://promlabs.com/blog/2021/01/29/how-exactly-does-promql-calculate-rates/, https://prometheus.io/blog/2024/11/14/prometheus-3-0/, https://prometheus.io/docs/prometheus/3.0/migration/]
updated: 2026-12-28
---

# PromQL

**TL;DR.** PromQL is Prometheus's functional query language. It is the de facto standard for metrics, implemented by Prometheus, Thanos, Mimir, VictoriaMetrics (MetricsQL superset), GreptimeDB, Chronosphere and others. Its model is **series identified by label sets**, selected by label matchers (an [[inverted-index]] lookup), evaluated at **instant** timestamps over **range windows**. Semantics that are easy to get wrong: a 5-minute **lookback/staleness** for instant selectors, **counter-reset handling and extrapolation** in `rate()`/`increase()`, and left-open ranges since 3.0. PromQL fits **evenly scraped counters and gauges** well. It fits **wide, unevenly spaced IoT records** poorly: one series per field, no multi-field rows, no joins on time, no arbitrary SQL. A lightweight TSDB should offer PromQL as a **compatibility surface** (remote-read/HTTP API) over the same operators, not as its primary language.

## Core semantics
| Concept | Meaning | Source |
|---|---|---|
| Instant vector | One sample per series at evaluation time t: the newest sample within the **lookback delta (default 5 m)** | [Prometheus docs](https://prometheus.io/docs/prometheus/latest/querying/basics/) |
| Range vector `x[5m]` | All samples in (t−5m, t]. **Left-open since 3.0** | [3.0 migration](https://prometheus.io/docs/prometheus/3.0/migration/) |
| Staleness | A series that disappears is marked stale and not returned. Exporter-supplied timestamps keep the last value ~5 m | docs |
| Subquery | `expr[range:resolution]` evaluates an instant query at steps, yielding a range vector | docs |
| `@`, `offset` | Pin or shift evaluation time | docs |
| `rate()` / `increase()` | Slope between first and last samples in the window, **compensating counter resets** (any drop is treated as a reset from 0) and **extrapolating** to window edges (not below zero) | [PromLabs](https://promlabs.com/blog/2021/01/29/how-exactly-does-promql-calculate-rates/) |
| Native histograms | A single sample holds count, sum and exponential buckets; stable in 3.8 | [docs](https://prometheus.io/docs/prometheus/latest/querying/basics/); [[sketches]] |
| UTF-8 names | Enabled by default in 3.0; quoted selectors `{"http.server.duration"}` | [3.0 blog](https://prometheus.io/blog/2024/11/14/prometheus-3-0/) |
| `holt_winters` | Renamed `double_exponential_smoothing`, behind an experimental flag in 3.0 | 3.0 migration |

## Execution model
A range query `rate(x[5m])` from `start` to `end` at `step` is evaluated as an instant query at each step. Naively that re-reads overlapping windows. Engines optimise with sliding-window iterators and chunk-level caching. Prometheus decodes chunks (Gorilla XOR, ~120 samples each). VictoriaMetrics' MetricsQL changes `rate()` to avoid extrapolation and to use the previous sample before the window (a known semantic divergence).

## Mapping onto a block-summary TSDB
- `sum by (site) (avg_over_time(temp[1h]))` maps to inverted-index selection, then per-series [[zone-maps]] aggregation, then a group-by on labels.
- `max_over_time`, `min_over_time`, `count_over_time`, `last_over_time` come straight from block summaries.
- `rate`/`increase` need `v_first`, `v_last` and a **reset count plus pre-reset sums** per block to be computed from metadata. Thanos's downsampled "counter" aggregate stores exactly this.
- `histogram_quantile` over native histograms needs mergeable exponential histograms ([[sketches]]).

## Relevance to a lightweight TSDB
**Adapt.** Implement a **PromQL subset** (selectors, `*_over_time`, `rate/increase/irate`, `sum/avg/min/max/count by`, binary ops) as a translator onto the same physical operators as SQL. This is a modern analogue of TritanDB's SPARQL→operators [[map-match-operate]] approach, and it gives free Grafana compatibility. **Avoid** making PromQL the only language: it cannot express wide-row IoT queries, ASOF joins, or unevenly spaced semantics (lookback ≠ interpolation; [[unevenly-spaced-time-series]]).

## See also
[[time-series-sql-extensions]] · [[inverted-index]] · [[sketches]] · [[prometheus-tsdb]] · [[map-match-operate]] · [[continuous-queries]] · [[query-and-indexing-landscape]]

## References
- Querying basics: https://prometheus.io/docs/prometheus/latest/querying/basics/
- How PromQL calculates rates: https://promlabs.com/blog/2021/01/29/how-exactly-does-promql-calculate-rates/
- Prometheus 3.0 announcement: https://prometheus.io/blog/2024/11/14/prometheus-3-0/
- 3.0 migration guide: https://prometheus.io/docs/prometheus/3.0/migration/
- MetricsQL differences: https://docs.victoriametrics.com/victoriametrics/metricsql/
