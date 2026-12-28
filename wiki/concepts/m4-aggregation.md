---
title: M4 aggregation and visualization-oriented downsampling (M4, LTTB, MinMaxLTTB)
type: concept
tags: [visualization, downsampling, m4, lttb, query-processing]
sources: [jugel-2014-m4, rui-2024-m4-lsm, van-der-donckt-2023-minmaxlttb]
updated: 2026-12-28
---

# M4 aggregation and visualization-oriented downsampling

**TL;DR.** A line chart w pixels wide cannot show more than about 4 points per pixel column. **M4** ([[jugel-2014-m4]], VLDB 2014) returns, for each of w time buckets, the **first, last, min and max** points (value *and* timestamp). It proves that rasterising those ≤4w tuples gives a **pixel-identical** line chart to rasterising all the data, with up to 100× data reduction. **LTTB** (Steinarsson 2013) picks one "visually important" point per bucket. It is not pixel-exact, but it gives smoother small-multiples. **MinMaxLTTB** (2023) preselects min/max and then runs LTTB, more than 10× faster. **M4-LSM** in Apache IoTDB (SIGMOD 2024) computes M4 **from chunk metadata without merging chunks** ([[rui-2024-m4-lsm]]). For a lightweight TSDB, M4 is the ideal dashboard operator: it maps 1:1 onto per-block stats (first, last, min, max *with timestamps*). Whole blocks inside a pixel column cost zero decoding.

## M4 definition
For a query range [t1, t2) and width w, bucket i spans `[t1 + i·Δ, t1 + (i+1)·Δ)` with `Δ = (t2−t1)/w`. For each bucket return
`FP` (first point), `LP` (last), `BP` (bottom: min value), `TP` (top: max value), each as `(t, v)`.
It is a plain SQL rewrite: `GROUP BY floor((t - t1)/Δ)` with `min(v)`, `max(v)`, `min(t)`, `max(t)`, then a join back to fetch the values at those times ([[jugel-2014-m4]]).

| Method | Pixel-exact? | Output per bucket | Cost | Notes |
|---|---|---|---|---|
| M4 | **Yes** (two-colour line chart) | ≤4 | O(n), or O(blocks) with stats | Theorem: vis(T) = vis(M4(T)), so 4·w tuples suffice ([PDF](https://datavis.cs.columbia.edu/files/papers/m4.pdf)) |
| MinMax | Nearly (misses first/last) | 2 | O(n) | Common in Grafana and plotly-resampler |
| Avg / piecewise aggregate | No: flattens spikes | 1 | O(n) | What naive `GROUP BY time(…)` gives |
| LTTB | No, but visually representative | 1 | O(n), not decomposable per block | Uber M3 and TimescaleDB `lttb()` ([arXiv 2305.00332](https://arxiv.org/abs/2305.00332)) |
| MinMaxLTTB | No | 1 | MinMax preselect then LTTB; >10× faster than LTTB | [[van-der-donckt-2023-minmaxlttb]] |

## M4 in an LSM / block store (M4-LSM)
IoTDB stores each series in chunks that may **overlap in time** (out-of-order writes) and carry **deletes**. The naive approach merges overlapping chunks into one sorted series and then runs M4. M4-LSM instead:
- uses chunk metadata (first, last, min, max with timestamps) as candidate representation points for each pixel column, and loads a chunk only when its candidate can't be verified (it is overlapped by a later version, or deleted);
- keeps **intra-chunk indexes**: a "step regression" learned model over timestamps to jump to the first/last point of a pixel span inside a chunk ([[learned-indexes]]);
- is shipped as a native IoTDB operator and deployed in industry ([[rui-2024-m4-lsm]]).

## Relevance to a lightweight TSDB
**Adopt** M4 as a first-class query operator, e.g. `SELECT m4(v) … GROUP BY pixels(800)` or an HTTP `?width=800` parameter. **Require per-block `t_min_v`, `t_max_v`, `v_first`, `v_last`** in the block summary ([[zone-maps]]). TritanDB's index (avg/min/max/count) lacks first/last and extrema timestamps, so it cannot do M4 from metadata. **Offer LTTB/MinMaxLTTB** as an optional client-friendly reducer computed over M4 output (preselecting with M4 is exactly the MinMaxLTTB trick). Out-of-order data in the QRB/memtable just means "decode the head block", which is already in memory.

## See also
[[zone-maps]] · [[aggregate-trees]] · [[downsampling-and-rollups]] · [[apache-iotdb]] · [[jugel-2014-m4]] · [[rui-2024-m4-lsm]] · [[query-and-indexing-landscape]]

## References
- Jugel et al., *M4: A Visualization-Oriented Time Series Data Aggregation*, PVLDB 7(10), 2014: https://datavis.cs.columbia.edu/files/papers/m4.pdf
- Rui et al., *Time Series Representation for Visualization in Apache IoTDB*, PACMMOD 2(1) (SIGMOD 2024), doi:10.1145/3639290: https://yuyuankang.github.io/assets/pdf/Time_series_representation_for_visualization_in_apache_iotdb.pdf
- Steinarsson, *Downsampling Time Series for Visual Representation*, MSc thesis, Univ. Iceland, 2013: https://skemman.is/handle/1946/15343
- Van Der Donckt et al., *MinMaxLTTB*, 2023: https://arxiv.org/abs/2305.00332
