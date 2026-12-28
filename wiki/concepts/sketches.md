---
title: Sketches for time series (quantiles and distinct counts)
type: concept
tags: [sketches, quantiles, t-digest, ddsketch, kll, hyperloglog, aggregates]
sources: [masson-2019-ddsketch, dunning-2019-t-digest, https://datasketches.apache.org/docs/QuantilesStudies/KllSketchVsTDigest.html, https://research.google/pubs/pub40671/, https://prometheus.io/docs/prometheus/latest/querying/basics/]
updated: 2026-12-28
---

# Sketches for time series

**TL;DR.** Min/max/sum/count are exactly mergeable. **Percentiles and distinct counts are not.** You cannot average p99s across blocks or roll them up. **Sketches** are small, mergeable summaries with error guarantees that close this gap. The relevant four: **t-digest** (very accurate at the tails in practice, no worst-case guarantee), **DDSketch** (relative error α on the *value*, fully mergeable, log-bucketed; Datadog), **KLL** (provably optimal rank error; Apache DataSketches), and **HyperLogLog/HLL++** (distinct counts in ~1–12 KB). **Prometheus native histograms** (stable since 3.8) are effectively a DDSketch-style exponential histogram with a sparse bucket layout. For a lightweight TSDB, store a **DDSketch or exponential histogram per rollup bucket** (not per raw block, unless asked), because it is mergeable, deterministic and simple to implement.

## Comparison
| Sketch | Error guarantee | Mergeable | Size | Strength | Weakness | Who uses it |
|---|---|---|---|---|---|---|
| **t-digest** ([[dunning-2019-t-digest]]) | None formally. Error ∝ q(1−q), small near tails | Yes (approx.) | ~δ centroids (e.g. 100–300) | Extreme-quantile accuracy on real data | Arbitrarily bad on adversarial input; merge order affects result | Elastic, TimescaleDB Toolkit `tdigest`, Spark |
| **DDSketch** ([[masson-2019-ddsketch]]) | Relative error α on the value (e.g. 1%) | **Fully**, exactly | O(log range / α) buckets; a few KB | Deterministic, mergeable, fast insert (log + increment) | Size grows with dynamic range; needs positive/negative split | Datadog, OpenTelemetry exponential histograms |
| **KLL** | Rank error ε, provably near-optimal space | Yes | ~KB for ε≈1% | Worst-case guarantees, any comparable type | Rank error ≠ value error on heavy tails | Apache DataSketches, Druid |
| **HLL / HLL++** | Std error 1.04/√m | Yes (register max) | 2^p registers; Redis 16384 regs = 12 KB → 0.81% | Distinct counts (e.g. active series, unique devices) | Small-set bias (HLL++ fixes it) | Redis, Druid, BigQuery, ClickHouse `uniq` |
| Prometheus native histogram | Exponential buckets, schema-defined growth factor | Yes (same schema) | Sparse buckets | Integrated into PromQL (`histogram_quantile`) | Fixed relative resolution | Prometheus ≥3.x |

Sources: [DDSketch PVLDB 12(12)](https://www.vldb.org/pvldb/vol12/p2195-masson.pdf); [KLL vs t-digest study](https://datasketches.apache.org/docs/QuantilesStudies/KllSketchVsTDigest.html); [t-digest arXiv 1902.04023](https://arxiv.org/abs/1902.04023); [HLL++ (Heule et al. 2013)](https://research.google/pubs/pub40671/); [Redis HLL](https://www.antirez.com/news/75); [Prometheus native histograms](https://prometheus.io/docs/prometheus/latest/querying/basics/).

## Placing sketches in a TSDB
- **Per block**: a DDSketch with α=2% is about 0.5–2 KB per field per block. For 64 KB blocks that is 1–3% overhead per field. Only worth it for fields declared `quantiles=true`.
- **Per rollup bucket**: the right default. A 1-minute rollup with a sketch lets `p99 over 30 days` merge ~43 k sketches without touching raw data.
- **At query time**: compute exact quantiles over decoded blocks for short ranges. Use sketches when the range covers many rolled-up buckets. The planner rule mirrors [[zone-maps]]: full buckets from summaries, edges exact.
- **Distinct series counts** (cardinality monitoring, [[high-cardinality]]): one HLL per partition.

## Relevance to a lightweight TSDB
**Adopt DDSketch** (or the OpenTelemetry exponential-histogram encoding, which is wire-compatible with OTLP and Prometheus native histograms) as the single quantile sketch. It is about 200 lines of code, deterministic and exactly mergeable. **Adopt HLL** only for internal cardinality stats. **Avoid t-digest** as a stored format, because merges are order-dependent and non-deterministic. It remains fine as a transient query-time structure.

## See also
[[zone-maps]] · [[downsampling-and-rollups]] · [[promql]] · [[high-cardinality]] · [[masson-2019-ddsketch]] · [[dunning-2019-t-digest]] · [[query-and-indexing-landscape]]

## References
- Masson, Rim, Lee, *DDSketch*, PVLDB 12(12) 2019: https://www.vldb.org/pvldb/vol12/p2195-masson.pdf
- Dunning & Ertl, *Computing Extremely Accurate Quantiles Using t-Digests*: https://arxiv.org/abs/1902.04023
- Karnin, Lang, Liberty, *Optimal Quantile Approximation in Streams*, FOCS 2016: https://arxiv.org/abs/1603.05346
- Apache DataSketches KLL vs t-digest: https://datasketches.apache.org/docs/QuantilesStudies/KllSketchVsTDigest.html
- Flajolet et al. 2007 HLL: https://dmtcs.episciences.org/3545/pdf ; Heule et al. 2013 HLL++: https://research.google/pubs/pub40671/
