---
title: "Masson, Rim, Lee 2019 — DDSketch"
type: source
tags: [sketches, quantiles, ddsketch, mergeable]
sources: [https://www.vldb.org/pvldb/vol12/p2195-masson.pdf, https://arxiv.org/abs/1908.10693]
updated: 2026-12-28
---

# Masson, Rim, Lee (2019). *DDSketch: A fast and fully-mergeable quantile sketch with relative-error guarantees*. PVLDB 12(12)

**TL;DR.** Rank-error sketches (GK, KLL) and t-digest can return values with **arbitrarily large relative error** on heavy-tailed data such as latencies. DDSketch maps each value to a logarithmic bucket `⌈log_γ(x)⌉` with `γ = (1+α)/(1−α)`. Any quantile is then returned within **relative error α** of the true value. Merging is bucket-wise addition, so it is **exact and order-independent** ("fully mergeable"). Size is bounded by collapsing the lowest buckets. Developed and used at Datadog. OpenTelemetry's exponential histogram and Prometheus native histograms use the same log-bucket principle.

## Key claims
| Claim | Detail |
|---|---|
| Guarantee | Relative error α on the quantile *value* over arbitrary ranges |
| Mergeability | First fully mergeable sketch with formal relative-error guarantees (authors' claim) |
| Speed | Insert = log + array increment |
| Bounded size | Collapse lowest buckets; guarantees hold for upper quantiles |

## Relevance to a lightweight TSDB
The recommended stored quantile sketch per rollup bucket ([[sketches]]). It is deterministic, simple and composes with block summaries.

## See also
[[sketches]] · [[dunning-2019-t-digest]] · [[downsampling-and-rollups]]

## References
- https://www.vldb.org/pvldb/vol12/p2195-masson.pdf · https://arxiv.org/abs/1908.10693 · summary: https://blog.acolyer.org/2019/09/06/ddsketch/
