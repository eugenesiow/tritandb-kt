---
title: "Dunning & Ertl 2019 — Computing Extremely Accurate Quantiles Using t-Digests"
type: source
tags: [sketches, quantiles, t-digest]
sources: [https://arxiv.org/abs/1902.04023, https://datasketches.apache.org/docs/QuantilesStudies/KllSketchVsTDigest.html]
updated: 2026-12-28
---

# Dunning & Ertl (2019). *Computing Extremely Accurate Quantiles Using t-Digests*. arXiv 1902.04023

**TL;DR.** t-digest clusters values into centroids whose maximum size follows a **scale function** of quantile q. Centroids are tiny near q=0 and q=1 and large near the median, so accuracy is roughly proportional to q(1−q): **excellent at extreme tails**. A single compression parameter δ bounds memory. It is a heuristic (1-D k-means–like). It has **no formal error guarantee**, can be arbitrarily wrong on adversarial input, and merge results depend on order. Apache DataSketches' study notes it gives no value-space accuracy guarantees or error bounds, unlike KLL.

## Relevance to a lightweight TSDB
Good as a *transient* query-time structure for accurate p99.9 over raw data. Prefer [[masson-2019-ddsketch]] as the *stored*, mergeable sketch in rollups ([[sketches]]).

## See also
[[sketches]] · [[masson-2019-ddsketch]]

## References
- https://arxiv.org/abs/1902.04023 · https://github.com/tdunning/t-digest · https://datasketches.apache.org/docs/QuantilesStudies/KllSketchVsTDigest.html
