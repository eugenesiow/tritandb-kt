---
title: "Van Der Donckt et al. 2023 — MinMaxLTTB (and Steinarsson 2013 LTTB)"
type: source
tags: [visualization, downsampling, lttb, minmax]
sources: [https://arxiv.org/abs/2305.00332, https://skemman.is/handle/1946/15343]
updated: 2026-12-28
---

# Van Der Donckt, Van Der Donckt, Rademaker, Van Hoecke (2023). *MinMaxLTTB: Leveraging MinMax-Preselection to Scale LTTB*. arXiv 2305.00332

**TL;DR.** **LTTB** (Largest-Triangle-Three-Buckets; Steinarsson, MSc thesis, University of Iceland, 2013) picks, in each bucket, the point that forms the largest triangle with the previously selected point and the next bucket's average. It is a visually representative *selection* (not an aggregate), used by Uber's M3 and TimescaleDB's `lttb()` hyperfunction. **MinMaxLTTB** first preselects min/max points (a small multiple of the output size) and then runs LTTB on them. It is **more than an order of magnitude faster** than LTTB with similar visual quality. Code: github.com/predict-idlab/MinMaxLTTB.

## Relevance to a lightweight TSDB
LTTB is sequential and not decomposable per block, but the MinMax preselection *is* decomposable. A TSDB can compute M4/MinMax from block summaries ([[m4-aggregation]]) and run LTTB on the reduced set. This offers both pixel-exact (M4) and smooth (LTTB) reducers cheaply.

## See also
[[m4-aggregation]] · [[jugel-2014-m4]] · [[downsampling-and-rollups]]

## References
- https://arxiv.org/abs/2305.00332
- Steinarsson thesis: https://skemman.is/handle/1946/15343 · JS reference: https://github.com/sveinn-steinarsson/flot-downsample
