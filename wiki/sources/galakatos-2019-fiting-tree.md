---
title: "Galakatos et al. 2019 — FITing-Tree: A Data-aware Index Structure"
type: source
tags: [learned-index, indexing, piecewise-linear]
sources: [https://arxiv.org/abs/1801.10207]
updated: 2026-12-28
---

# Galakatos, Markovitch, Binnig, Fonseca, Kraska (2019). *FITing-Tree*. SIGMOD 2019, pp. 1189–1206

**TL;DR.** FITing-Tree approximates the sorted key→position function with **piecewise linear segments under a fixed maximum error** ("shrinking cone" greedy segmentation). Each segment stores only its start key and slope. A B+-tree indexes segment start keys. A **cost model** chooses the error bound from a latency target (e.g. 500 ns) or a space budget (e.g. 100 MB). It reports lookup performance comparable to full indexes with orders-of-magnitude less storage.

## Key points
| Point | Detail |
|---|---|
| Error bound | Guarantees the local search window. Least-squares fits give no max-error guarantee, hence greedy bounded segmentation |
| Inserts | Per-segment buffers, re-segmented when full |
| Relation to PGM | PGM later made segmentation optimal and recursive with proofs ([[ferragina-2020-pgm-index]]) |

## Relevance to a lightweight TSDB
The same conclusion as [[learned-indexes]] applies. The cost-model idea of tuning error to a latency or space budget is a good template for choosing **block size** too ([[block-size-tradeoffs]]).

## See also
[[learned-indexes]] · [[ferragina-2020-pgm-index]]

## References
- https://arxiv.org/abs/1801.10207 · DOI 10.1145/3299869.3319860
