---
title: "Ferragina & Vinciguerra 2020 — The PGM-index"
type: source
tags: [learned-index, indexing, piecewise-linear]
sources: [https://arxiv.org/abs/1910.06169, https://pgm.di.unipi.it/]
updated: 2026-12-28
---

# Ferragina & Vinciguerra (2020). *The PGM-index: a fully-dynamic compressed learned index with provable worst-case bounds*. PVLDB 13(8):1162–1175

**TL;DR.** The PGM-index builds an **optimal piecewise linear ε-approximation** of the key→position mapping in O(n) streaming time. It applies the construction recursively on segment keys, so a lookup is a few model evaluations plus a binary search over ±ε positions. It is the first learned index with **provable worst-case bounds** for predecessor and range queries and for updates. It also has compressed, distribution-aware and multicriteria variants.

## Key numbers (reported)
| Setting | Result |
|---|---|
| Static | Matches a cache-optimised static B+-tree's query time with **~83× less space** |
| Fully dynamic | Better query and update time than a B+-tree within **up to 1140× less space** |
| 2019 preprint | Claimed ">4 orders of magnitude" space reduction. Cite the published numbers above |

## Relevance to a lightweight TSDB
Monotone timestamps are the friendliest possible input. A perfectly regular series is one segment. In a block-based TSDB, though, the block directory is tiny and in-block positions follow from decoding, so **gains are marginal** ([[learned-indexes]]). Interpolation search over block start times captures most of the benefit. Useful for a global sorted multi-series file or MCU-class devices.

## See also
[[learned-indexes]] · [[galakatos-2019-fiting-tree]] · [[ding-2023-learned-index-sensors]]

## References
- https://arxiv.org/abs/1910.06169 · https://pgm.di.unipi.it/ · DOI 10.14778/3389133.3389135
