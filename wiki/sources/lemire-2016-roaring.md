---
title: "Lemire, Ssi-Yan-Kai, Kaser 2016 — Consistently faster and smaller compressed bitmaps with Roaring"
type: source
tags: [bitmaps, roaring, indexing, postings]
sources: [https://arxiv.org/abs/1603.06549, https://arxiv.org/abs/1402.6407]
updated: 2026-12-28
---

# Lemire, Ssi-Yan-Kai, Kaser (2016). *Consistently faster and smaller compressed bitmaps with Roaring*. Software: Practice & Experience 46(11)

**TL;DR.** Roaring partitions 32-bit integers by their high 16 bits into containers: **sorted u16 arrays** (sparse), **8 KB bitsets** (dense) and, in this paper's extension, **run containers**. The hybrid fixes original Roaring's weakness on long runs. It is several times, and up to two orders of magnitude, faster than RLE bitmaps (WAH, Concise, EWAH) while compressing better. Adopted by Lucene, Spark, Kylin and Druid. The 2014 predecessor (Chambi et al.) reported ~2× better compression and up to 900× faster intersections.

## Relevance to a lightweight TSDB
The best format for dense postings lists and selection bitmaps. See [[roaring-bitmaps]] and [[inverted-index]].

## See also
[[roaring-bitmaps]] · [[inverted-index]] · [[high-cardinality]]

## References
- https://arxiv.org/abs/1603.06549 · https://arxiv.org/abs/1402.6407 · https://roaringbitmap.org/
