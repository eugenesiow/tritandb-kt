---
title: Roaring bitmaps
type: concept
tags: [indexing, bitmaps, postings, compression]
sources: [lemire-2016-roaring, https://arxiv.org/abs/1402.6407, https://arxiv.org/abs/1603.06549]
updated: 2026-12-28
---

# Roaring bitmaps

**TL;DR.** Roaring is a compressed bitmap for sets of 32-bit integers, used in Lucene, Spark, Druid, Kylin, ClickHouse and Pilosa. It splits the integer space into 2¹⁶-value chunks keyed by the high 16 bits. Each chunk uses whichever container is smallest: a **sorted array of u16** (sparse, ≤4096 values), a **4096×u16 bitset (8 KB)** (dense), or **run-length** containers (long runs). Set operations dispatch per container pair and are SIMD-friendly. For a TSDB, Roaring is the best representation for **postings lists that may be dense**, such as `region="eu"` over millions of series, and for **per-block row filters** (a selection vector). For tiny IoT deployments, plain sorted `IntArray`s are simpler and nearly as fast.

## Key numbers (reported)
| Claim | Value | Source |
|---|---|---|
| vs WAH/Concise/EWAH (RLE bitmaps) | Several times faster, up to 2 orders of magnitude, and better compression | [[lemire-2016-roaring]] |
| 2014 original | Often 2× smaller and up to 900× faster intersections than compressed alternatives | [Chambi et al. 2014](https://arxiv.org/abs/1402.6407) |
| Container switch | Array → bitmap at 4096 entries (8 KB either way) | [arXiv 1603.06549](https://arxiv.org/abs/1603.06549) |
| Weakness of v1 | No run compression. Fixed by adding run containers ("Roaring+Run") | same |

## Where it fits in a TSDB
| Use | Alternative | Choose Roaring when |
|---|---|---|
| Postings list `term → series IDs` | Sorted u32 list (Prometheus) | Lists are dense, or you need fast OR/AND-NOT over many terms (regex matchers) |
| Selection vector inside a block (rows passing a predicate) | u16 index array / byte mask | Late materialisation across several columns |
| Tombstones / deletes | Interval list | Deletes are scattered |
| Distinct-series count per block | [[sketches]] (HLL) | Exact counts are needed and IDs are dense |

Prometheus deliberately uses plain sorted lists with a lazy k-way merge or intersect ([[inverted-index]]). Series IDs per block are dense (0..N), so for small N a list and a bitmap converge in size.

## Implementations relevant to a JVM / Kotlin or native engine
- Java: `org.roaringbitmap:RoaringBitmap` (the reference implementation, used by Lucene and Spark).
- C/C++: CRoaring (AVX2/AVX-512, NEON). Rust: `roaring`/`croaring`. All share one portable serialisation format: https://github.com/RoaringBitmap/RoaringFormatSpec

## Relevance to a lightweight TSDB
**Adapt.** Start with sorted `IntArray` postings (zero dependencies, trivially mmap-able). Switch a list to a Roaring container when it exceeds about 1/16 of the series in its partition, or adopt the Roaring serialisation format from day one so the on-disk format never changes. **Avoid** older RLE bitmaps (WAH/EWAH/Concise).

## See also
[[inverted-index]] · [[high-cardinality]] · [[vectorized-execution]] · [[lemire-2016-roaring]]

## References
- Lemire, Ssi-Yan-Kai, Kaser. *Consistently faster and smaller compressed bitmaps with Roaring*, SPE 2016: https://arxiv.org/abs/1603.06549
- Chambi, Lemire, Kaser, Godin. *Better bitmap performance with Roaring bitmaps*, 2014/2016: https://arxiv.org/abs/1402.6407
- https://roaringbitmap.org/
