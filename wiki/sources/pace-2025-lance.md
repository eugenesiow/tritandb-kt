---
title: "Pace et al. 2025: Lance: Efficient Random Access in Columnar Storage through Adaptive Structural Encodings"
type: source
tags: [file-format, lance, parquet, random-access, columnar]
sources: [https://arxiv.org/abs/2504.15247]
updated: 2026-12-28
---

# Pace, She, Xu, Jones, Lockett, Wang, Shah (2025). *Lance*. arXiv 2504.15247

**TL;DR.** From LanceDB. It studies random access versus scan in columnar formats. Its key finding for anyone storing time series in [[parquet]]: **default Parquet settings are terrible for point lookups**, and tuned Parquet is **>60× faster**. Lance 2.1 adds two "structural encodings": **mini-block** for small values (4–8 KiB chunks decoded whole) and **full-zip** for large values (at most 1–2 I/Os per lookup with no search cache).

## Key claims
- Parquet random access ≈ 1 I/O to fetch the page plus binary search over the page offset index. parquet-rs defaults gave ~5.5k rows/s on small scalars versus ~350k rows/s tuned. **8 KiB pages** were best. Dictionary encoding hurt and was disabled.
- The offset index costs ~20 B/page, which can reach ~20 GiB of cache per billion rows with small pages on large values.
- Full scans of Parquet often reached only ~half of disk bandwidth, and row-group size was hard to tune.
- Mini-block search cache ≈24 B per chunk (≈1.28 GiB per billion rows without a repetition index).
- Lance 2.1 ties or beats Parquet on random access and often on scans (CPU-bound decompression in some cases). These are the authors' benchmarks, not time-series workloads.

## Relevance to a lightweight TSDB
A time-range query on a sorted series is closer to a scan than to random access. Latest-value and point-in-time lookups behave like random access. If Parquet is the cold format, set **small pages (~8–64 KiB) and write the page index** to make per-series seeks cheap. The 4–8 KiB mini-block is the same size class as TrTable blocks and Prometheus chunks.

## See also
[[columnar-file-formats]] · [[parquet]] · [[block-size-tradeoffs]]

## References
- https://arxiv.org/abs/2504.15247 (HTML: https://arxiv.org/html/2504.15247)
