---
title: "Kong et al. 2027 (FAST '27, prepub): PromTCS: Two-Dimensional Metadata Management and Tailored Hybrid Storage for Performance Monitoring Time Series"
type: source
tags: [storage-engine, compaction-free, hybrid-storage, metadata-index, wal, prometheus]
sources: [https://www.usenix.org/system/files/conference/fast27/fast27spring_prepub-kong.pdf]
updated: 2026-12-28
---

# Kong, Li, Zhao, Xu, Li, Wang (FAST '27, pre-publication). *PromTCS*

**TL;DR.** A 2026 pre-publication (USENIX FAST '27 spring) arguing that (1) label metadata and its indexes dominate TSDB memory at scale, and (2) LSM/block compaction causes large write amplification and write stalls. PromTCS splits labels into **metric labels** and **source labels** (series = (MetricID, SourceID)) with concurrency-friendly indexes. It stores hot data in **TreeSeries**, a **compaction-free** engine of **4 KB slabs** on NVMe, with cold data migrated to a time-partitioned LSM on HDD, and a **metadata-partitioned parallel WAL**. Claimed result: 3.2–5.9× higher insert throughput and 38.1–82.1% lower query latency than "advanced TSDBs" on the same hybrid storage.

## Key claims
- On Prometheus-style storage, the authors measured **compaction write amplification of 5.4×** (their Fig. 3). WAL lock and metadata-index lock contention block ingest threads.
- TreeSeries: slab = 4 KB (the SSD's smallest read/write unit), split into 256-byte items (MetricID 2 B + SourceID 8 B + chunk). A per-slab cache-aware B+tree index keyed by (SourceID, MetricID, time range). Order is kept by "metadata-driven relaxed ordering" instead of compaction.
- Early migration (avoid hot-tier saturation) and lazy flushing (keep migrated data on fast media) for cross-tier moves.
- WAL partitioned by MetricID into independent log groups, removing the global WAL lock and allowing parallel recovery.

## Relevance to a lightweight TSDB
This is independent 2026 evidence for TritanDB's 2017 bet that **time series do not need compaction** if the write path keeps per-series order. It also supports small fixed-size I/O units aligned to flash pages ([[flash-and-sd-card-wear]], [[block-size-tradeoffs]]). Status: pre-publication, numbers unreviewed.

## See also
[[prometheus-tsdb]] · [[trtable]] · [[lsm-tree]] · [[object-storage-tiering]] · [[wang-2021-heracles]] · [[write-ahead-log]] · [[inverted-index]]

## References
- https://www.usenix.org/system/files/conference/fast27/fast27spring_prepub-kong.pdf
