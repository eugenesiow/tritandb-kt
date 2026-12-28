---
title: VictoriaMetrics
type: system
tags: [storage-engine, lsm, mergetree, mergeset, compression, low-memory, metrics]
sources: [https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/, https://victoriametrics.com/blog/vmstorage-retention-merging-deduplication/, https://blog.elest.io/inside-victoriametrics-why-it-needs-less-ram-than-prometheus/]
updated: 2026-12-28
---

# VictoriaMetrics

**TL;DR.** A Go TSDB inspired by ClickHouse's MergeTree. It is famous for running Prometheus-scale workloads on a fraction of the RAM and disk. The key design choice: **no per-series in-memory head**. Samples are buffered ~1 s, turned into small sorted columnar **parts** (blocks of ≤8,192 samples of one series, timestamps and values in separate files), and merged in the background inside **monthly partitions**. Only a tiny `metaindex.bin` per part is held in RAM. Everything else is read via the OS page cache. The label index is a separate LSM (**mergeset**). It is the best existence proof that a lightweight TSDB can keep almost nothing on the heap.

## Write path ([vmstorage blog](https://victoriametrics.com/blog/vmstorage-retention-merging-deduplication/), [docs](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/))
1. Rows are buffered in raw-row shards. Flushed to an in-memory part at ~120 MB or every **2 s** ("up to a second" in the docs).
2. In-memory parts (≤60, ~10% of RAM, 1–17 MB each) are queryable. They are flushed to disk every **5 s** (`-inmemoryDataFlushInterval`). There is **no WAL**: the trade-off is a few seconds of loss on crash.
3. Disk parts: `data/small/YYYY_MM/` (≤~10 MB) and `data/big/YYYY_MM/` (up to min(1 TB, free/4)).
4. A part becomes visible only after it is fully written, fsynced and listed in `parts.json`. Partial parts are deleted on start. Merges are all-or-nothing.

## Part layout
```
part/ metadata.json (rows, blocks, min/max ts) · timestamps.bin · values.bin · index.bin (block headers) · metaindex.bin (in RAM)
```
Example big part (641 MB): values 604 MB, timestamps 24.7 MB, index 12.4 MB, metaindex 29.7 KB. Blocks are sorted by TSID, then time.

## Merging
Event-driven when parts pile up. Up to 15 parts merged at once. Target "merge multiplier" ≈7.5. Merges also do dedup (`-dedup.minScrapeInterval`), downsampling (Enterprise) and deleted-series cleanup. Merges are skipped if disk is short. Keep ≥20% free.

## Why so resource-efficient
| Reason | Detail |
|---|---|
| Nothing on heap | Only `metaindex.bin` is resident. The kernel can evict page cache under pressure, where a Go-heap head causes OOM kills ([elest.io](https://blog.elest.io/inside-victoriametrics-why-it-needs-less-ram-than-prometheus/), third-party) |
| Small writes | Flushes are compressed (~50 KB vs ~2 MB for a comparable Prometheus WAL write, same source) |
| Compression | Floats converted to scaled integers, then delta/delta-of-delta, varint, and **zstd** over blocks of ≤8K samples of one series |
| TSID cache | The mergeset inverted index maps labels → TSID. A TSID cache (~37% of allowed memory) lets ingest skip index lookups |
| Retention | Whole monthly partitions are dropped. A watcher runs every minute |

Vendor claims: up to 7× less RAM and 7× less storage than Prometheus/Thanos/Cortex, 10× less RAM than InfluxDB with millions of series, 20× faster ingest/query than InfluxDB and TimescaleDB. A third-party benchmark: 1M active series ≈1 GB RAM vs ≈8 GB for Prometheus, and ~0.4 vs ~4 bytes/point on that dataset ([elest.io](https://blog.elest.io/inside-victoriametrics-why-it-needs-less-ram-than-prometheus/)).

## Caveats
No checksums on data blocks. Corruption makes the process panic, with no repair. Out-of-order samples are accepted naturally, because parts are just sorted batches that merge, but late data creates overlapping parts until merged. Data is invisible for ~1 s.

## Query interface
Prometheus query API (drop-in for Grafana). Bulk export: `/api/v1/export` JSON lines (one series per line with `values[]` and `timestamps[]`), `/export/csv`, and `/export/native` ("the most efficient format for data export"). See [[prometheus-query-api]], [[query-wire-formats]].

## Relevance to a lightweight TSDB
- **Adopt:** separate timestamp and value streams; blocks of one series, sorted by series then time; atomic part publish via fsync + manifest rename; keep only a tiny metaindex in RAM; monthly or daily partition directories; **zstd over already-delta-encoded blocks** (see [[chimp-compression]], [[alp-compression]] for float codecs).
- **Adapt:** the 5 s no-WAL window is fine for metrics and questionable for IoT billing or sensor logs. Make it a knob. Merge-heavy LSM writes are SD-card-unfriendly ([[flash-and-sd-card-wear]]). Per-series append files avoid most merges for in-order data.
- **Avoid:** unchecksummed blocks. A Pi on flaky power needs CRCs.

## See also
[[clickhouse]] · [[lsm-tree]] · [[prometheus-tsdb]] · [[inverted-index]] · [[time-partitioning]] · [[head-block-and-wal]] · [[storage-engine-landscape]] · [[high-cardinality]]

## References
- Single-node docs (Storage section): https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/
- vmstorage retention, merging, dedup: https://victoriametrics.com/blog/vmstorage-retention-merging-deduplication/
- Third-party analysis (elest.io): https://blog.elest.io/inside-victoriametrics-why-it-needs-less-ram-than-prometheus/
