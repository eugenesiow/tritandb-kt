---
title: The in-memory head block + WAL pattern
type: concept
tags: [storage-engine, head-block, memtable, wal, durability, write-path]
sources: [https://ganeshvernekar.com/blog/prometheus-tsdb-the-head-block/, pelkonen-2015-gorilla, adams-2020-monarch, wang-2021-heracles, https://victoriametrics.com/blog/vmstorage-retention-merging-deduplication/, https://m3db.io/docs/architecture/m3db/engine/, https://docs.influxdata.com/influxdb3/core/reference/internals/durability/]
updated: 2026-12-28
---

# Head block + WAL

**TL;DR.** Nearly every TSDB has the same hot path: append the point to a **log** for durability, append it to an **in-memory, per-series, already-compressed open block** (the *head*, *memtable*, *buffer* or *open block*), and when a block fills or a time window closes, **seal it into an immutable on-disk block** and truncate the log. Systems differ in (a) whether the log is a true WAL (fsync before ack), a write-behind or lossy buffered log, or absent, (b) how much of the head stays on the heap, and (c) what triggers a seal (sample count, bytes, time window). TritanDB's memtable (one compressed 64 KB block + index entry per series) is this pattern. Its gap was the absence of a WAL.

## Variants
| System | Log | Head | Seal trigger | Source |
|---|---|---|---|---|
| [[prometheus-tsdb]] | WAL, 128 MB segments, checkpoint on truncate. OOO uses a **write-behind log** | Per-series open chunk. Full chunks mmapped (v2.19+) | 120 samples / 2 h range. Head→block at 3 h span | [Vernekar](https://ganeshvernekar.com/blog/prometheus-tsdb-the-head-block/) |
| [[gorilla-beringei]] | Per-shard log buffered 64 KB (lossy, "not a WAL") | Open append-only block per series | 2 h. Block file + checkpoint | [[pelkonen-2015-gorilla]] |
| [[monarch]] | Recovery logs, no ack wait (best-effort) | Leaf in-memory store, shared timestamps | Background log rewrite | [[adams-2020-monarch]] |
| [[m3db]] | Commit log (fsync per write or batched), uncompressed | Per-series M3TSZ encoders per block bucket | Block window closes (warm) + cold flush | [M3DB](https://m3db.io/docs/architecture/m3db/engine/) |
| [[victoriametrics]] | **None** | Raw-row shards → in-memory parts (not per series) | 2 s / ~120 MB → in-memory part. 5 s → disk part | [VM blog](https://victoriametrics.com/blog/vmstorage-retention-merging-deduplication/) |
| [[influxdb-3]] Core | WAL file to object store every 1 s | Arrow buffers, ~15 min queryable | Parquet every 10 min | [durability](https://docs.influxdata.com/influxdb3/core/reference/internals/durability/) |
| InfluxDB TSM | WAL ≤10 MB segments, fsync | Uncompressed cache | Cache size / cold duration | [TSM](https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/) |
| [[apache-iotdb]], [[tdengine]], [[greptimedb]] | WAL | MemTable(s) (IoTDB: normal + delayed) | Memory threshold | [[wang-2023-iotdb]] |
| [[btrdb]] | (Ceph-backed commit) | Per-stream coalescence buffer | 5 s or 16k points | [[andersen-2016-btrdb]] |
| [[tritandb]] | **None** | QRB → per-series memtable (compressed 64 KB block) | Block full (64 KB) | [[siow-2018-tritandb]] |

## Design levers
- **Compressed vs raw head.** Compressing in the head (Prometheus, Gorilla, TritanDB, M3) costs CPU per point but uses ~1–2 B/point of RAM instead of 16+ B. Uncompressed heads (TSM cache, Arrow buffers) are simpler but RAM-hungry.
- **Heap residency.** Per-series heads cost RAM proportional to *active series*. Prometheus mmaps full chunks (up to −40% RAM, [Grafana](https://grafana.com/blog/2020/06/10/new-in-prometheus-v2.19.0-memory-mapping-of-full-chunks-of-the-head-block-reduces-memory-usage-by-as-much-as-40)). VictoriaMetrics avoids per-series heads entirely.
- **Shared timestamps** across a device's series in the head cut memory and work (Heracles +171% insert throughput, [[wang-2021-heracles]]; Monarch ~10 series per timestamp sequence).
- **Gradual flush.** Heracles' epoch manager keeps flushed-but-unreclaimed blocks queryable, so there is no flush cliff.
- **Durability vs latency.** fsync per write (slow on SD), **group commit every N ms** (QuestDB adaptive ≤50 ms, InfluxDB 3 1 s), or lossy buffers (Gorilla 64 KB, VictoriaMetrics 5 s). See [[write-ahead-log]], [[fsync-and-durability]].
- **Recovery time** grows with head size. Snapshots on shutdown (Prometheus memory snapshot, M3 snapshots) bound replay.

## Relevance to a lightweight TSDB
- **Adopt:** a compressed per-series head (as TritanDB has) + a **WAL with group commit** (default ~100 ms–1 s, configurable down to per-write fsync) + seal on bytes **or** age + a checkpoint marker on seal + log truncation.
- **Adapt:** for high cardinality on a Pi, seal small/slow series into a shared fragment file (TDengine `.stt`) rather than keeping an open block per series forever. Bound head RAM by evicting idle series' open blocks to disk.
- **Avoid:** no-WAL designs as the default (TritanDB 2017, VictoriaMetrics). Power loss on a Pi is routine ([[flash-and-sd-card-wear]]).

## See also
[[write-ahead-log]] · [[fsync-and-durability]] · [[prometheus-tsdb]] · [[quantum-reordering-buffer]] · [[trtable]] · [[out-of-order-ingestion]] · [[ring-buffer-ingestion]] · [[storage-engine-landscape]]

## References
Inline URLs above, plus [[pelkonen-2015-gorilla]], [[adams-2020-monarch]], [[wang-2021-heracles]], [[wang-2023-iotdb]], [[andersen-2016-btrdb]], [[siow-2018-tritandb]].
