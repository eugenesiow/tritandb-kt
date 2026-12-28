---
title: Gorilla and Beringei (Facebook)
type: system
tags: [in-memory, compression, write-through-cache, block-files, metrics]
sources: [pelkonen-2015-gorilla, https://github.com/facebookarchive/beringei]
updated: 2026-12-28
---

# Gorilla / Beringei

**TL;DR.** Gorilla (VLDB 2015) was Facebook's **in-memory, write-through cache** of the last **26 h** of monitoring data in front of the HBase-based ODS TSDB. It is best known for its compression ([[gorilla-xor-compression]], [[timestamp-compression]]): **1.37 bytes/point, 12× smaller**, so 26 h fit in **1.3 TB of RAM across 20 hosts**. It cut query latency **73×** and raised throughput **14×** versus HBase. Its storage design is equally instructive. Each series is a list of closed **2-hour blocks** plus one open append-only block. Persistence is a per-shard append log (explicitly *not* a WAL, buffered **64 KB ≈ 1–2 s**), and every 2 h complete **block files** are written, then a **checkpoint** file is touched. **Beringei** (2016, open source, now archived) was its C++ release.

## Storage ([[pelkonen-2015-gorilla]])
| Element | Detail |
|---|---|
| In memory | ShardMap → TSmap (vector of `shared_ptr<TS>` + case-insensitive name map) → TS. Each TS = closed 2 h blocks + 1 open block (append-only bit string). Closed blocks are copied into large slabs to cut fragmentation |
| Reads | Copy whole compressed blocks into the RPC response. The client decompresses |
| Disk (GlusterFS, 3× replicated) | Per shard: key list, append-only logs, complete block files, checkpoint files |
| Log | One per shard, interleaving series, with a 32-bit ID per point. Buffered up to **64 KB** (1–2 s), so a crash may lose that much, by design, to favour write availability |
| Block files | Every 2 h: consecutive **64 KB slabs** of blocks copied as-is from memory + a list of (series ID, block ptr). Then a checkpoint is touched and logs deleted. With no checkpoint, recovery reads the log only |
| Scale | 700M points/min. ~16 GB on disk per shard, read back in minutes |
| Block span | Compression improves up to ~2 h blocks, with little gain beyond (paper Fig. 6) |

## Relevance to a lightweight TSDB
- **Adopt:** the lifecycle append log → immutable block file → checkpoint marker → delete log. 64 KB slab I/O units (the same 64 KB TritanDB chose, see [[block-size-tradeoffs]]). Returning compressed blocks to clients to push decode cost outward ([[query-on-compressed-data]]).
- **Adapt:** lossy 64 KB log buffering is a durability *mode*, not a default ([[fsync-and-durability]]). The 2 h block finding is for 60 s-interval monitoring. For high-rate IoT, cap blocks by bytes.
- **Avoid:** RAM-only retention on small devices.

## See also
[[gorilla-xor-compression]] · [[monarch]] · [[m3db]] · [[prometheus-tsdb]] · [[head-block-and-wal]] · [[storage-engine-landscape]]

## References
- [[pelkonen-2015-gorilla]]: PVLDB 8(12) 2015, https://www.vldb.org/pvldb/vol8/p1816-teller.pdf
- Beringei repo (archived): https://github.com/facebookarchive/beringei
