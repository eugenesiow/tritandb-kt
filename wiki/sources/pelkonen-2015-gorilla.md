---
title: "Pelkonen et al. 2015: Gorilla: A Fast, Scalable, In-Memory Time Series Database"
type: source
tags: [gorilla, compression, in-memory, facebook, block-files]
sources: [https://www.vldb.org/pvldb/vol8/p1816-teller.pdf]
updated: 2026-12-28
---

# Pelkonen et al. (2015). *Gorilla*. PVLDB 8(12): 1816–1827

**TL;DR.** Facebook's in-memory write-through cache for the ODS monitoring TSDB (HBase). It holds 26 h of data. It introduced delta-of-delta timestamps and XOR float compression ([[gorilla-xor-compression]], [[timestamp-compression]]), the most-copied TSDB codec of the decade. This page records the **storage and system** claims. Codec details live on the concept pages. System page: [[gorilla-beringei]].

## Key claims
| Topic | Claim |
|---|---|
| Motivation | 85% of ODS queries were for the last 26 h. HBase query latency had grown to seconds |
| Workload | 700M points/min. 2 billion unique series |
| Compression | 16 B → **1.37 B/point (12×)** |
| Footprint | 26 h in **1.3 TB RAM over 20 hosts** per region (2 regions) |
| Speed-up vs HBase | **73× lower query latency, 14× higher throughput** |
| Blocks | Per series: closed 2 h blocks + 1 open append-only block. Compression gains flatten beyond ~2 h |
| Persistence | Per-shard append log buffered to **64 KB** (1–2 s, not a WAL, lossy on crash). 2-hourly **block files** of 64 KB slabs + (series ID, ptr) list. **Checkpoint** file marks completion, then logs deleted |
| Failure | Two in-memory replicas in different regions. Shards reassigned within minutes (≈16 GB/shard read from GlusterFS) |

## Relevance to a lightweight TSDB
Adopt the codec ideas and the log → block file → checkpoint lifecycle. Treat the lossy log as an opt-in durability mode ([[fsync-and-durability]]).

## See also
[[gorilla-beringei]] · [[gorilla-xor-compression]] · [[timestamp-compression]] · [[head-block-and-wal]] · [[adams-2020-monarch]]

## References
- https://www.vldb.org/pvldb/vol8/p1816-teller.pdf
