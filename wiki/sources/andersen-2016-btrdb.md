---
title: "Andersen & Culler 2016 — BTrDB: Optimizing Storage System Design for Timeseries Processing"
type: source
tags: [btrdb, aggregate-trees, copy-on-write, statistical-queries, storage-engine]
sources: [https://www.usenix.org/conference/fast16/technical-sessions/presentation/andersen]
updated: 2026-12-28
---

# Andersen & Culler (2016). *BTrDB*. USENIX FAST 2016

**TL;DR.** BTrDB was built for micro-synchrophasors (uPMUs): 12 streams × 120 Hz per device, 100 ns timestamps, with out-of-order and duplicate arrival. It stores each stream in a **time-partitioning, version-annotated, copy-on-write K-ary tree (K=64)**. Every internal node holds **(min, mean, max, count)** for each child, computed at insert time. `GetStatisticalRange(…, resolution)` therefore returns multi-resolution summaries by reading internal nodes, not raw points, and versions give cheap change sets. This is the reference design for [[aggregate-trees]].

## Key numbers (reported)
| Metric | Value |
|---|---|
| Throughput, 4-node cluster | **53 M inserted values/s**, **119 M queried values/s** |
| Design target | >1000 uPMUs per server, i.e. 1.4 M inserts/s per node |
| Internal node | 2·8·K (addresses + versions) + 4·8·K (stats) ≈ 3 KB at K=64 |
| Leaf | Up to 1024 points × 16 B = 16 KB |
| Stats overhead | <0.3% for one version of a K=64 tree |
| Production | 2.757 TB for 2.1 trillion points = 5.514 B/point including stats and history → **2.9×** vs 16 B raw |
| Statistical query | A year of data located in <200 ms; one plot column covers 4.2 M points |
| Comparison | KairosDB, OpenTSDB and Cassandra-based stores reported far below 1 M values/s per server at the time |

## Storage-engine details
Added by the storage-engine research pass. See [[btrdb]] and [[storage-engine-landscape]].
- **Write path:** inserts are demultiplexed into per-stream **coalescence buffers**. Each buffer commits as one COW merge after **5 s or 16k points**, whichever comes first. Batching is what makes COW path-copying affordable.
- **Native addresses:** tree pointers are directly resolvable by the block store, so each node fetch is one I/O with no translation map. Fresh addresses are pre-allocated, and the "generation linker" patches them bottom-up before the root is written.
- **Atomicity:** stats are always consistent with data. A failure before the new root is written leaves the whole overlay unreachable.
- **Leaf compression:** delta-delta coding over the mantissa and exponent streams separately. The exponent is elided when its delta-delta is zero.
- **Backing stores:** blocks in Ceph (RADOS), with the root/version map in MongoDB. The SEDA pipeline (request → write → storage stages) uses back-pressure between stages.

## API
`InsertValues`, `DeleteRange`, `QueryRange`, `GetStatisticalRange(uuid, start, end, version, resolution)`, `ComputeDiff(v1, v2)`, `GetNearestValue`.

## Relevance to a lightweight TSDB
- **Adopt:** stats at every level of the time hierarchy, computed at write time and mergeable (min/mean/max/count, plus first/last for [[m4-aggregation]]).
- **Adapt:** use a shallow implicit hierarchy over block summaries instead of a pointer-based CoW tree ([[aggregate-trees]], [[zone-maps]]).
- **Avoid:** full versioning unless required. It adds node size and write amplification, which matters on SD cards ([[flash-and-sd-card-wear]]).

## See also
[[aggregate-trees]] · [[btrdb]] · [[zone-maps]] · [[m4-aggregation]]

## References
- https://www.usenix.org/conference/fast16/technical-sessions/presentation/andersen
