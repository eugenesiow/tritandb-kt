---
title: BTrDB (Berkeley Tree Database)
type: system
tags: [storage-engine, copy-on-write, time-partitioning-tree, aggregates, versioning, high-frequency]
sources: [andersen-2016-btrdb]
updated: 2026-12-28
---

# BTrDB

**TL;DR.** BTrDB (FAST 2016) stores each stream as a **time-partitioning, version-annotated, copy-on-write k-ary tree** (K=64). Leaves hold raw (time, value) pairs. Every internal node holds **min/mean/max/count summaries** of its children, updated for free during the COW path copy. Statistical queries at any resolution walk only to the matching depth, so the cost is proportional to the number of *output* points, not raw points. Out-of-order inserts and corrections are first-class: each insert batch is a new version. It reported **53M inserts/s and 119M queried values/s** on a 4-node cluster for 120 Hz grid sensors (µPMUs). This is the purest form of the "aggregates in the index" idea that the TrTable block index also uses ([[aggregate-trees]]).

## Storage-engine design ([[andersen-2016-btrdb]])
| Element | Detail |
|---|---|
| Tree | Each level splits time into K=64 children. Depth is set by sample interval, so a uniformly sampled stream has fixed depth |
| Internal node | 2×8×K bytes for child addresses + versions, plus 4×8×K for min/mean/max/count ≈ **3 KB at K=64**. Internal nodes are <0.3% of footprint |
| Leaf | 16 B per (t, v) pair. N_leaf=1024 → 16 KB before compression. Delta-delta on mantissa/exponent streams, exponent elided when unchanged → **2.9× compression** on µPMU data |
| Versioning | Every insert batch writes a new overlay root (COW). Old versions stay queryable. `ComputeDiff(v1, v2, res)` descends only into nodes with version ≥ v1, so downstream analytics keep 8 bytes of state ("last version processed") |
| Native addresses | Tree pointers are directly resolvable by the storage layer, so one I/O per node with no translation map |
| Write path | Per-stream **coalescence buffer** commits at **5 s or 16k points**, then a COW merge, then blocks with native addresses |
| Storage | Blocks in Ceph (RADOS). Root/version map in MongoDB |
| APIs | InsertValues, RawValues, **StatisticalRange(res)**, GetNearestValue, ComputeDiff, DeleteRange, Flush |

## Relevance to a lightweight TSDB
- **Adopt:** precomputed aggregates at multiple resolutions in the index (TrTables do this at one level, BTrDB at every level). The idea that statistical queries should cost O(output) ([[m4-aggregation]], [[downsampling-and-rollups]]). Version-annotated edges if you want cheap "what changed since X" for [[edge-cloud-sync]] and [[continuous-queries]].
- **Adapt:** COW path copying rewrites log_K(N) internal nodes per commit. That is fine with a 5 s / 16k-point batching window and wasteful for single points. On SD cards, batch aggressively ([[flash-and-sd-card-wear]]).
- **Avoid:** the Ceph + MongoDB dependencies. A single-node design can store the tree in one append-only file.

## See also
[[aggregate-trees]] · [[akumuli]] · [[trtable]] · [[out-of-order-ingestion]] · [[zone-maps]] · [[storage-engine-landscape]]

## References
- [[andersen-2016-btrdb]]: https://www.usenix.org/conference/fast16/technical-sessions/presentation/andersen (PDF: https://www.usenix.org/system/files/conference/fast16/fast16-papers-andersen.pdf)
