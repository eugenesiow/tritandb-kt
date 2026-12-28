---
title: Akumuli (NB+tree)
type: system
tags: [storage-engine, nb-tree, append-only, aggregates, per-series, embedded]
sources: [https://akumuli.org/akumuli/2017/04/29/nbplustree/, siow-2018-tritandb]
updated: 2026-12-28
---

# Akumuli

**TL;DR.** Akumuli (Eugene Lazin, C++) is a single-node TSDB built on the **Numeric B+tree (NB+tree)**: one append-only B+tree **per series**, grown bottom-up without node splits because timestamps arrive in order. Inner nodes carry aggregates. A tree is a list of **extents** (extent *k* is a height-*k* subtree), so only one leaf plus a few inner nodes per series live in RAM. It is the closest industry analogue to [[trtable]] (per-series, append-only, aggregate index, no compaction), and one of the systems TritanDB beat in its 2017 benchmarks ([[siow-2018-tritandb]]).

## Design ([NB+tree post, 2017](https://akumuli.org/akumuli/2017/04/29/nbplustree/))
| Aspect | Detail |
|---|---|
| Per-series tree | Column-like reads, parallel writes, low write amplification |
| Extents | Extent 1 = in-memory leaf. Extent 2 = height-2 tree, and so on. Fan-out **32**. Leaf ≈ **1,000 points** (compressed, variable count). Level 2 ≈ 32k. Level 3 > 10M. Max 10 extents (>10^16 points, >300 years at µs) |
| Growth | When a level fills it is written to disk and its address added to the next level up. No splits, no rewrites. "Merging" is just adding a root address |
| Node size | All nodes the same size, page-aligned writes |
| Aggregates | Stored in inner nodes, so aggregation and resampling skip leaves |
| Memory | ~1 leaf + a few inner nodes per series. The author contrasts this with LSM memtable batching |
| Crash recovery | Not a per-tree WAL (too many trees). A separate mechanism is documented externally |
| OOO | Backfill "can be implemented" but is out of scope of the design |
| Performance | ~16M points/s on a c3.8xlarge (author's benchmark) |

## Relevance to a lightweight TSDB
- **Adopt:** extents (a log-structured stack of complete subtrees) are a clean way to get a multi-level aggregate index ([[aggregate-trees]]) on top of append-only per-series blocks with O(log N) RAM per series. This is a natural evolution of the single-level TrTable block index.
- **Adapt:** with 100k+ series, a file per series (TrTables) stresses the filesystem ([[high-cardinality]]). Shared append files with per-series extents are the middle ground.
- **Avoid:** having no OOO story. Pair it with a reorder buffer ([[quantum-reordering-buffer]]) and a late-data side path ([[out-of-order-ingestion]]).

## See also
[[btrdb]] · [[trtable]] · [[aggregate-trees]] · [[storage-engine-landscape]] · [[tritandb]]

## References
- Lazin, "NB+tree" (2017): https://akumuli.org/akumuli/2017/04/29/nbplustree/
- [[siow-2018-tritandb]] (benchmark comparison incl. Akumuli)
