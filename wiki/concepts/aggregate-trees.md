---
title: Aggregate trees (BTrDB-style multi-resolution statistics)
type: concept
tags: [indexing, time-index, aggregates, btrdb, segment-tree, multi-resolution]
sources: [andersen-2016-btrdb, https://www.usenix.org/conference/fast16/technical-sessions/presentation/andersen, https://arxiv.org/abs/2106.12505]
updated: 2026-12-28
---

# Aggregate trees

**TL;DR.** An aggregate tree puts mergeable statistics in *every internal node* of a time-partitioned tree, not only on the leaves (blocks). A window aggregate at **any** resolution then costs O(log N + output) node reads, whatever the window size. BTrDB (FAST 2016) is the canonical TSDB example. It is a K=64-ary, copy-on-write, version-annotated tree whose internal nodes hold (min, mean, max, count) per child. It answers "statistical" queries over a year of 120 Hz data in <200 ms ([[andersen-2016-btrdb]]). For a lightweight TSDB, a *full* BTrDB tree is overkill. A **2–3 level hierarchy over block summaries** (block → ~64 blocks → ~4096 blocks), or an implicit segment tree over the per-series block-summary array, gives the same asymptotics at a few hundred bytes per series.

## BTrDB numbers (reported, [[andersen-2016-btrdb]])
| Item | Value |
|---|---|
| Fan-out K | 64. Internal node covers aligned intervals of 2^(63−d)·… ns |
| Internal node | 2×8×K (child addr + version) + 4×8×K stats = ~3 KB for K=64 (pre-compression) |
| Leaf | Up to 1024 (time, value) pairs, 16 KB raw |
| Stats overhead | <0.3% for a single version |
| Storage | 5.514 B/point including stats and history, so a 2.9× ratio vs 16 B raw. 2.1 trillion points in production |
| Throughput (4-node cluster) | 53 M inserts/s, 119 M queried values/s |
| Query API | `GetStatisticalRange(uuid, start, end, version, resolution) → [(t, min, mean, max, count)]` |

Statistics are computed **at insert time** and are always consistent with the data, because the copy-on-write update recomputes the path to the root. Versions also give cheap "what changed since v" diffs.

## Variants
- **Segment tree / Fenwick tree over block summaries.** This is an implicit array layout with no pointers. Range-merge in O(log n). Appends are O(log n). Good fit for append-only series.
- **Fixed rollup tiers** (1 m, 1 h, 1 d) as in [[downsampling-and-rollups]]. These are equivalent to a tree with irregular fan-out aligned to calendar units. They are better for `time_bucket` queries but not for arbitrary pixel widths.
- **Mr. Plotter** (2021) unifies BTrDB statistical summaries with visualisation-level data reduction ([arXiv 2106.12505](https://arxiv.org/abs/2106.12505)).
- **IoTDB / TsFile metadata**: file → chunk → page statistics form a 3-level tree that M4-LSM exploits ([[rui-2024-m4-lsm]]).

## Costs and pitfalls
- **Out-of-order writes** must update ancestors. That is cheap when stats are mergeable and the tree is shallow. Non-invertible stats (min/max) need recomputation from children, not subtraction.
- **Deletes and updates** break min/max unless recomputed. BTrDB's CoW handles this. An append-only TSDB with tombstones must mark affected summaries stale ([[rui-2024-m4-lsm]] handles this explicitly).
- Fan-out must match block sizes. BTrDB notes that too large a K makes on-the-fly computation at the leaf level dominate latency variance.

## Relevance to a lightweight TSDB
**Adapt.** Keep TritanDB's per-block summaries as the leaves ([[zone-maps]]). Add **one or two summary levels** (e.g. a node every 64 blocks), stored as compact arrays in the series index. On a Pi, a year of 1 Hz data for one 8-field series is about 30 M points, or roughly 500 blocks of 64 KB. That gives 500 leaf summaries, about 8 level-1 nodes and 1 root. A query over any window reads at most ~2×63 leaf summaries plus 2 edge blocks. **Avoid** BTrDB's versioned CoW tree unless historical versioning is a requirement.

## See also
[[zone-maps]] · [[downsampling-and-rollups]] · [[m4-aggregation]] · [[btrdb]] · [[andersen-2016-btrdb]] · [[query-and-indexing-landscape]]

## References
- Andersen & Culler, *BTrDB: Optimizing Storage System Design for Timeseries Processing*, FAST 2016: https://www.usenix.org/conference/fast16/technical-sessions/presentation/andersen
- Mr. Plotter (2021): https://arxiv.org/abs/2106.12505
