---
title: Learned indexes (PGM-index, FITing-tree, RadixSpline) for time series
type: concept
tags: [indexing, time-index, learned-index, pgm, fiting-tree]
sources: [ferragina-2020-pgm-index, galakatos-2019-fiting-tree, ding-2023-learned-index-sensors]
updated: 2026-12-28
---

# Learned indexes for time series

**TL;DR.** Learned indexes replace a B-tree's comparisons with a model that predicts a key's position, plus a bounded local search. The **FITing-tree** ([[galakatos-2019-fiting-tree]]) and **PGM-index** ([[ferragina-2020-pgm-index]]) use piecewise-linear segments with a guaranteed maximum error ε. The PGM matches a static B+-tree's lookup speed with **~83× less space**, and dynamic workloads with up to **1140× less space**. Timestamps in a TSDB are monotone and near-linear: an evenly spaced series is *one* segment. That makes them the ideal case for learned indexes. **But** a TSDB rarely needs a per-point index. It needs to find *a block* (handled by a sorted array of block start times, a few KB, searched by binary or interpolation search) and then a position *inside a decoded block* (a linear or SIMD scan of ≤ a few thousand values). The benefit is therefore small. Where it does show up is on **microcontrollers and flash**, where 2–5× faster lookups than binary search have been reported ([[ding-2023-learned-index-sensors]]).

## Key results
| Index | Mechanism | Reported result |
|---|---|---|
| FITing-tree (SIGMOD 2019) | Greedy "shrinking cone" segmentation with error bound; B+-tree over segment start keys; cost model picks ε from a latency or space budget | Comparable lookup speed to full indexes with orders-of-magnitude less storage ([arXiv 1801.10207](https://arxiv.org/abs/1801.10207)) |
| PGM-index (VLDB 2020) | Optimal piecewise linear approximation (O(n) streaming), applied recursively; provable bounds; compressed and dynamic variants | Same query time as a static B+-tree in ~83× less space; dynamic ~1140× less ([PVLDB 13(8)](https://arxiv.org/abs/1910.06169)) |
| RadixSpline / PGM on sensor devices (2023) | Learned index over append-only timestamps in SBITS (flash index for embedded sensors) | 2–5× faster queries than binary search and linear interpolation ([arXiv 2302.03085](https://arxiv.org/abs/2302.03085)) |

## Why the gain is small inside a block-based TSDB
- The block directory is already tiny. 1 year at 1 Hz in 64 KB blocks is ~500 entries per series. Binary search costs ~9 comparisons, all in L1 cache.
- **Interpolation search** on block start times (a degenerate one-segment learned model) is already O(log log n) on near-uniform timestamps.
- Within a block, values must be *decoded* anyway (delta-of-delta, Gorilla/ALP), so the positional lookup is dominated by decompression. FastLanes-style 1024-value vectors make a SIMD scan cheaper than any model.
- Unevenly spaced data (62% of IoT series, [[iot-data-characteristics]]) bends the CDF. PGM handles this with more segments, but the block directory needs no change.

## Where it is worth it
- **Point-heavy lookups over huge sorted keys**, such as a global sorted `(series_id, ts)` file with no block directory. This is closer to an LSM/SST index ([[lsm-tree]]).
- **Microcontroller or flash storage** with KB of RAM (SBITS-style), where a B-tree's nodes don't fit.
- **Compressing the timestamp column itself.** A PLA fit with ε residuals is a codec (cf. LeCo-style learned compression). This overlaps [[timestamp-compression]].

## Relevance to a lightweight TSDB
**Avoid as a primary index; adapt the idea.** Use a sorted array of block `t_first` values with **interpolation search** (the trivial learned model). It needs no new data structure, has the same asymptotics on regular data, and degrades gracefully. Revisit PGM only for a global multi-series sorted file or MCU targets.

## See also
[[zone-maps]] · [[aggregate-trees]] · [[timestamp-compression]] · [[ferragina-2020-pgm-index]] · [[galakatos-2019-fiting-tree]] · [[ding-2023-learned-index-sensors]] · [[query-and-indexing-landscape]]

## References
- PGM-index: https://pgm.di.unipi.it/ , https://arxiv.org/abs/1910.06169
- FITing-tree: https://arxiv.org/abs/1801.10207
- Ding, Carvalho, Lawrence (2023), learned indexes on embedded sensor devices: https://arxiv.org/abs/2302.03085
- Learned indexes vs LSM-trees under sortedness (DBTest 2024): https://cs-people.bu.edu/aneeshr/DBTest24-bliss.pdf
