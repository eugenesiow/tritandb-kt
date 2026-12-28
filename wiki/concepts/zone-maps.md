---
title: Zone maps, block statistics and small materialized aggregates
type: concept
tags: [indexing, time-index, zone-maps, sma, aggregates, pruning]
sources: [moerkotte-1998-sma, siow-2018-tritandb, https://parquet.apache.org/docs/file-format/pageindex/, https://clickhouse.com/docs/optimize/skipping-indexes]
updated: 2026-12-28
---

# Zone maps, block statistics and small materialized aggregates

**TL;DR.** A **zone map** stores, for each block of rows, cheap summary values: min and max for pruning, and sometimes count, sum and other aggregates for answering queries. **Small Materialized Aggregates** ([[moerkotte-1998-sma]]) are the 1998 origin. The paper computes many aggregates per small bucket of tuples, materialises them in a separate file, and uses them both to skip buckets and to **answer aggregates without reading the bucket**. TritanDB's in-memory **block index** (timestamp, offset, avg/min/max/count per 64 KB block) is exactly an SMA. It made aggregation range queries 3.3× and 1.2× faster than Akumuli ([[siow-2018-tritandb]]). Every serious TSDB and columnar format has converged on this idea. For a lightweight TSDB it is **the single most valuable index**: tiny (tens of bytes per block), append-only, and it turns `AVG/MIN/MAX/COUNT over [t1,t2]` into "fold the summaries of fully covered blocks, then decode at most two edge blocks".

## Where the idea appears
| System | Granularity | Stats | Used for |
|---|---|---|---|
| SMA (Moerkotte 1998) | Bucket (≈ disk page group) | Arbitrary aggregates (min, max, sum, count) | Skip buckets and answer aggregates (~100× on TPC-D Q1, per a third-party summary) |
| TritanDB block index | Each 64 KB compressed block per series | ts, offset, avg, min, max, count | Range plus aggregation ([[siow-2018-tritandb]]) |
| Prometheus index | Each chunk (~120 samples) | mint, maxt only | Time pruning ([[inverted-index]]) |
| Parquet | Row group plus **page index** (ColumnIndex/OffsetIndex) | min, max, null count | Skip row groups and pages ([Parquet page index](https://parquet.apache.org/docs/file-format/pageindex/)) |
| ClickHouse | Granule (8192 rows) minmax skip index; primary index is sparse on sort key | min, max | Skip granules. Effective only if correlated with ORDER BY ([CH docs](https://clickhouse.com/docs/optimize/skipping-indexes)) |
| BTrDB | Every internal tree node | min, mean, max, count | Multi-resolution aggregates ([[aggregate-trees]]) |
| Apache IoTDB TsFile | Chunk and page | count, first, last, min, max, sum | M4, aggregates from metadata ([[m4-aggregation]], [[rui-2024-m4-lsm]]) |
| DuckDB, Snowflake, Redshift | Row group, micro-partition | min, max | Pruning |

## What to store per block (recommended set)
Choose **mergeable** statistics: two adjacent blocks' summaries combine into the summary of their union in O(1).

| Field | Bytes | Answers | Notes |
|---|---|---|---|
| `t_first`, `t_last` | 16 | time pruning, LATEST | Needed even for unevenly spaced data |
| `count` | 4 | COUNT, AVG | |
| `sum` (f64, or Kahan pair) | 8–16 | SUM, AVG | Store **sum, not avg** (TritanDB stored avg, which is mergeable only with count) |
| `min`, `max` (+ their timestamps) | 16–32 | MIN/MAX, pruning `WHERE v > x`, **M4** top/bottom points | Timestamps of extrema make M4 exact without decode |
| `v_first`, `v_last` | 16 | FIRST/LAST, LOCF, counter `rate()` (with reset count), M4 first/last | Missing from TritanDB |
| `integral` (∫ v dt, LOCF and/or linear) | 8 | Time-weighted average, Eckner-style SMA | See [[time-weighted-aggregation]] |
| `sum_sq` (optional) | 8 | STDDEV/VAR | |
| sketch (optional) | 100s B–KB | quantiles, distinct | Per block or per rollup level ([[sketches]]) |

Per field this is about 100 bytes. A 64 KB block of 8 fields gets about 1 KB of stats, roughly 1.5% overhead. In BTrDB internal nodes the overhead is <0.3% for K=64 ([[andersen-2016-btrdb]]).

## Fixing TritanDB's alignment problem
TritanDB blocks are cut by **byte size**, so block boundaries don't align with hours or days. `GROUP BY hours(?time)` must then decode most blocks ([[siow-2018-tritandb]], §8.1). Three fixes:
1. **Cut blocks on time boundaries as well** (e.g. never span a UTC hour). Each block then lies in one bucket.
2. **Two-level stats**: block summaries plus a coarser fixed-interval rollup tier ([[downsampling-and-rollups]]).
3. A **segment tree / aggregate tree** over block summaries for arbitrary windows ([[aggregate-trees]]).

## Relevance to a lightweight TSDB
**Adopt (core).** Keep a per-block, per-field mergeable summary in the block header *and* in a compact per-series index array, mmapped or in RAM. It costs tens of bytes per block and answers most dashboard queries without decompression. It is also the zone map for value-predicate pruning. Make block cuts time-aligned. Keep TritanDB's "fold the middle, decode the edges" algorithm.

## See also
[[aggregate-trees]] · [[downsampling-and-rollups]] · [[m4-aggregation]] · [[sketches]] · [[time-weighted-aggregation]] · [[block-size-tradeoffs]] · [[query-on-compressed-data]] · [[moerkotte-1998-sma]] · [[parquet]] · [[clickhouse]] · [[query-and-indexing-landscape]]

## References
- Moerkotte, *Small Materialized Aggregates*, VLDB 1998: https://www.vldb.org/conf/1998/p476.pdf
- Parquet page index: https://parquet.apache.org/docs/file-format/pageindex/
- ClickHouse skip indexes: https://clickhouse.com/docs/optimize/skipping-indexes
- TritanDB §4.3.4, §7.3, Fig. 17: [[siow-2018-tritandb]]
