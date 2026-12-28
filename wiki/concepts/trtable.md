---
title: TrTables (Tritan Tables)
type: concept
tags: [storage-engine, sstable, immutable, block-index, tritandb]
sources: [siow-2018-tritandb]
updated: 2026-12-28
---

# TrTables (Tritan Tables)

**TL;DR.** A TrTable is TritanDB's on-disk format: an **SSTable-inspired, append-only, immutable file per time series**. It holds compressed **time-partitioned blocks** (64 KB), keyed by each block's first timestamp, plus a **block index** that stores per-block aggregates (count, avg, min, max) and is kept in memory. Because per-series data arrives roughly in time order (after the [[quantum-reordering-buffer]]), every flush simply appends to that series' single file. There is **no compaction**, no level structure, and the write path has no read-modify-write. In the 2017 microbenchmarks this beat B+-tree, hash-tree and LSM variants on size, ingest, full scans and range queries.

## Structure ([[siow-2018-tritandb]], Fig. 5)
```
ingest → QRB (reorder window) → memtable (1 open block + index entry) → flush → TrTable file
                                                                           ├─ block data:  [ΔΔ/Rice timestamps + Gorilla values] × N
                                                                           └─ block index: (block_ts, offset, n, avg, max, min, count) × N
```
- **Key:** the block's starting timestamp. **Value:** the compressed TP block.
- **Memtable:** one per series. It holds the currently open compressed block and its index entry, so data is already compressed in memory. That amortises compression cost and keeps flushes short (`t_write`).
- **Block index:** loaded into memory. A range query does a **single seek** to the first relevant block. Aggregate queries answer whole blocks from the index and decode only the partial first and last blocks.

## Why it won (Section 4.3)
| Metric | TrTables vs others |
|---|---|
| DB size | Smallest. Contiguous append-only blocks give no space amplification, as with LSM after compaction. |
| Ingest | 8–16 s faster than LSM (no compaction), and up to 10× faster than B+-tree at small block sizes |
| Full scan | Fastest: a sequential read with no intermediate seeks |
| Range query | Fastest. Index guarantees at most one seek. LSM was worst (scans across levels), hash-tree second worst (random I/O). |

## Concurrency (Section 6.4)
- Immutable files mean that only the QRB and the memtable need locks.
- The QRB→memtable flush and the memtable→disk flush are `synchronized`. A query reads the block index, then pulls blocks from the QRB, memtable or TrTable as needed (Listing 6.2c).
- Writes don't stall as long as `t_q` (time to the next quantum expiry) is greater than `t_write` (time to flush the memtable to disk).

## Gaps (from the paper and our analysis)
- **No updates or deletes.** Retention needs whole-file or prefix truncation. Corrections and late data beyond the QRB window are **rejected**. Modern systems accept arbitrary out-of-order data ([[out-of-order-ingestion]]).
- **One file per series** means file-handle and inode explosion at high cardinality ([[high-cardinality]]). Prometheus, VictoriaMetrics and IoTDB group many series per file or block.
- **Size-based, not time-aligned, blocks.** Resampling by hour cannot be answered from the index (the paper admits a full scan in the worst case). Time-aligned partitions ([[time-partitioning]]) plus size-capped blocks inside them fix this.
- **Row-major blocks.** In the repo, all columns are interleaved in one bitstream, so a deep-history query on one column decodes all of them. A columnar layout inside each block (like Parquet row groups or TsFile chunks) fixes this.
- **No checksums or format versioning** are described.

## In this repo
- `CompressorFlatChunk.kt` writes `<file>` (concatenated blocks) and `<file>.idx`. The index has `columns`, then per block `(blockTimestamp:8B, size:4B, count:4B, avg[col]:8B…)`, ending with `Long.MAX` and `Int.MAX`. The field is *named* `aggrSum` but holds a running **mean**. **Min and max are not stored**, unlike the paper.
- `DecompressorFlatChunk.kt` reads the index and seeks into the blocks. `DecompressorTreeChunk.kt` is an alternative tree-based layout.
- See [[tritandb-code-map]].

## Relevance to a lightweight TSDB
**Adapt.** The core insight still holds and matches where industry ended up (Prometheus blocks, IoTDB TsFile, QuestDB partitions): *immutable, time-ordered, compressed blocks with a small in-memory sparse index holding aggregates*. Keep that, and change four things:
1. Group many series into a **time-partitioned file** (e.g. daily), not one file per series.
2. Use a **columnar layout within a block**, with per-column min/max/sum/count ([[zone-maps]]).
3. Add a **light compaction or merge** step for late data, instead of rejecting it.
4. Add checksums, a format version, and a [[write-ahead-log]].

## See also
[[quantum-reordering-buffer]] · [[block-size-tradeoffs]] · [[lsm-tree]] · [[head-block-and-wal]] · [[storage-engine-landscape]] · [[apache-iotdb]] · [[tritandb]]

## References
- [[siow-2018-tritandb]], Sections 4.3.4, 6.2 and 6.4
- Chang et al., *Bigtable*, OSDI 2006 (SSTables)
