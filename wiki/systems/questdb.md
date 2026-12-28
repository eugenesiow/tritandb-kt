---
title: QuestDB
type: system
tags: [storage-engine, column-per-file, append-only, mmap, out-of-order, wal, parquet, object-storage]
sources: [https://questdb.com/docs/architecture/storage-engine/, https://questdb.com/docs/concepts/out-of-order-data/, https://questdb.com/docs/concept/write-ahead-log/, https://questdb.com/blog/building-a-new-vector-based-storage-model/, https://questdb.io/blog/2021/05/10/questdb-release-6-0-tsbs-benchmark]
updated: 2026-12-28
---

# QuestDB

**TL;DR.** A Java/C++/Rust column store built around the simplest possible layout: **one append-only file per column per time partition** (two files for variable-length columns), accessed by mmap, with a designated timestamp that keeps rows time-sorted. Out-of-order data is sorted in memory and merged into partitions at commit time (the **O3** path). Since 6.x, **WAL tables** decouple ingest from apply. Newer releases store old partitions as **Parquet**, and Enterprise tiers them to **object storage**. It is a useful contrast to [[trtable]]: QuestDB is per-*table*-column and uncompressed hot, where TrTables are per-*series* and compressed hot.

## Layout ([storage engine docs](https://questdb.com/docs/architecture/storage-engine/))
| Tier | What |
|---|---|
| 1. WAL | Per table, *per connection* WAL files, so concurrent writers don't lock the table. A **sequencer** assigns txn numbers. A background ApplyWal job sorts and commits many txns as one block |
| 2. Native partitions | `PARTITION BY DAY/HOUR/...`. Inside, one file per fixed-width column, two per var-size column (data + offsets). Append model, mmapped. Native format is *uncompressed* (rely on FS compression, e.g. ZFS) |
| 3. Parquet / cold | Old partitions can be converted to Parquet (manual, `ALTER TABLE SET FORMAT`, or by age with Enterprise storage policies). Enterprise uploads Parquet partitions to S3/Azure/GCS/NFS and evicts them locally, keeping metadata and symbol indexes local so queries fetch only needed column chunks |

Symbol (dictionary) columns map strings to ints, with an optional index.

## Out-of-order (O3) ([OOO docs](https://questdb.com/docs/concepts/out-of-order-data/), [6.0 blog](https://questdb.io/blog/2021/05/10/questdb-release-6-0-tsbs-benchmark))
- Late rows are sorted into an in-memory staging area. At commit, each affected partition is processed as **prefix / merge / suffix**: only the overlapping slice is rewritten, the prefix is untouched, and the suffix is appended.
- **Partition splitting**: instead of rewriting a whole partition, it is split at the O3 point and only the tail is rewritten. Idle splits are **squashed** back in the background.
- **Merge-append** (WAL tables): affected pieces are appended to existing column files and untouched pieces stay. Fewer writes, more space until compaction.
- Memory: `cairo.o3.column.memory.size` default 8 MB, and the writer holds 2× that (16 MB) **per column** during O3 commits. The range is 128 KB–8 MB. This is the main RAM cost for wide tables.
- 2021-era benchmark (vendor, TSBS): 1.4M rows/s with O3 enabled. The team found glibc `memcpy` slow and inconsistent on AVX-512 for var-length merges and used Agner Fog's non-temporal `A_memcpy` instead.
- Larger WAL apply blocks mean fewer O3 merges. Smaller partitions mean less rewritten per O3 event.

## Durability modes
`nosync` (default: survives a process crash, not power loss), `adaptive` (fsync WAL per commit, table files at save points; may lose ≤50 ms group-commit window), `sync` (fsync table files each commit). See [[fsync-and-durability]].

## Query interface
PostgreSQL wire (extended protocol and binary encoding recommended; no COPY or SSL; drivers buffer whole results unless cursors are used), HTTP `/exec` JSON (row-wise `dataset`), `/exp` CSV or `fmt=parquet` export. See [[postgres-wire-protocol]], [[query-wire-formats]].

## Relevance to a lightweight TSDB
- **Adopt:** time partitions as directories (cheap retention, cheap Parquet conversion per partition); **convert cold partitions to Parquet** while keeping a fast native hot format; the **prefix/merge/suffix + split/squash** O3 algorithm, which bounds rewrite cost to the overlapping tail.
- **Adapt:** QuestDB's hot format is uncompressed and per-table. For many low-rate IoT series, per-series compressed blocks ([[trtable]]) use far less disk and SD-card write bandwidth.
- **Avoid:** O3 memory that scales with columns × 16 MB on a Pi. Avoid `nosync`-by-default semantics without being explicit about it.

## See also
[[out-of-order-ingestion]] · [[time-partitioning]] · [[parquet]] · [[object-storage-tiering]] · [[clickhouse]] · [[head-block-and-wal]] · [[storage-engine-landscape]] · [[mmap-pitfalls]]

## References
- Storage engine: https://questdb.com/docs/architecture/storage-engine/
- Out-of-order data: https://questdb.com/docs/concepts/out-of-order-data/
- WAL: https://questdb.com/docs/concept/write-ahead-log/
- 1.4M rows/s blog (6.0): https://questdb.io/blog/2021/05/10/questdb-release-6-0-tsbs-benchmark
- Vector-based storage model (2020): https://questdb.com/blog/building-a-new-vector-based-storage-model/
