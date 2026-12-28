---
title: ClickHouse MergeTree (for time series)
type: system
tags: [storage-engine, mergetree, lsm, sparse-index, granules, columnar, object-storage, tiering]
sources: [https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes, https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree]
updated: 2026-12-28
---

# ClickHouse MergeTree

**TL;DR.** ClickHouse's MergeTree is the general-purpose OLAP engine whose part/merge design many newer TSDBs resemble (e.g. [[victoriametrics]] parts). Each insert creates an immutable, sorted **part**: a directory with one compressed `.bin` file per column. Rows are grouped into **granules of 8,192 rows**, indexed by a **sparse primary index** (one key per granule) that sits entirely in RAM, and located via per-column **mark files**. Background merges combine parts (LSM-like). `TTL ... TO VOLUME` tiers aged parts to S3. For time series, `ORDER BY (series_key, time)` makes MergeTree a very strong engine. It wants batched inserts and has no special OOO path, because it simply doesn't care about order at insert.

## On-disk ([sparse index guide](https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes))
```
part all_1_9_2/  primary.idx (first key of each granule, uncompressed, fully in RAM)
                 <col>.bin (compressed blocks; one block may hold several granules)
                 <col>.mrk2 (per granule: block_offset, granule_offset, rows)
                 [skp_idx_*.idx minmax/set/bloom skipping indexes]
```
- Example from the docs: 8.87M rows → 1,083 granules → 96.93 KiB primary index. Lookup = binary search (19 steps), then marks → decompress only the selected granules.
- Wide vs compact parts: below `min_bytes_for_wide_part` / `min_rows_for_wide_part` a part stores all columns in one file (helps small frequent inserts).
- Column order matters for compression: reordering key columns by ascending cardinality shrank `UserID.bin` from 11.24 MiB to 877 KiB in the docs' example.

## Time-series knobs ([MergeTree reference](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree))
- `PARTITION BY toYYYYMM(ts)` is the usual choice, and "never use too granular partitioning". Partitions are for data management, not speed.
- `TTL ts + INTERVAL 1 WEEK TO VOLUME 'cold'` moves whole parts (only when *all* rows qualify) to a cold volume, e.g. an `s3` disk in a storage policy. `move_factor` defaults to 0.1. TTL is evaluated during merges.
- Codecs per column: `Delta`, `DoubleDelta`, `Gorilla`, `T64`, then LZ4/ZSTD ([codec docs](https://clickhouse.com/docs/sql-reference/statements/create/table#column_compression_codec); see [[gorilla-xor-compression]], [[timestamp-compression]]).
- `minmax` skipping indexes per N granules are [[zone-maps]].

## Query interface
Native TCP protocol (columnar blocks, LZ4/ZSTD; the Grafana plugin's default transport) and an HTTP interface with 70+ output formats (default TabSeparated; Native, RowBinary, ArrowStream, Parquet, JSONEachRow), `Accept-Encoding` gzip/zstd/lz4. Caveat: HTTP queries don't stop on client disconnect. See [[query-wire-formats]].

## Relevance to a lightweight TSDB
- **Adopt:** the **sparse index + marks** idea: one in-RAM entry per ~8K rows (or per 64 KB block, like the TrTable block index) instead of per row. Per-column files in immutable part directories. TTL-driven moves of whole parts to a cold disk or object store.
- **Adapt:** granule = 8,192 rows is close to VictoriaMetrics' 8K-sample block and an order of magnitude above Prometheus' 120-sample chunk. For IoT on a Pi, size blocks by *bytes* (`index_granularity_bytes` exists for this reason).
- **Avoid:** tiny inserts. Each insert is a part, so ClickHouse needs a client-side or async-insert buffer. A lightweight TSDB should own that buffer (memtable/head) so single-point writes are cheap.

## See also
[[victoriametrics]] · [[lsm-tree]] · [[zone-maps]] · [[time-partitioning]] · [[object-storage-tiering]] · [[columnar-file-formats]] · [[storage-engine-landscape]] · [[block-size-tradeoffs]]

## References
- Sparse primary indexes guide: https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes
- MergeTree engine reference: https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree
- Column compression codecs: https://clickhouse.com/docs/sql-reference/statements/create/table#column_compression_codec
