---
title: Apache Parquet (for time series)
type: concept
tags: [file-format, columnar, parquet, object-storage, interoperability]
sources: [https://parquet.apache.org/docs/file-format/configurations/, pace-2025-lance, zhao-2024-tsfile, https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/, https://arxiv.org/abs/2304.05028]
updated: 2026-12-28
---

# Parquet

**TL;DR.** The de facto open columnar file format. A file is a set of **row groups**. Each holds one **column chunk** per column, split into **pages** (the encode/compress unit), with a Thrift footer of schema and statistics and an optional **page index** (per-page min/max + offsets). It has become the cold and exchange format of time-series systems: [[influxdb-3]] (only format), [[greptimedb]] (SSTs), [[questdb]] (old partitions), and Mimir/Thanos-adjacent lakehouse exports. It is "good enough" for time series if you **sort by (series, time)**, use **small pages with the page index** for seeks, and accept that it is not designed for per-series append.

## Structure and knobs
| Element | Guidance | Source |
|---|---|---|
| Row group | Spec recommends **large: 512 MB–1 GB** (big sequential I/O, more write buffering). Parquet-mr default is 128 MB | [Parquet configs](https://parquet.apache.org/docs/file-format/configurations/), [[zhao-2024-tsfile]] |
| Page | "No single page size fits all". Small pages favour lookups, large favour compression | [Parquet configs](https://parquet.apache.org/docs/file-format/configurations/) |
| Random access | Defaults are ~60× slower than tuned. Best tested: **8 KiB pages**, page offset index, no dictionary for small scalars | [[pace-2025-lance]] |
| Encodings | PLAIN, dictionary/RLE, DELTA_BINARY_PACKED (good for timestamps), BYTE_STREAM_SPLIT (floats), then a general codec (Snappy/ZSTD/LZ4) | [Parquet encodings](https://parquet.apache.org/docs/file-format/data-pages/encodings/) |
| Stats | Row-group and page-level min/max/null counts are [[zone-maps]] for pruning | |

## Evidence for and against Parquet as a TS format
- **For:** InfluxData claims ~5× better compression than its own TSM on a large subset of cloud data (vendor, [FDAP post](https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/)). It also brings an ecosystem (DuckDB, Spark, Pandas, Polars, DataFusion) for free ([[duckdb]]).
- **Against:** TsFile authors show Parquet's index grows with page count, interleaving many sensors into one column hurts compression, and Parquet lacks a batch-per-series interface. Compaction must decode to keep device order ([[zhao-2024-tsfile]], authors' benchmark). Zeng et al. (VLDB 2023) find Parquet and ORC under-use modern hardware: low compute utilization from oversized chunks, and metadata is not organised for wide-schema random access ([arXiv 2304.05028](https://arxiv.org/abs/2304.05028)).
- **Float codecs:** Parquet lacks Gorilla/Chimp/ALP-class float codecs ([[gorilla-xor-compression]], [[alp-compression]]). BYTE_STREAM_SPLIT+ZSTD is the usual workaround.

## Relevance to a lightweight TSDB
- **Adopt** Parquet as the **export / cold-tier format**: one file per (time partition, maybe series group), rows sorted by (series_id, ts), timestamps DELTA_BINARY_PACKED, floats BYTE_STREAM_SPLIT + ZSTD, page index on, 8–64 KiB pages, row groups sized to the partition (a Pi can't buffer 512 MB).
- **Avoid** it as the hot write format. Per-point appends don't fit a footer-at-end, write-once format, and the encoders are heavy on a JVM/Pi. Write native blocks hot and convert at partition close (the [[questdb]] model).

## See also
[[columnar-file-formats]] · [[influxdb-3]] · [[greptimedb]] · [[object-storage-tiering]] · [[zhao-2024-tsfile]] · [[pace-2025-lance]] · [[storage-engine-landscape]]

## References
- Parquet configurations: https://parquet.apache.org/docs/file-format/configurations/
- Parquet encodings: https://parquet.apache.org/docs/file-format/data-pages/encodings/
- Zeng et al., An Empirical Evaluation of Columnar Storage Formats, PVLDB 17(2) 2023: https://arxiv.org/abs/2304.05028
- [[pace-2025-lance]], [[zhao-2024-tsfile]]
