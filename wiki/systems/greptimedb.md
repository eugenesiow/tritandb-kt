---
title: GreptimeDB (Mito engine)
type: system
tags: [storage-engine, lsm, parquet, object-storage, twcs, rust, fdap]
sources: [https://docs.greptime.com/contributor-guide/datanode/storage-engine/, https://greptime.com/blogs/2022-12-21-storage-engine-design, https://docs.greptime.com/user-guide/deployments-administration/performance-tuning/design-table/]
updated: 2026-12-28
---

# GreptimeDB

**TL;DR.** A Rust, cloud-native TSDB for metrics, logs and traces, built on the same Arrow/DataFusion stack as [[influxdb-3]]. Its storage engine, **Mito**, is an LSM: WAL (local or Kafka) → mutable/immutable memtables per region and time partition → immutable **Parquet SSTs** sorted by (primary key, time), plus sidecar index files, all through **OpenDAL** so the same engine targets local disk or S3/GCS/Azure. Compaction is **TWCS** (time-window compaction strategy). It is the clearest open-source template for "LSM whose SSTables *are* Parquet on object storage". Edge-specific deployment is covered in [[greptimedb-edge]].

## Mito ([contributor guide](https://docs.greptime.com/contributor-guide/datanode/storage-engine/))
| Stage | Detail |
|---|---|
| WAL | Behind a Log Store API: local disk or remote Kafka |
| Memtables | Rows routed by time index into time partitions. WAL append → mutable memtable → publish committed sequence → freeze → immutable → SST write → manifest edit |
| SST | Immutable Parquet sorted by (PK, time), so each series is contiguous. Internal columns `__primary_key`, `__sequence`, `__op_type` support merge/dedup/delete. Row groups carry min/max/null stats. `flat` format is the default for new tables (better for high-cardinality keys) |
| Manifest | Per-file time range, rows, row groups, indexes, PK range |
| Compaction | **TWCS** by default: merge SSTs within a time window. Combined with TTL to drop expired data |
| Indexes | Inverted, skipping, full-text, in an index file associated with each SST ([[inverted-index]]) |
| Pruning | Time range (files/memtables) → row-group min/max ([[zone-maps]]) → indexes |
| Append mode | `append_mode=true` skips dedup (faster, no DELETE), useful for logs and immutable sensor data ([table design](https://docs.greptime.com/user-guide/deployments-administration/performance-tuning/design-table/)) |

## Query interface
MySQL and PostgreSQL wire; HTTP `/v1/sql?format=greptimedb_v1|influxdb_v1|csv|arrow|table` (Arrow IPC stream with optional zstd/lz4); gRPC Arrow Flight `DoGet` for SQL results; Prometheus HTTP API for PromQL. See [[arrow-flight]], [[query-wire-formats]].

## Relevance to a lightweight TSDB
- **Adopt:** **TWCS** is the right compaction shape for time series: merge only within a time window, never across, so late data only reopens its own window. Also the `append_mode` (no-dedup) fast path, and an object-store abstraction behind one interface so local and S3 share a code path.
- **Adapt:** Parquet SSTs with sequence and op_type columns are heavier than needed for append-only sensor data. A native hot block format plus Parquet export is lighter.
- **Avoid:** a remote WAL (Kafka) in an edge build.

## See also
[[influxdb-3]] · [[greptimedb-edge]] · [[lsm-tree]] · [[parquet]] · [[object-storage-tiering]] · [[time-partitioning]] · [[storage-engine-landscape]]

## References
- Mito storage engine: https://docs.greptime.com/contributor-guide/datanode/storage-engine/
- 2022 storage engine design blog: https://greptime.com/blogs/2022-12-21-storage-engine-design
- Table design guide: https://docs.greptime.com/user-guide/deployments-administration/performance-tuning/design-table/
