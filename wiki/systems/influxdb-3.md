---
title: InfluxDB (TSM → IOx → InfluxDB 3)
type: system
tags: [storage-engine, lsm, tsm, parquet, arrow, datafusion, object-storage, fdap]
sources: [https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/, https://www.influxdata.com/blog/influxdb-3-0-system-architecture/, https://docs.influxdata.com/influxdb3/core/reference/internals/durability/, https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/, https://www.influxdata.com/blog/influxdb-3-oss-ga]
updated: 2026-12-28
---

# InfluxDB: from TSM to InfluxDB 3 (FDAP)

**TL;DR.** InfluxDB went through three storage engines. LevelDB (an LSM) ran out of file handles and deletes were slow. BoltDB (an mmap B+tree) hit IOPS spikes after a few GB. The custom **TSM** engine (2015–2023) was a time-series LSM with a WAL, an in-memory cache, and immutable mmapped TSM files with per-type encodings. **InfluxDB 3** (IOx, Rust) threw TSM away for the **FDAP** stack: Arrow in memory, Parquet files on **object storage**, DataFusion for SQL, Flight for transport. This is the strongest industry signal that a *generic* columnar format plus object storage is good enough for time series, and the main counter-design to per-series files like [[trtable]].

## Generation 1–2: TSM ([v1 docs](https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/))
| Component | Detail |
|---|---|
| WAL | `_000001.wal` segments ≤10 MB, Snappy-compressed, fsync before ack. Batch 5k–10k points recommended |
| Cache | Uncompressed in-memory copy of the WAL, keyed by measurement+tagset+field. Snapshot at `cache-snapshot-memory-size`. Writes rejected at `cache-max-memory-size` |
| TSM file | header(5B) · blocks (CRC32 + data) · index (key, type, count, minT, maxT, offset, size; sorted by key then time) · footer(8B). Read-only, mmapped |
| Shards | One shard per time range (7 days for infinite retention), so retention = drop shard ([[time-partitioning]]) |
| Encodings | Timestamps: delta, divide by common divisor, then RLE or simple8b. Floats: Gorilla XOR ([[gorilla-xor-compression]]). Ints: ZigZag + simple8b/RLE. Bools: 1 bit. Strings: Snappy |
| Compaction | Snapshot → L1 → L2 → L3 → L4 (full). Index optimisation makes each series' blocks contiguous |
| Series index | In-memory (`inmem`) at first, then **TSI** on disk, because cardinality blew up RAM |

Lessons InfluxData documented: the LSM had no hot backups, tombstone deletes were costly, and per-shard LevelDB instances exhausted file handles. BoltDB was fine until "a few GB", then write IOPS spiked. TSM was claimed to give **up to 45× disk reduction** versus the B+tree setup (vendor claim).

## Generation 3: InfluxDB 3 / IOx
**Distributed (Cloud Dedicated/Clustered)** ([architecture blog](https://www.influxdata.com/blog/influxdb-3-0-system-architecture/)):
- An ingest router shards writes to **ingesters**. Each has a local WAL (e.g. EBS). Data is **partitioned by day** on the time column.
- Ingesters dedup with a multi-column sort-merge and persist **sorted Parquet**. Sorting low-cardinality columns first makes files "often 10–100× smaller than raw" (vendor).
- Many small files get merged by **compactors** into larger non-overlapping files. Sources are soft-deleted in the catalog so running queries are not disturbed.
- The **catalog** is Postgres-compatible (RDS in AWS). Queriers cache file parts, fetch unpersisted data straight from ingesters, and dedup only overlapping files.

**InfluxDB 3 Core / Enterprise (single binary, GA 2025)** ([durability docs](https://docs.influxdata.com/influxdb3/core/reference/internals/durability/), [GA blog](https://www.influxdata.com/blog/influxdb-3-oss-ga)):
- The write buffer is flushed to a **WAL file on the object store every 1 s** by default. The ack waits for that flush.
- The queryable buffer holds up to 900 WAL files (≈15 min). Every **10 min** the oldest data is persisted to Parquet and the newest ~5 min stays in RAM. Recently persisted Parquet is cached in memory.
- Diskless: the object store can be the only persistence. Local disk without an object store is also supported.
- Core is "designed for recent data (72 hours)". The **compactor is Enterprise-only**, so Core does not merge historical files (vendor positioning). Default limits: Core 5 DBs / 2,000 tables.
- Extras: Last Value Cache and Distinct Value Cache ("<10 ms", vendor), and an embedded Python processing engine.

## Why FDAP ([Andrew Lamb/Paul Dix FDAP post](https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/))
- Arrow: no custom memory layout, zero-copy hand-off to Parquet, Python and Flight.
- Parquet: claimed **~5× better compression** than TSM on "a large subset" of cloud data (vendor, internal test). Ecosystem readers: DuckDB, Spark, Pandas, Snowflake.
- DataFusion: InfluxQL frontend, dedup, gap-fill and compaction built on its extension points, so a small team avoids writing a query engine.

## Query interface
Primary: **Arrow Flight / Flight SQL** over gRPC, chosen so that InfluxData needs no client-driver team; Grafana's InfluxDB data source uses it for SQL. HTTP `/api/v3/query_sql` and `query_influxql` with `format=json|jsonl|csv|pretty|parquet` (jsonl recommended for streaming). v1 `/query` InfluxQL JSON/CSV with `chunked=true`. See [[arrow-flight]], [[query-wire-formats]].

## Relevance to a lightweight TSDB
- **Adopt:** Parquet (or another open columnar format) as the *cold/exchange* format, written per time partition and sorted by (series key, time). Day-partitioned files on object storage. A soft-delete catalog for safe compaction. A 1 s group-commit WAL as the durability/latency trade-off.
- **Adapt:** IOx's many-small-files-then-compact pattern needs a compactor. For a Pi, write bigger files less often from a larger in-memory buffer, or keep a native format hot and convert cold partitions (the [[questdb]] approach).
- **Avoid:** a Postgres catalog and a DataFusion-sized binary on a Pi. Rust + DataFusion builds are tens of MB, and the RAM floor is well above TritanDB's JVM footprint (see [[implementation-language-choice]]). Also avoid TSM's lesson: series cardinality in an in-memory index kills small machines ([[high-cardinality]]).

## See also
[[parquet]] · [[columnar-file-formats]] · [[object-storage-tiering]] · [[lsm-tree]] · [[greptimedb]] · [[questdb]] · [[storage-engine-landscape]] · [[gorilla-xor-compression]] · [[timestamp-compression]]

## References
- TSM storage engine (v1 docs): https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/
- InfluxDB 3.0 system architecture: https://www.influxdata.com/blog/influxdb-3-0-system-architecture/
- InfluxDB 3 Core durability internals: https://docs.influxdata.com/influxdb3/core/reference/internals/durability/
- FDAP architecture: https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/
- InfluxDB 3 Core & Enterprise GA: https://www.influxdata.com/blog/influxdb-3-oss-ga
