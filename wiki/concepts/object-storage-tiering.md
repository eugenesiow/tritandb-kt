---
title: Tiering to object storage
type: concept
tags: [object-storage, s3, tiering, cloud, retention, caching]
sources: [https://docs.influxdata.com/influxdb3/core/reference/internals/durability/, https://questdb.com/docs/architecture/storage-engine/, https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree, https://docs.greptime.com/contributor-guide/datanode/storage-engine/, https://grafana.com/docs/mimir/latest/references/architecture/binary-index-header/, https://grafana.com/blog/2023/07/17/improving-query-performance-in-grafana-mimir-why-we-dropped-mmap-from-the-store-gateway]
updated: 2026-12-28
---

# Tiering to object storage

**TL;DR.** Since ~2020 the cloud TSDB default has been: **hot data local (RAM/SSD), immutable time partitions in S3-compatible object storage**, plus a small local cache of indexes and recent files. Immutable, time-partitioned files make this easy. A closed partition is uploaded once and never modified, and retention is a lifecycle delete. Designs range from "object store is the *only* persistence" (InfluxDB 3 diskless, WAL included) to "move cold parts by TTL" (ClickHouse) to "upload old partitions as Parquet, keep local metadata" (QuestDB Enterprise). For a Pi-to-cloud TSDB, tiering is also the **edge → cloud sync path** ([[edge-cloud-sync]]).

## Patterns
| Pattern | Systems | How |
|---|---|---|
| Object store as primary, WAL included | [[influxdb-3]] Core/Enterprise | WAL file flushed to the object store every 1 s. Parquet every 10 min. Recent Parquet cached in RAM ([durability](https://docs.influxdata.com/influxdb3/core/reference/internals/durability/)) |
| Object store for SSTs, local WAL | [[greptimedb]] (OpenDAL), InfluxDB 3 distributed (ingester WAL on EBS) | LSM flush writes Parquet directly to S3. Manifest/catalog tracks files ([Mito](https://docs.greptime.com/contributor-guide/datanode/storage-engine/)) |
| Upload completed blocks | Thanos, Cortex, Mimir over [[prometheus-tsdb]] blocks | 2 h blocks shipped to the bucket. **Store-gateways** keep an *index-header* (symbols + postings offsets) on local disk and load parts lazily ([Mimir index-header](https://grafana.com/docs/mimir/latest/references/architecture/binary-index-header/)) |
| TTL moves of whole parts | [[clickhouse]] | `TTL ts + INTERVAL 1 WEEK TO VOLUME 'cold'` → `s3` disk in a storage policy ([MergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree)) |
| Convert then upload | [[questdb]] Enterprise | Old partitions → Parquet → S3/Azure/GCS/NFS. Local metadata + symbol indexes kept. Each partition version gets its own object key ([storage engine](https://questdb.com/docs/architecture/storage-engine/)) |
| Long-term repository behind RAM | [[monarch]], [[gorilla-beringei]] | Logs rewritten into a long-term store ([[adams-2020-monarch]]) |
| File sync edge→cloud | [[apache-iotdb]] TsFile | Closed TsFiles synced device → edge → cloud without re-encoding ([[zhao-2024-tsfile]]) |

## Lessons
- **Immutability + time partitions** are prerequisites. Mutable files can't be tiered cheaply.
- **Keep the index local.** Mimir found that fully mmapping index-headers for many blocks caused trouble and **dropped mmap** in the store-gateway, loading only a subset into memory ([Grafana blog](https://grafana.com/blog/2023/07/17/improving-query-performance-in-grafana-mimir-why-we-dropped-mmap-from-the-store-gateway); see [[mmap-pitfalls]]). Thanos loads only 1/32 of postings offsets.
- **Few, larger objects.** S3 charges per request and first-byte latency is ~tens of ms, so many small files (IOx's ingest pattern) need compaction. A lightweight design should upload *closed day partitions*, not every flush.
- **Range GETs** on footer-indexed files (Parquet page index, TrTable block index at known offset) let queries fetch only needed blocks.
- **Catalog atomicity**: soft-delete then GC (InfluxDB 3), or a versioned object key per partition (QuestDB), keeps readers safe during compaction.

## Relevance to a lightweight TSDB
- **Adopt:** partition close → (optional Parquet conversion) → upload → keep a local copy of the partition's block index and series index → evict data. Use the same code path for "Pi pushes to cloud" and "server tiers to S3".
- **Adapt:** on the edge the "object store" may be a USB disk, NAS, or an HTTP sink. Keep the interface tiny (put/get-range/list/delete).
- **Avoid:** InfluxDB-3-style per-second WAL PUTs from a Pi over cellular. Use a local WAL and upload whole partitions.

## See also
[[time-partitioning]] · [[parquet]] · [[edge-cloud-sync]] · [[retention-and-ttl]] · [[influxdb-3]] · [[storage-engine-landscape]] · [[litestream]]

## References
Inline URLs above, plus [[adams-2020-monarch]] and [[zhao-2024-tsfile]].
