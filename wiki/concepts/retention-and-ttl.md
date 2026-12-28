---
title: Retention, TTL and downsampling
type: concept
tags: [retention, ttl, downsampling, operations, storage, edge]
sources: [https://prometheus.io/docs/prometheus/latest/storage/, https://dev.to/anthonycvn/the-minio-alternative-for-time-series-based-data-5a1e, https://www.edgexfoundry.org/software/releases/]
updated: 2026-12-28
---

# Retention and TTL

**TL;DR.** Time-series data loses value with age, and edge disks are small, so every TSDB needs automatic expiry. The cheap, flash-friendly way is **time-partitioned immutable blocks deleted whole** once the block's max timestamp is past the retention horizon: no tombstones, no rewrite compaction. An edge device additionally needs **size-based (quota/FIFO) retention**, because a full disk is a more urgent failure than an old point. Downsampling (rollups) extends the useful history in the same space.

## Approaches
| Approach | Mechanism | Cost | Examples |
|---|---|---|---|
| **Drop whole time partitions** | Delete block/partition files older than T | O(1), no write amplification | Prometheus `--storage.tsdb.retention.time` (default 15d) and `.size`, which delete whole blocks ([docs](https://prometheus.io/docs/prometheus/latest/storage/)); TimescaleDB `drop_chunks`; QuestDB partition drop |
| **Size quota / FIFO** | Delete oldest blocks when usage > quota | O(1) | ReductStore FIFO bucket quotas ([[reductstore]]); Prometheus retention.size |
| **Per-row TTL in LSM** | Compaction filter drops expired rows | Needs rewrite compaction → write amplification | ClickHouse TTL, Cassandra TTL, RocksDB compaction filter |
| **Count-based** | Keep last N readings | Requires per-series trimming | EdgeX Core Data "maximal number of readings" purge ([EdgeX releases](https://www.edgexfoundry.org/software/releases/)) |
| **Downsample then drop** | Continuous aggregate (e.g. 1 min min/max/avg/count/last) kept longer than raw | CPU at seal time | InfluxDB tasks, TimescaleDB continuous aggregates, VictoriaMetrics Enterprise downsampling |

## Design guidance
- **Partition blocks by time first** (e.g. 2 h head blocks → daily → weekly; TSM-Bench found weekly partitions optimal for its workloads in most systems; see [[khelifati-2023-tsm-bench]]). Retention then means deleting directories.
- **Per-series TTL** (different sensors, different horizons): group series with equal TTL into separate "retention classes" so each block has a single horizon, and avoid per-row rewrites.
- **Retention must respect sync** ([[edge-cloud-sync]]): don't delete unshipped blocks unless an emergency disk watermark is hit; count dropped bytes.
- **Rollups at seal time** are nearly free (the block is already in memory/cache). Store min/max/sum/count/first/last per (series, window). These also double as block-level statistics for query pruning.
- **Deletes and GDPR-style erasure**: support series-level deletion via tombstones applied at next block rewrite, but keep it off the hot path.

## Relevance to a lightweight TSDB
**Adopt** time + size retention with whole-block deletion and seal-time rollups. **Avoid** per-row TTL via compaction on flash ([[flash-and-sd-card-wear]]). TritanDB's per-series immutable files ([[trtable]]) need a time-partitioned layout to make retention O(1).

## See also
[[flash-and-sd-card-wear]] · [[edge-cloud-sync]] · [[block-size-tradeoffs]] · [[tsdb-operations]] · [[prometheus-tsdb]] · [[reductstore]]

## References
- Prometheus storage (retention flags, block deletion): https://prometheus.io/docs/prometheus/latest/storage/
- ReductStore FIFO quota (vendor article): https://dev.to/anthonycvn/the-minio-alternative-for-time-series-based-data-5a1e
- EdgeX releases (Napa retention purge): https://www.edgexfoundry.org/software/releases/
- [[khelifati-2023-tsm-bench]]
