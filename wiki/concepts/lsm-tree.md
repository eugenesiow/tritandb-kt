---
title: LSM-tree (and its time-series variants)
type: concept
tags: [storage-engine, lsm, compaction, write-amplification, sstable]
sources: [kang-2022-iotdb-separation, kong-2027-promtcs, https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/, https://victoriametrics.com/blog/vmstorage-retention-merging-deduplication/, https://docs.greptime.com/contributor-guide/datanode/storage-engine/]
updated: 2026-12-28
---

# LSM-tree for time series

**TL;DR.** A log-structured merge tree buffers writes in a memtable (behind a WAL), flushes sorted immutable runs (SSTables), and **compacts** runs in the background to bound read cost and reclaim space. Almost every TSDB of 2018–2026 is an LSM *in spirit*: TSM, IoTDB, TDengine, Mito, VictoriaMetrics/ClickHouse "parts", even Prometheus blocks. But time series break the generic LSM's assumptions. Keys (time) arrive nearly sorted, deletes are by time range, and data is immutable once late data settles. So the winning variants are **time-partitioned** LSMs that compact only *within* a time window, or that skip compaction for in-order data. TritanDB's [[trtable]] is the limit case: no compaction at all.

## Variants seen in TSDBs
| Variant | Systems | Compaction | Notes |
|---|---|---|---|
| Leveled, generic KV | InfluxDB ≤0.8 (LevelDB), OpenTSDB/HBase, Cassandra | Leveled/size-tiered | InfluxDB left LevelDB because of file handles per shard, slow tombstone deletes, and no hot backup ([TSM docs](https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/)) |
| TS-specific leveled | InfluxDB TSM (L1→L4), [[apache-iotdb]] | Levels per shard or partition | IoTDB splits sequence vs unsequence files ([[kang-2022-iotdb-separation]]) |
| Time-window (TWCS) | [[greptimedb]], Cassandra TWCS, [[tdengine]] file sets | Only within a window | Late data reopens only its window. TTL drops whole windows |
| Time-bucketed ×3 | [[prometheus-tsdb]] | 2h→6h→18h… + vertical for overlap | Measured 5.4× compaction WA in [[kong-2027-promtcs]] |
| MergeTree "parts" | [[clickhouse]], [[victoriametrics]] | Merge up to N similar-sized parts per partition | No WAL in VM. Inserts must be batched |
| Compaction-free | [[trtable]], [[akumuli]] NB+tree, PromTCS TreeSeries | None for in-order data | Needs a separate path for late data |

## Why compaction hurts on small devices
- **Write amplification** shortens SD/eMMC life ([[flash-and-sd-card-wear]]) and competes with ingest for I/O.
- **Space amplification**: merges need free space (VictoriaMetrics recommends ≥20% free; merges are skipped when space is short ([VM blog](https://victoriametrics.com/blog/vmstorage-retention-merging-deduplication/))).
- **Tail latency**: compaction stalls. PromTCS reports write stalls from compaction and lock contention ([[kong-2027-promtcs]]).
- For time series, the main job of compaction (sorting) is mostly done by arrival order. What remains is merging late data and coalescing small flushes from slow series.

## Relevance to a lightweight TSDB
- **Adopt:** memtable + WAL + immutable sorted files + manifest. This lifecycle is universal ([[head-block-and-wal]]).
- **Adapt:** compact **only (a) late-data overlays and (b) small-flush fragments**, and only within a time partition (TWCS). Make in-order data write-once.
- **Avoid:** leveled compaction across time. A generic KV LSM (RocksDB/LevelDB) as the series store pays for ordering it doesn't need.

## See also
[[trtable]] · [[time-partitioning]] · [[out-of-order-ingestion]] · [[head-block-and-wal]] · [[storage-engine-landscape]] · [[write-ahead-log]]

## References
- [[kang-2022-iotdb-separation]], [[kong-2027-promtcs]]
- InfluxDB TSM docs: https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/
- VictoriaMetrics merging: https://victoriametrics.com/blog/vmstorage-retention-merging-deduplication/
- GreptimeDB Mito (TWCS): https://docs.greptime.com/contributor-guide/datanode/storage-engine/
