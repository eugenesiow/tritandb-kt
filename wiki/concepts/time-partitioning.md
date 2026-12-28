---
title: Time partitioning and block sizing
type: concept
tags: [storage-engine, partitioning, retention, block-size, layout]
sources: [https://prometheus.io/docs/prometheus/latest/storage/, https://www.tigerdata.com/docs/learn/hypertables/sizing-hypertable-chunks, https://druid.apache.org/docs/latest/design/segments/, https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree, pelkonen-2015-gorilla]
updated: 2026-12-28
---

# Time partitioning

**TL;DR.** Every TSDB partitions data by time at two scales. **Coarse partitions** (hours to months: directories, shards, chunks, file sets) make retention a file delete, bound compaction scope, and are the unit of tiering to object storage. **Fine blocks** (~120 samples to 8K rows, 1–64 KB compressed) are the unit of compression and decode, and get one entry in a sparse index. TritanDB's 64 KB time-partitioned blocks are the fine level. A lightweight TSDB also needs the coarse level, which TrTables (one ever-growing file per series) lack.

## Coarse partitions (retention / tiering unit)
| System | Unit | Default span | Source |
|---|---|---|---|
| [[prometheus-tsdb]] | Block dir | 2 h, compacted ×3 up to min(31 d, 10% retention) | [docs](https://prometheus.io/docs/prometheus/latest/storage/) |
| [[influxdb-3]] | Parquet partition | 1 day | [arch blog](https://www.influxdata.com/blog/influxdb-3-0-system-architecture/) |
| InfluxDB TSM | Shard | 7 d (infinite RP) | [TSM docs](https://docs.influxdata.com/influxdb/v1/concepts/storage_engine/) |
| [[timescaledb]] | Chunk | 7 d. Size so active chunk indexes ≤25% RAM | [sizing](https://www.tigerdata.com/docs/learn/hypertables/sizing-hypertable-chunks) |
| [[victoriametrics]] | Partition dir | 1 month | [docs](https://docs.victoriametrics.com/victoriametrics/single-server-victoriametrics/) |
| [[clickhouse]] | Partition | Monthly usual. "Never too granular" | [MergeTree](https://clickhouse.com/docs/engines/table-engines/mergetree-family/mergetree) |
| [[questdb]] | Partition dir | DAY for ILP tables (HOUR…YEAR) | [WAL docs](https://questdb.com/docs/concept/write-ahead-log/) |
| [[tdengine]] | File set | Configurable duration | [internals](https://docs.tdengine.com/internals/storage/) |
| Apache Druid | Segment | `segmentGranularity`. Target 300–700 MB, ~5M rows | [segments](https://druid.apache.org/docs/latest/design/segments/) |

## Fine blocks (compression / index unit)
| System | Block | Source |
|---|---|---|
| Prometheus | ≤120 samples per chunk (≈30 min at 15 s) | [Vernekar](https://ganeshvernekar.com/blog/prometheus-tsdb-the-head-block/) |
| Gorilla | 2 h block per series. Gains flatten beyond 2 h. 64 KB slabs on disk | [[pelkonen-2015-gorilla]] |
| VictoriaMetrics | ≤8,192 samples of one series | [VM blog](https://victoriametrics.com/blog/vmstorage-retention-merging-deduplication/) |
| ClickHouse | Granule 8,192 rows (bounded by `index_granularity_bytes`) | [guide](https://clickhouse.com/docs/guides/best-practices/sparse-primary-indexes) |
| TimescaleDB | 1,000 rows per segment batch | [compression](https://docs.timescale.com/use-timescale/latest/compression/about-compression) |
| InfluxDB TSM | `aggressive-points-per-block` = 10,000 during aggressive compaction (normal default not documented on the config page) | [config docs](https://docs.influxdata.com/influxdb/v1/administration/config/) |
| Akumuli | Leaf ≈1,000 points | [NB+tree](https://akumuli.org/akumuli/2017/04/29/nbplustree/) |
| BTrDB | Leaf ≤1,024 points (16 KB raw) | [[andersen-2016-btrdb]] |
| TritanDB | 64 KB compressed | [[siow-2018-tritandb]] |
| PromTCS | 4 KB slab of 256 B items | [[kong-2027-promtcs]] |
| Lance mini-block | 4–8 KiB | [[pace-2025-lance]] |

Convergence: **~1,000–8,000 values or ~4–64 KB per block**. Smaller blocks give faster point and range access and finer pruning. Larger blocks give better compression and a smaller index. See [[block-size-tradeoffs]].

## Relevance to a lightweight TSDB
- **Adopt:** two-level partitioning. Coarse = **one directory per day (configurable)** containing all series' data for that day. Fine = per-series compressed blocks with a cap in bytes (e.g. 16–64 KB) *and* in time (e.g. close a block after N hours so slow series don't hold open blocks forever).
- Retention = `rm -r` of a day dir ([[retention-and-ttl]]). Tiering = upload a closed day dir ([[object-storage-tiering]]). OOO fold = rewrite within one day dir ([[out-of-order-ingestion]]).
- **Avoid:** a single file per series forever (TrTables). Retention then needs file truncation from the front, and per-file overhead grows with series count ([[high-cardinality]]).

## See also
[[block-size-tradeoffs]] · [[trtable]] · [[lsm-tree]] · [[retention-and-ttl]] · [[object-storage-tiering]] · [[storage-engine-landscape]]

## References
Inline URLs above, plus [[pelkonen-2015-gorilla]], [[andersen-2016-btrdb]], [[siow-2018-tritandb]], [[kong-2027-promtcs]], [[pace-2025-lance]].
