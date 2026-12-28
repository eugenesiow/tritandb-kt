---
title: "Khelifati et al. (PVLDB 2023): TSM-Bench, benchmarking TSDBs for monitoring applications"
type: source
tags: [benchmarking, tsdb, monitoring, iot, data-generation]
sources: [https://www.vldb.org/pvldb/vol16/p3363-khelifati.pdf, https://github.com/eXascaleInfolab/TSM-Bench]
updated: 2026-12-28
---

# TSM-Bench (PVLDB 16(11), 2023)

**TL;DR.** Khelifati, Khayati, Dignös, Difallah and Cudré-Mauroux (Fribourg, Bolzano, NYU Abu Dhabi), pp. 3363–3376. It is an academic TSDB benchmark built from a **water-monitoring** use case: 5 basic queries (Q1 fetch, Q2 filter, Q3 aggregation, Q4 downsampling, Q5 upsampling with interpolation) plus 2 advanced analytical queries (Q6 correlation, Q7). It uses a **GAN + LSH data generator** that scales real seed series. It evaluates **7 systems**: ClickHouse 22.6, Druid 0.24, eXtremeDB 8.2, InfluxDB 1.7, MonetDB 11.43, QuestDB 6.2, TimescaleDB 2.6. It is the most rigorous recent independent TSDB comparison, but it covers servers only.

## Setup
Xeon E5-2620 v4 (32 cores), 128 GB RAM, **4 TB HDD**, Ubuntu 20.04, 10 GbE, one dedicated machine per system plus a separate client. Default configs, but the authors consulted vendor support when behaviour looked anomalous. Offline (bulk-loaded) and online (concurrent insert + query) workloads.

## Key findings
- **Bulk loading:** ClickHouse was fastest (~18M points/s on the first dataset, 11.9M on the multi-series one), then MonetDB (~7.5M). InfluxDB 1.7 had no bulk loader and took days on D-MULTI.
- **Partitioning:** weekly partitions were optimal for most systems. ClickHouse is insensitive to partition size thanks to its sparse index.
- **Online workloads:** B-tree systems (QuestDB) were best at low selectivity and low insertion rates. InfluxDB's LSM (TSM) gave the best query performance **under high insertion rates** because appends need no merging.
- **Per-system profile:** ClickHouse excels at large outputs, loading and many series. eXtremeDB is best at filtering, aggregation and windows. InfluxDB is best under fast inserts. TimescaleDB is competitive across the board. QuestDB is reliable except on window operations.
- **Data shape matters:** only ClickHouse and Druid exploit missing values; all systems benefit from repeated values.
- **Future work:** mixed workloads, multi-tenancy, **energy consumption** and cloud cost as metrics.

## Relevance to a lightweight TSDB
**Adopt** its query set (especially upsampling/interpolation and downsampling, which are common IoT needs) and its realistic generator for the benchmark plan ([[benchmarking-methodology]]). **Adapt** it to Pi hardware, and add resource and energy metrics, which TSM-Bench lists as future work. Its finding that append-without-merge wins under high insert rates supports an append-only head + immutable blocks design.

## See also
[[benchmarking-methodology]] · [[tsbs]] · [[mostafa-2022-scits]] · [[questdb]] · [[clickhouse]] · [[influxdb-3]] · [[retention-and-ttl]]

## References
- Paper: https://www.vldb.org/pvldb/vol16/p3363-khelifati.pdf
- Code: https://github.com/eXascaleInfolab/TSM-Bench
