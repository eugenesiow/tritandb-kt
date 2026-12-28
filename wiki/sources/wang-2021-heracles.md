---
title: "Wang, Xue, Shao 2021: Heracles: An Efficient Storage Model and Data Flushing for Performance Monitoring Timeseries"
type: source
tags: [storage-model, shared-timestamps, group-storage, flushing, epoch-reclamation, prometheus]
sources: [https://www.vldb.org/pvldb/vol14/p1080-wang.pdf, https://github.com/naivewong/heracles]
updated: 2026-12-28
---

# Wang, Xue, Shao (2021). *Heracles*. PVLDB 14(6): 1080–1092

**TL;DR.** Observes that per-series chunks (Prometheus, InfluxDB) duplicate timestamps for groups of series scraped together (e.g. ~500 metrics from one Linux host). It proposes a **group-based storage model**: one shared, compressed **timestamp column** plus multiple metric-value columns, packed into fixed-count "tuples" that align timestamps with values. It adds a **two-level, time-partitioned epoch-based memory manager** that flushes in-memory blocks gradually while unflushed and unreclaimed blocks keep serving queries. Built into Prometheus TSDB, it reports **+171% insertion throughput, −32% query latency, −30% space** on average. It also beats Prometheus variants with LevelDB (LSM) and Parquet back ends.

## Key claims
- Timestamp compression uses a scaling method beyond Gorilla's delta-of-delta. Values use fine-grained classification (choosing XOR base values via quantiles).
- Locating a timestamp in the shared column gives the offset into each value column directly, so queries run on compressed data ([[query-on-compressed-data]]).
- Every flush period has a version. Memory blocks carry it, so reclamation is lazy and queries never block on flush.
- Swapping Prometheus' on-disk store for LevelDB or Parquet did not improve insert throughput (the in-memory path dominates). Heracles did.

## Relevance to a lightweight TSDB
IoT devices are group emitters too ([[iot-data-characteristics]]). **Shared timestamp columns per device** are the single biggest structural saving available beyond codecs. TsFile "aligned series" and Monarch timestamp sharing are the same idea.

## See also
[[prometheus-tsdb]] · [[head-block-and-wal]] · [[monarch]] · [[zhao-2024-tsfile]] · [[kong-2027-promtcs]]

## References
- https://www.vldb.org/pvldb/vol14/p1080-wang.pdf
- Code: https://github.com/naivewong/heracles
