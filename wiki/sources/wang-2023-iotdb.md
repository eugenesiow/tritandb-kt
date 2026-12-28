---
title: "Wang et al. 2023: Apache IoTDB: A Time Series Database for IoT Applications"
type: source
tags: [iotdb, lsm, out-of-order, tsfile, edge-cloud, iot]
sources: [https://sxsong.github.io/doc/23sigmod-iotdb.pdf]
updated: 2026-12-28
---

# Wang, Qiao, Huang, Song, et al. (2023). *Apache IoTDB*. PACMMOD 1(2), Article 195 (SIGMOD 2023)

**TL;DR.** The full system paper for [[apache-iotdb]]. IoT needs: device–sensor hierarchy, edge-and-cloud deployment, correlated series, variously delayed arrivals, and high concurrency. The engine is an LSM over TsFiles ([[zhao-2024-tsfile]]) with **separate normal and delayed MemTables** routed by a per-device **stable time**. It claims **10M inserted values/s**, and both 1-day selection of 0.1M points and 3-year aggregation over 10M points in 100 ms.

## Storage engine claims
- WAL before MemTable. One MemTable holds many series for a period, each sorted separately.
- Two active MemTables per series family. A point newer than the device's stable time (max flushed timestamp) goes to the normal MemTable, otherwise to the delayed one. This guarantees normal TsFiles have **non-overlapping** time ranges.
- Flushes are async. Normal and delayed MemTables append to unclosed normal and delayed TsFiles. On close, metadata is written at the file tail.
- Tombstones go in a side file per TsFile and are applied to MemTables first.
- Compaction merges normal + delayed + tombstone files into new non-overlapping normal TsFiles, then removes the delayed and tombstone files.
- **Automatic delay separation**: separation wins when delays are rare and short, and loses when arrival is unrelated to generation time. Chosen automatically ([[kang-2022-iotdb-separation]]).
- Example scale: 20,000+ excavators. Wind turbines with 500+ sensors each.
- Comparisons vs InfluxDB, TimescaleDB, KairosDB, Parquet, ORC on real workloads: IoTDB/TsFile best (authors' benchmark).

## See also
[[apache-iotdb]] · [[out-of-order-ingestion]] · [[zhao-2024-tsfile]] · [[kang-2022-iotdb-separation]] · [[edge-cloud-sync]]

## References
- https://sxsong.github.io/doc/23sigmod-iotdb.pdf (DOI 10.1145/3589775)
