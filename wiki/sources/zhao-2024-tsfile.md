---
title: "Zhao et al. 2024: Apache TsFile: An IoT-native Time Series File Format"
type: source
tags: [tsfile, file-format, iot, columnar, iotdb, edge-cloud]
sources: [https://www.vldb.org/pvldb/vol17/p4064-song.pdf, https://github.com/apache/tsfile]
updated: 2026-12-28
---

# Zhao, Qiao, Huang, Wang, Song, Wang (2024). *Apache TsFile*. PVLDB 17(12): 4064–4076

**TL;DR.** Specifies TsFile, the storage format of [[apache-iotdb]], and argues that generic formats ([[parquet]], Arrow) fit IoT time series poorly. Its three requirements: association with devices and sensors, cloud–edge sync, and high ingest with low-latency access. The authors observe that TSDBs are "too heavy to be installed in end devices" while SQLite incurs ETL costs, so they propose writing TsFiles on the device and syncing the files.

## Format
- **Data Area** of **Chunk Groups** (one device, one period) → **Chunks** (one series; header: name, type, encoding, compression, #pages) → **Pages** (smallest (de)serialization unit; header has stats). Aligned devices share one time chunk, and value chunks carry null bitmaps.
- The Data Area is self-describing and readable without the index (slowly).
- **Index Area**: Bloom filter over series. **Chunk Index** = per-series TimeseriesMetadata (file-level stats) + chunk metadata (stats + offset). **Series Index** = 2-level 256-ary B-tree (device → series), built bottom-up at close. Root offset at the file tail. The index is held in memory while writing and written at close.
- Per-series encodings: regular-interval timestamp encoding, feature-model value encodings, and a frequency-domain encoding (authors' prior work).
- **Fast-Compaction**: chunks of a device whose time ranges don't overlap are copied without decoding. Only overlaps are merged.

## Evaluation claims (authors' benchmarks)
- Datasets: TDrive, REDD, GeoLife, TSBS, plus industrial CCS and ZY. Parquet at 128 MB row groups (equal to the TsFile flush threshold), Arrow at 64K-row batches, no compression for any format.
- TsFile has lower write time and consistently lower latency for series access and time/value filters. Parquet's index grows with page count, and Arrow has no file-level index (must deserialize whole blocks).
- Size is similar or smaller, and slightly larger for "brief series" (many small chunk groups).
- A **Raspberry Pi 4** end-device experiment is included. IoTDB on TsFile beats VictoriaMetrics, TimescaleDB, InfluxDB IOx and QuestDB in their system comparison (benchANT top-ranked systems).

## Relevance to a lightweight TSDB
- **Adopt:** device → series → chunk → page hierarchy with stats at each level. A self-describing data area (crash-salvageable). Index written at close (as in TrTables, Parquet). Copy-without-decode compaction.
- **Adapt:** TrTables are one file per series. TsFile's chunk group per device per flush is the multi-series generalisation that avoids small files.

## See also
[[apache-iotdb]] · [[columnar-file-formats]] · [[parquet]] · [[edge-cloud-sync]] · [[wang-2023-iotdb]] · [[trtable]]

## References
- https://www.vldb.org/pvldb/vol17/p4064-song.pdf
- https://github.com/apache/tsfile
