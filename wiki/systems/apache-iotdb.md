---
title: Apache IoTDB (and the TsFile format)
type: system
tags: [storage-engine, lsm, tsfile, iot, out-of-order, edge-cloud, compaction]
sources: [zhao-2024-tsfile, wang-2023-iotdb, kang-2022-iotdb-separation, https://www.vldb.org/pvldb/vol13/p2901-wang.pdf, https://vldb.org/pvldb/vol17/p2974-song.pdf]
updated: 2026-12-28
---

# Apache IoTDB

**TL;DR.** Tsinghua's IoT TSDB (Java), and the closest *living relative* of TritanDB: same IoT focus, same "TSDBs are too heavy for end devices" motivation, and an edge-to-cloud story built on a file format, **TsFile** (an Apache TLP since 2024), that can be written on the device and shipped upward unchanged. Storage is an LSM: WAL → MemTables → TsFiles, **split into sequence (in-order) and unsequence (delayed) spaces** keyed on a per-device "stable time". It reports **10M values/s** ingest. Its OOO research ([[kang-2022-iotdb-separation]]) is the best quantitative treatment of "separate late data or not".

## TsFile layout ([[zhao-2024-tsfile]])
```
TsFile = Data Area | Index Area
Data Area:  ChunkGroup(device, period)  →  Chunk(one series)  →  Page(smallest decode unit; header has stats)
            aligned devices: one shared time chunk + value chunks with null bitmaps
Index Area: Bloom filter (series presence) · Chunk Index (per-series TSM: file-level stats + chunk metadata list)
            · Series Index (2-level 256-ary B-tree: device → series → TSM offset), root offset at file tail
```
- Chunk groups give **device locality**. A flush writes multiple chunk groups when a memory threshold is hit (tunable to e.g. the HDFS block size).
- Pages store min/max/first/last/count stats in the header (like TrTable block-index aggregates, but *per page in the file*, not held in RAM).
- **Fast-Compaction**: chunks whose time ranges don't overlap are *copied without decoding*. Only overlapping chunks are merged. Parquet-style formats must decode to keep device order.
- Versus Parquet/Arrow (paper's own benchmark, includes a **Raspberry Pi 4** end-device experiment): TsFile wins on write latency and filtered series access. It is similar or slightly larger on size for "brief series" with many chunk groups. Arrow has no file-level index and must deserialize whole batches.

## Engine ([[wang-2023-iotdb]], SIGMOD 2023)
- **WAL** before MemTable. MemTables hold *many* series for a period, each sorted separately.
- **Two MemTables per "series family"**: normal and delayed. The time detector keeps a per-device **stable time** = max timestamp already flushed. Points with `t > stable` go to the normal MemTable, others to the delayed one.
- Normal MemTables append to an unclosed **sequence TsFile**, so sequence files have **non-overlapping time ranges**. Delayed MemTables go to **unsequence** TsFiles.
- **Tombstones** live in a side file per TsFile ("deletions in IoT are rare").
- **Compaction** merges sequence + unsequence + tombstone files into new non-overlapping sequence files. Later work adds *multi-column compaction* to cut space amplification from OOO inserts and updates ([VLDB 2024](https://vldb.org/pvldb/vol17/p2974-song.pdf)).
- **Automatic delay separation**: separation helps when delays are rare and bounded and hurts when disorder is pervasive, so IoTDB chooses adaptively ([[kang-2022-iotdb-separation]]).
- Edge-cloud: TsFiles are synced from device → edge → cloud "without packing and unpacking". NB-Raft for cluster replication.
- Claims (paper): 10M inserted values/s. 1-day selection of 0.1M points and 3-year aggregation over 10M points in 100 ms. Beats InfluxDB, TimescaleDB, KairosDB, Parquet, ORC on their workloads.

## Relevance to a lightweight TSDB
- **Adopt:** (1) a self-describing, open, per-device columnar file that is *also* the sync unit for [[edge-cloud-sync]]; (2) page-level stats in the file plus chunk-level stats in the index; (3) the **stable-time rule** for routing late data: cheap, per-series, O(1); (4) copy-without-decode compaction for non-overlapping chunks.
- **Adapt:** IoTDB's full LSM with a seq/unseq split is heavier than needed if late data is rare. TrTables' [[quantum-reordering-buffer]] absorbs small disorder *before* the stable-time check, so only truly late points hit the unsequence path.
- **Avoid:** a JVM server footprint on the device. The TsFile paper itself argues for writing *files* on the end device and running the database at the edge.

## See also
[[out-of-order-ingestion]] · [[lsm-tree]] · [[parquet]] · [[columnar-file-formats]] · [[tdengine]] · [[trtable]] · [[tritandb]] · [[storage-engine-landscape]] · [[iot-data-characteristics]]

## References
- [[zhao-2024-tsfile]]: Apache TsFile, PVLDB 17(12) 2024, https://www.vldb.org/pvldb/vol17/p4064-song.pdf
- [[wang-2023-iotdb]]: Apache IoTDB, SIGMOD/PACMMOD 1(2) 2023, https://sxsong.github.io/doc/23sigmod-iotdb.pdf
- [[kang-2022-iotdb-separation]]: ICDE 2022, https://sxsong.github.io/doc/22icde-separation.pdf
- Wang et al., Apache IoTDB demo, PVLDB 13(12) 2020: https://www.vldb.org/pvldb/vol13/p2901-wang.pdf
- Fang et al., Multi-Column Compaction in IoTDB, PVLDB 17 2024: https://vldb.org/pvldb/vol17/p2974-song.pdf
