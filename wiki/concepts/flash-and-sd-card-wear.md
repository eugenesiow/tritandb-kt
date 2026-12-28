---
title: Flash and SD-card wear on edge devices
type: concept
tags: [edge, raspberry-pi, flash, sd-card, write-amplification, endurance]
sources: [https://pip-assets.raspberrypi.com/categories/685-app-notes-guides-whitepapers/documents/RP-003610-WP-3-Making%20a%20more%20resilient%20file%20system.pdf, https://www.duckdb.org/2025/01/17/raspberryi-pi-tpch]
updated: 2026-12-28
---

# Flash and SD-card wear

**TL;DR.** On a Raspberry Pi, the storage medium (usually microSD, sometimes eMMC or a USB/NVMe SSD) is the weakest link for both **endurance** and **power-loss integrity**. Flash is erased in large blocks before it can be rewritten. SD cards use cheap block-mapped FTLs with high write amplification, so small frequent synced writes (WAL fsync per point, LSM compaction churn, SQLite page rewrites) burn program/erase cycles fast. A TSDB for the edge should minimise **bytes written to flash per byte ingested**: compress before writing, batch fsyncs, append-only, and keep compaction low.

## Facts
| Fact | Source |
|---|---|
| SD/USB block-level FTL mapping has higher write amplification than the page-mapped FTL in SSDs | [element14](https://community.element14.com/technologies/embedded/b/blog/posts/storage-insights-2---optimizing-your-storage-device) |
| ext4 default journal commit interval is 5 s. Raspberry Pi suggests `commit=30` (with `noatime`) where wear matters more than the loss window | [Raspberry Pi whitepaper RP-003610](https://pip-assets.raspberrypi.com/categories/685-app-notes-guides-whitepapers/documents/RP-003610-WP-3-Making%20a%20more%20resilient%20file%20system.pdf) |
| The whitepaper recommends `data=ordered`, write barriers, `metadata_csum`, disabling swap, logging to RAM (log2ram), and considering F2FS only after validating power-loss behaviour | same |
| pSLC mode on Compute Module eMMC trades capacity for endurance | same |
| "High endurance" microSD is rated in video hours, not TBW. A teardown estimated ~56 TBW for a 64 GB SanDisk High Endurance card, which uses 3D TLC | [ripitapart](https://ripitapart.com/tag/atto/) (inference from vendor hours) |
| NVMe vs microSD on a Pi 5: TPC-H SF300 geomean 55.2 s vs 171.9 s (3× faster) with DuckDB | [DuckDB blog](https://www.duckdb.org/2025/01/17/raspberryi-pi-tpch) |
| Anecdotes range from cards dying in weeks (Home Assistant + SQLite recorder) to 6 years of 24/7 use | [HA forum](https://community.home-assistant.io/t/log-files-against-the-sd-card/444075?page=2) |

## Back-of-envelope (our estimate, not measured)
A 1,000-sensor device at 1 Hz, with 16 B per raw point, writes ~1.4 GB/day raw. With ~1.5 B/point compression ([[gorilla-xor-compression]]) and a WAL of compressed batches, it writes ~130 MB/day of blocks plus a similar amount of WAL. With a write-amplification factor of 5, that is ~1.3 GB/day of flash wear, or ~0.5 TB/year. A 56 TBW card survives for decades. Fsyncing every point (4 KiB page per fsync) at 1,000 points/s instead gives ~350 GB/day, about 128 TB/year, and the card dies in **under a year**. **Batching dominates everything.**

## Design rules
1. **Compress before the WAL** (or at least batch-encode). The WAL is often the biggest writer.
2. **Configurable fsync interval** (1–30 s on SD), with an honest loss window ([[fsync-and-durability]]).
3. **Append-only, large sequential writes** aligned to ≥ 64 KiB–4 MiB. Avoid in-place updates and small random writes.
4. **Low compaction.** Prefer time-partitioned immutable blocks with whole-file deletion for retention ([[retention-and-ttl]]) over an LSM with repeated rewrites ([[lsm-tree]]). TritanDB's immutable per-series files ([[trtable]]) are a good fit.
5. **Self-monitoring.** Count bytes written per day and expose it as a metric. Read eMMC wear indicators (`mmc extcsd`) when available ([[tsdb-operations]]).
6. **Recommend hardware**: a USB 3 / NVMe SSD on Pi 4 and Pi 5 for anything serious; a high-endurance card if microSD is unavoidable.

## Relevance to a lightweight TSDB
**Adopt** "bytes written per ingested point" as a first-class benchmark metric ([[benchmarking-methodology]]). Defaults on ARM edge: group commit every 1 s, WAL compression on, no background re-compaction below a size threshold.

## See also
[[write-ahead-log]] · [[fsync-and-durability]] · [[retention-and-ttl]] · [[lsm-tree]] · [[trtable]] · [[benchmarking-methodology]] · [[lightweight-systems-landscape]]

## References
- Raspberry Pi, Making a more resilient file system (RP-003610-WP-3): https://pip-assets.raspberrypi.com/categories/685-app-notes-guides-whitepapers/documents/RP-003610-WP-3-Making%20a%20more%20resilient%20file%20system.pdf
- element14 storage insights: https://community.element14.com/technologies/embedded/b/blog/posts/storage-insights-2---optimizing-your-storage-device
- Ripitapart, SanDisk High Endurance teardown: https://ripitapart.com/tag/atto/
- DuckDB on Raspberry Pi 5: https://www.duckdb.org/2025/01/17/raspberryi-pi-tpch
