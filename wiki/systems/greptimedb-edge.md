---
title: GreptimeDB Edge (Rust TSDB on Android/ARM)
type: system
tags: [edge, rust, arm, android, vehicles, footprint]
sources: [https://docs.greptime.com/user-guide/deployments-administration/run-on-android.md, https://greptime.com/tech-content/2025-05-28-greptimedb-performance-automotive-deployments, https://greptime.com/blogs/2024-11-25-greptimedbedge2, https://greptime.com/blogs/2024-08-30-sqlite, https://greptime.com/blogs/2026-03-24-ingestion-protocol-benchmark]
updated: 2026-12-28
---

# GreptimeDB Edge

**TL;DR.** GreptimeDB is an Apache-2.0 Rust TSDB (metrics, logs and events; built on Arrow/DataFusion; Mito LSM-style engine) with an **edge build that runs on Android ARM64** (API ≥ 23, since v0.4). It is deployed in vehicles (e.g. Li Auto, [vendor case study](https://greptime.com/blogs/2026-03-04-lixiang-vehicle-data-architecture)) with edge → cloud sync. It is the closest industrial analogue to "TritanDB in Rust", and its published footprint numbers (all vendor) set a realistic bar: **~135–300 MB RSS at 350–700k points/s** on a Snapdragon 8295-class SoC. Note: the 135 MB run had the WAL **disabled**, so it isn't durability-equivalent.

## Reported numbers (all vendor)
| Measurement | Value | Source |
|---|---|---|
| Vehicle SoC ingest | 600k points/s, < 8% CPU, ~300 MB | [Greptime automotive](https://greptime.com/tech-content/2025-05-28-greptimedb-performance-automotive-deployments) |
| Edge v2.0, Snapdragon 8295, Android 12, 30-min runs | 350k pts/s: ~3% of one core, 132 MB avg RSS; 700k pts/s: ~5.7% of one core, 135 MB avg RSS. **WAL disabled** during the test; memtables capped at 1 MB/table, 50 MB total | [GreptimeDB Edge 2](https://greptime.com/blogs/2024-11-25-greptimedbedge2) |
| vs SQLite (Qualcomm) | ~1.7× SQLite's 72k rows/s; storage 87 MB vs 1,686 MB; RSS ~200 MB vs ~10 MB | [vs SQLite](https://greptime.com/blogs/2024-08-30-sqlite) |
| Protocol costs (laptop) | Arrow bulk 2.68M rows/s; LP 0.89M; OTLP 0.62M | [protocol benchmark](https://greptime.com/blogs/2026-03-24-ingestion-protocol-benchmark) |
| Footprint lessons | Default memtable overhead can exceed configured limits; disabling a default log buffer saved tens of MB on Android (as reported in Greptime's Rust-on-Android write-up) | [Rust in Android edge practice](https://greptime.com/blogs/2025-04-14-rust-in-android-edge-based-practice) |

## Relevance to a lightweight TSDB
**Adopt as a reference point and baseline.** It shows that Rust + Arrow/DataFusion fits on ARM edge devices, but also that a general-purpose engine lands at 100–300 MB, an order of magnitude above SQLite. A purpose-built lightweight TSDB should target **< 50 MB RSS** to differentiate ([[lightweight-systems-landscape]]).

## See also
[[implementation-language-choice]] · [[sqlite-timeseries]] · [[ingestion-protocols]] · [[edge-cloud-sync]] · [[lightweight-systems-landscape]]

## References
- Run on Android: https://docs.greptime.com/user-guide/deployments-administration/run-on-android.md
- Vendor posts linked above
