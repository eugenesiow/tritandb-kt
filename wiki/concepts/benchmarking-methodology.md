---
title: Benchmarking methodology for a lightweight TSDB
type: concept
tags: [benchmarking, methodology, tsbs, tsm-bench, scits, iot, edge, reproducibility]
sources: [tsbs, khelifati-2023-tsm-bench, mostafa-2022-scits, liu-2019-iotdb-benchmark, clickbench, siow-2018-tritandb, https://questdb.com/blog/lies-damn-lies-and-database-benchmarks, https://arxiv.org/pdf/2608.01459]
updated: 2026-12-30
---

# Benchmarking methodology

**TL;DR.** Most published TSDB numbers are vendor marketing: a vendor-maintained fork of TSBS, default configs for competitors, tuned configs for themselves, one hardware class, and throughput only. A credible benchmark for a *lightweight* TSDB must (1) use public generators and queries (TSBS for comparability, TSM-Bench / SciTS / IoTDB-benchmark for realistic IoT shape), (2) run **on the edge hardware itself** (Pi 4/5 with SD *and* SSD) as well as a cloud VM, (3) measure **resources** (RSS, CPU, bytes written, energy) along with throughput and latency percentiles, (4) include **mixed** ingest+query and out-of-order workloads, and (5) be reproducible (scripts, configs, versions, raw data). TritanDB's own evaluation (Pi 2 B+, Gizmo2, two servers; [[siow-2018-tritandb]]) already did (2), which most industry benchmarks don't.

## Benchmark landscape
| Benchmark | Origin | Workload | Strengths | Gaps | Page |
|---|---|---|---|---|---|
| TSBS | InfluxData → Timescale; many vendor forks (TDengine, VictoriaMetrics, CrateDB, QuestDB) | devops / cpu-only / IoT trucks; pre-generated data and queries | Industry lingua franca; easy comparability | No concurrent ingest+query; no resource metrics; regular synthetic data; vendor forks diverge | [[tsbs]] |
| TSM-Bench (PVLDB 2023) | Academic (Fribourg, Bolzano) | Water-monitoring queries; GAN+LSH data generator; offline and online | Realistic data; 7 systems; design-choice analysis | Server hardware only (Xeon, HDD); default configs | [[khelifati-2023-tsm-bench]] |
| SciTS / SciTSv2 (SSDBM 2022; arXiv 2026) | KIT (KATRIN experiment) | Heavy ingest + 5 scientific queries; v2 adds mixed workloads, regularity, multivariate | Collects system metrics; "six dimensions" | 4 systems; .NET client | [[mostafa-2022-scits]] |
| IoTDB-benchmark (2019) | Tsinghua (IoTDB team) | Out-of-order, batched IoT ingest, aggregation, downsampling | IoT-specific | Built by a vendor team | [[liu-2019-iotdb-benchmark]] |
| TPCx-IoT | TPC | IoT gateway ingest; metric IoTps = SF / T | Audited, priced | Ingest-only; no compression or scalability (per [IoTDataBench](https://arxiv.org/abs/2107.09351)) | [[liu-2019-iotdb-benchmark]] |
| ClickBench | ClickHouse Inc. | One flat 100M-row web-analytics table, 43 queries | Huge system coverage; open submissions | Not time-series specific; no joins; sequential queries; vendor-run | [[clickbench]] |

## Credibility checklist (what separates science from marketing)
1. **Same hardware, same storage, dedicated client machine** (TSM-Bench uses a separate client; TSBS loaders can saturate the DB host's CPU otherwise).
2. **Tuned or documented configs for every system**, ideally reviewed by each vendor (TSM-Bench consulted support teams for anomalies).
3. **Report distributions** (p50/p95/p99/max) and run-to-run variance, not one mean. Cold vs warm explicitly (ClickBench's cold-run handling has been contested: [QuestDB](https://questdb.com/blog/lies-damn-lies-and-database-benchmarks)).
4. **Durability parity**: compare systems at the same fsync policy. Many "millions of rows/s" claims run with fsync off.
5. **Data shape**: include irregular timestamps, out-of-order arrivals (TritanDB's [[quantum-reordering-buffer]] matters here), missing values and repeats. TSM-Bench found these strongly affect results (only ClickHouse and Druid exploited missing values; all benefited from repeats).
6. **Resource metrics**: peak/steady RSS, CPU-seconds per million points, **disk bytes per point**, **bytes written per point** (flash wear), energy (Joules per million points, using a USB power meter on the Pi), startup and first-query latency.
7. **Long runs** (hours, not minutes) to capture compaction, GC and retention steady state.
8. **Publish everything**: versions, configs, scripts, raw results. Disclose authorship conflicts.

## Recommended benchmark plan for this project
> **Superseded for hardware (2026-12-30):** after the repositioning (no edge target), the Pi tiers below are dropped. TritanDB benchmarks on AWS: m6id.4xlarge (x86) and m6gd.4xlarge (ARM) with local NVMe, a separate c6id load client, spot for iteration and on-demand for published numbers. See [[benchmark-environment]]. The baselines and metrics below still apply.

| Tier | Hardware | Storage | Workloads |
|---|---|---|---|
| Edge-min | Raspberry Pi 4 (1–2 GB) / Pi Zero 2 W (512 MB) | microSD (high-endurance) | TSBS cpu-only scale 10–100; TritanDB's datasets (SRBench, Shelburne, GreenTaxi; [[siow-2018-tritandb]]); IoT out-of-order |
| Edge | Raspberry Pi 5 (4–8 GB) | microSD vs NVMe | same + TSM-Bench offline queries + mixed ingest/query (SciTSv2 style) |
| Cloud | 4–16 vCPU ARM (Graviton) and x86 VM | NVMe / EBS | TSBS devops scale 4k–100k; TSM-Bench online; high cardinality |
**Baselines**: SQLite (WAL, tuned), DuckDB, QuestDB, InfluxDB 3 Core, VictoriaMetrics single-node, Prometheus TSDB (Agent), and TritanDB-kt itself (regression baseline).
**Metrics**: ingest points/s at a fixed fsync policy; query p50/p99 per TSBS query type; RSS; CPU; bytes on disk; bytes written; J/Mpts; startup; WAL replay time; first-query latency.

## Relevance to a lightweight TSDB
**Adopt** TSBS for comparability plus TSM-Bench/SciTSv2-style mixed and irregular workloads, always on real Pi hardware with resource and flash-write metrics. Treat any single-number vendor claim (including those cited elsewhere in this wiki) as a hypothesis to reproduce.

## See also
[[tsbs]] · [[khelifati-2023-tsm-bench]] · [[mostafa-2022-scits]] · [[liu-2019-iotdb-benchmark]] · [[clickbench]] · [[flash-and-sd-card-wear]] · [[tsdb-operations]] · [[lightweight-systems-landscape]]

## References
- [[tsbs]], [[khelifati-2023-tsm-bench]], [[mostafa-2022-scits]], [[liu-2019-iotdb-benchmark]], [[clickbench]]
- Six Dimensions of Benchmarking TSDBs (SciTSv2): https://arxiv.org/pdf/2608.01459
- IoTDataBench (extends TPCx-IoT): https://arxiv.org/abs/2107.09351
- QuestDB, "Lies, damn lies and database benchmarks" (vendor): https://questdb.com/blog/lies-damn-lies-and-database-benchmarks
