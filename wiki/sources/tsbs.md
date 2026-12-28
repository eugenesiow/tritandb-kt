---
title: "TSBS: Time Series Benchmark Suite"
type: source
tags: [benchmarking, tsbs, devops, iot]
sources: [https://github.com/timescale/tsbs, https://pkg.go.dev/github.com/benchant/tsbs, https://github.com/taosdata/tsbs, https://questdb.com/blog/raspberry-pi-5-benchmark/]
updated: 2026-12-28
---

# TSBS (Time Series Benchmark Suite)

**TL;DR.** A set of Go tools, originally forked from InfluxData's `influxdb-comparisons` and maintained by Timescale. It **pre-generates** data and queries for three use cases, then runs separate load and query phases. It is the de-facto industry TSDB benchmark: QuestDB, TDengine, VictoriaMetrics, CrateDB and others publish TSBS numbers, usually from **their own forks**. It is useful for comparability, but weak on realism and resource measurement.

## Use cases
| Use case | Shape |
|---|---|
| `devops` | 9 subsystems (cpu, mem, disk, net, …) per host, ~100 metrics per interval |
| `cpu-only` | 10 CPU metrics per host per interval. The most-cited configuration |
| `iot` | Fictional trucking fleet: readings plus diagnostics. Includes out-of-order, missing and empty entries |
Scale is set by the number of hosts/trucks (e.g. 100 → 1M) and the time span. Query types include `single-groupby-*`, `cpu-max-all-*`, `high-cpu-*`, `lastpoint`, `groupby-orderby-limit`.

## Limitations
- No concurrent insert + query measurement (stated in the README). Pre-generated data means no on-the-fly variability.
- No system resource metrics; no regularity or irregularity control; no mixed workloads (per the SciTSv2 authors, [arXiv 2608.01459](https://arxiv.org/pdf/2608.01459)).
- Vendor forks (e.g. [taosdata/tsbs](https://github.com/taosdata/tsbs)) diverge in loaders and settings, so cross-fork numbers are not comparable.
- Data is synthetic and highly regular; compressibility differs from real IoT data ([[iot-data-characteristics]]).

## Example: QuestDB on Raspberry Pi 5 (vendor)
TSBS cpu-only over ILP/HTTP on a 4 GB Pi 5: ~270k–350k rows/s across scales of 100 to 1M hosts with 4 workers, CPU-bound. Queries at scale 4000: 8–135 ms for most; `lastpoint` ~8 s; `groupby-orderby-limit` ~10 s ([QuestDB](https://questdb.com/blog/raspberry-pi-5-benchmark/)). Storage medium and version not stated. This is the right *kind* of edge benchmark, but needs independent reproduction.

## Relevance to a lightweight TSDB
**Adopt** TSBS cpu-only and iot as the comparability baseline, from upstream, with all competitor configs published. Add a TSBS loader for our protocols (line protocol and remote write already exist). **Do not** rely on it alone ([[benchmarking-methodology]]).

## See also
[[benchmarking-methodology]] · [[khelifati-2023-tsm-bench]] · [[mostafa-2022-scits]] · [[clickbench]]

## References
- https://github.com/timescale/tsbs ; package docs: https://pkg.go.dev/github.com/benchant/tsbs
- Timescale, benchmarking IoT workloads: https://timescale.com/blog/how-to-benchmark-iot-time-series-workloads-in-a-production-environment
- QuestDB Pi 5 benchmark (vendor): https://questdb.com/blog/raspberry-pi-5-benchmark/
