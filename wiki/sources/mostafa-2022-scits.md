---
title: "Mostafa et al. (SSDBM 2022): SciTS, and SciTSv2 'Six Dimensions of Benchmarking TSDBs'"
type: source
tags: [benchmarking, scientific-data, iiot, mixed-workload]
sources: [https://arxiv.org/abs/2204.09795, https://arxiv.org/pdf/2608.01459, https://github.com/jalalmostafa/scits]
updated: 2026-12-28
---

# SciTS / SciTSv2

**TL;DR.** Jalal Mostafa, Sara Wehbi, Suren Chilingaryan, Andreas Kopmann (KIT), SSDBM 2022. It is a parameterisable benchmark for scientific experiments and industrial IoT, born from choosing a TSDB for the **KATRIN** neutrino experiment. Heavy-insert workloads plus 5 queries extracted from real experiment logs. It evaluated ClickHouse, InfluxDB, TimescaleDB and PostgreSQL (four storage-engine types) and **collects system metrics** (CPU, memory), unlike TSBS. The follow-up, **SciTSv2** ("Six Dimensions of Benchmarking Time-Series Databases", arXiv 2608.01459, 2026), adds mixed workloads, regularity (regular vs irregular generators) and multivariate series. It also benchmarks DataLayerTS, an array database for equidistant series.

## The six dimensions (SciTSv2)
1. Connection parallelism · 2. Batch ingestion size · 3. System metrics (v1) · 4. Mixed ingest+query workloads · 5. Time-series regularity · 6. Multivariate series (v2)

## Relevance to a lightweight TSDB
**Adopt** the dimensions as a checklist ([[benchmarking-methodology]]). Regularity matters especially: TritanDB found IoT data is a mix of evenly and unevenly spaced series ([[unevenly-spaced-time-series]]). The client requires .NET 6, which may not suit Pi runs; port the workload definitions instead.

## See also
[[benchmarking-methodology]] · [[khelifati-2023-tsm-bench]] · [[tsbs]] · [[unevenly-spaced-time-series]]

## References
- SciTS: https://arxiv.org/abs/2204.09795 ; code: https://github.com/jalalmostafa/scits
- SciTSv2: https://arxiv.org/pdf/2608.01459
