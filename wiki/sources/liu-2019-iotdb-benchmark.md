---
title: "Liu & Yuan (2019): IoTDB-Benchmark; and TPCx-IoT / IoTDataBench"
type: source
tags: [benchmarking, iot, tpc, out-of-order]
sources: [https://arxiv.org/abs/1901.08304v3, https://www.tpc.org/tpcx-iot, https://arxiv.org/abs/2107.09351]
updated: 2026-12-28
---

# IoTDB-Benchmark and TPCx-IoT

**TL;DR.** IoTDB-Benchmark (Tsinghua, arXiv 1901.08304) is a TSDB benchmark built by the Apache IoTDB team. It argues that YCSB-style NoSQL benchmarks can't express time-series workloads. It generates **out-of-order, batched** IoT ingestion with configurable devices and sensors, and aggregation and downsampling queries, and compared InfluxDB, OpenTSDB, KairosDB and TimescaleDB (2019). **TPCx-IoT** is the TPC's audited benchmark for **IoT gateway** systems, with metric IoTps = SF / T (data ingested / elapsed seconds). The Tsinghua group's **IoTDataBench** (arXiv 2107.09351) criticises TPCx-IoT for ignoring compression and scalability, extends it accordingly, and reports 4,116,821 IoTps for IginX over IoTDB.

## Key claims
- TPCx-IoT lacks batch out-of-order ingestion and aggregation/downsampling queries (per IoTDB-Benchmark).
- TPCx-IoT ignores data compression and database scalability (per IoTDataBench).
- Both come from the IoTDB team, which is a potential conflict of interest when comparing IoTDB.

## Relevance to a lightweight TSDB
**Adapt** the out-of-order ingestion generator to test TritanDB's [[quantum-reordering-buffer]] successor. TPCx-IoT's gateway framing matches the Pi use case, but its ingest-only metric is insufficient ([[benchmarking-methodology]]).

## See also
[[benchmarking-methodology]] · [[tsbs]] · [[apache-iotdb]] · [[quantum-reordering-buffer]]

## References
- IoTDB-Benchmark: https://arxiv.org/abs/1901.08304v3
- TPCx-IoT: https://www.tpc.org/tpcx-iot
- IoTDataBench: https://arxiv.org/abs/2107.09351
