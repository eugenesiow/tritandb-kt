---
title: Timeplus Proton (single-binary streaming SQL on ClickHouse)
type: system
tags: [streaming, edge, cpp, clickhouse, single-binary]
sources: [https://github.com/timeplus-io/proton, https://docs.timeplus.com/proton]
updated: 2026-12-28
---

# Timeplus Proton

**TL;DR.** Proton is an Apache-2.0, C++ **streaming SQL engine built on the ClickHouse codebase**, shipped as a single binary (< 500 MB) with "no JVM or any other dependencies". It offers streaming ETL, tumble/hop/session windows, watermarks, materialised views, CDC, and external streams (Kafka, Pulsar, Redpanda). It targets local and edge deployment. It shows how a powerful engine can ship as one binary, but its size (hundreds of MB) is far from Pi-friendly.

## Relevance to a lightweight TSDB
**Borrow ideas**: continuous queries / materialised views with watermarks as the mechanism for seal-time rollups and alerting ([[retention-and-ttl]]), and the "single binary, no dependencies" UX. **Avoid** its footprint as a target.

## See also
[[chdb]] · [[duckdb]] · [[lightweight-systems-landscape]] · [[clickhouse]]

## References
- https://github.com/timeplus-io/proton ; https://docs.timeplus.com/proton
