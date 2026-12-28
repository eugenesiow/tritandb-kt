---
title: Operating a lightweight TSDB (schema evolution, multi-tenancy, cardinality limits, self-observability)
type: concept
tags: [operations, schema-evolution, multi-tenancy, cardinality, observability, limits]
sources: [https://prometheus.io/docs/prometheus/latest/storage/, https://greptime.com/blogs/2025-04-14-rust-in-android-edge-based-practice, khelifati-2023-tsm-bench]
updated: 2026-12-28
---

# TSDB operations

**TL;DR.** Beyond raw speed, what makes a small TSDB pleasant (or painful) is: schemaless-but-typed **schema evolution**, cheap **multi-tenancy** via namespaces with quotas, **hard limits** against the cardinality explosion, and **observing the database itself** with its own metrics. On a Pi these are survival features: one buggy device emitting a UUID label can OOM a 1 GB node.

## Schema evolution
- Line protocol and OTLP are schemaless: new tags/fields appear at any time. Store **per-block schemas** (the column set for that block), so adding a field never rewrites old data and queries union schemas.
- **Type conflicts** (field `temp` int in one batch, float in the next): pick a policy (reject the batch with 400, InfluxDB-style; or coerce int → float). Make it explicit and counted.
- Renames and drops are metadata-only (aliases, hidden columns); apply physically at the next block rewrite.

## Multi-tenancy
- A tenant = a namespace prefix on series keys + separate WAL/block directories (simple delete, easy per-tenant retention and quotas).
- Per-tenant limits: ingest rate, active series, bytes on disk, query concurrency/time. Enforce at the ingest queue ([[ring-buffer-ingestion]]) and return 429.
- On the edge, tenancy is usually a single tenant; in the cloud tier it is how many edge nodes share one cluster.

## Cardinality explosion
- Active-series count drives head memory and index size ([[high-cardinality]], [[inverted-index]]). In head-block designs such as Prometheus', memory scales with the number of active series (each has its own in-memory chunk and index entry; see [[prometheus-tsdb]]).
- Controls: `max_series_per_tenant`, `max_labels_per_series`, `max_label_value_length`, a reject list for known-bad labels, and a "top N series creators" debug endpoint.
- IoT data usually has *low* cardinality per device but many devices; TritanDB's per-series files assume a bounded series count ([[iot-data-characteristics]]).

## Self-observability
Expose a Prometheus-format `/metrics` endpoint (and optionally write into itself):
| Metric | Why |
|---|---|
| ingest points/s, batches/s, rejected writes by reason | throughput and backpressure |
| WAL fsync latency histogram, group-commit batch size | durability cost; SD card health ([[fsync-and-durability]]) |
| bytes written to disk per day; bytes per ingested point | flash wear ([[flash-and-sd-card-wear]]) |
| active series, head memory bytes, RSS, GC (if any) | footprint |
| query latency histogram by type, block cache hit ratio | query health |
| unshipped bytes / replication lag | [[edge-cloud-sync]] |
| WAL replay time at startup | recovery SLO |

GreptimeDB's edge write-ups illustrate real footprint traps, e.g. default memtable overhead exceeding configured limits and log buffers costing tens of MB on Android (vendor) ([GreptimeDB](https://greptime.com/blogs/2025-04-14-rust-in-android-edge-based-practice)). Their headline 135 MB / 700k pts/s run also disabled the WAL ([[greptimedb-edge]]), a reminder that footprint numbers need durability context.

## Relevance to a lightweight TSDB
**Adopt** per-block schemas, explicit type-conflict policy, hard cardinality limits on by default, and a built-in `/metrics` endpoint whose metric set is part of the [[benchmarking-methodology]].

## See also
[[high-cardinality]] · [[inverted-index]] · [[retention-and-ttl]] · [[ingestion-protocols]] · [[benchmarking-methodology]] · [[lightweight-systems-landscape]]

## References
- Prometheus storage and memory: https://prometheus.io/docs/prometheus/latest/storage/
- GreptimeDB Edge footprint notes (vendor): https://greptime.com/blogs/2025-04-14-rust-in-android-edge-based-practice
- [[khelifati-2023-tsm-bench]] (future work lists multi-tenancy as unbenchmarked)
