---
title: Ingestion protocols for a TSDB (line protocol, remote write, OTLP, MQTT, Arrow Flight)
type: concept
tags: [ingestion, protocols, influx-line-protocol, prometheus-remote-write, otlp, mqtt, arrow-flight, backpressure]
sources: [https://prometheus.io/docs/specs/prw/, https://docs.influxdata.com/influxdb3/clustered/reference/syntax/line-protocol/, https://opentelemetry.io/docs/specs/otel/metrics/data-model/, https://greptime.com/blogs/2026-03-24-ingestion-protocol-benchmark, https://www.hivemq.com/blog/mqtt5-essentials-part12-flow-control/]
updated: 2026-12-28
---

# Ingestion protocols

**TL;DR.** A new TSDB lives or dies on whether existing agents can write to it without custom clients. The industry-standard set in 2026 is: **InfluxDB line protocol over HTTP** (simple, Telegraf and many devices speak it; QuestDB and GreptimeDB accept it too), **Prometheus remote write** (the metrics ecosystem), **OTLP metrics** (OpenTelemetry), and for IoT, **MQTT** (a broker in front, or the DB as a subscriber). **Arrow Flight / Arrow IPC** is the high-throughput bulk path and the natural *query* result format. TritanDB's ZeroMQ + protobuf broker is non-standard; see [[disruptor-ingest-pipeline]].

## Comparison
| Protocol | Encoding | Strengths | Weaknesses | Priority |
|---|---|---|---|---|
| InfluxDB line protocol (HTTP POST) | Text: `measurement,tag=v field=1.0 1700000000000000000` | Trivial to emit from curl or an MCU; schemaless; huge ecosystem (Telegraf) | Text parsing costs CPU; float formatting ambiguity; tags vs fields semantics | **P0** |
| Prometheus Remote Write 1.0 / 2.0 | protobuf + Snappy block format, HTTP POST | Native for Prometheus, Grafana Agent/Alloy, VictoriaMetrics agents. 2.0 interns strings (symbol table), adds metadata, exemplars and native histograms | 2.0 is still an RC (`2.0-rc.4` as of 2026); compatibility breaks occurred around Prometheus 3.8 | **P0** (1.0), P1 (2.0) |
| OTLP metrics (gRPC or HTTP/protobuf) | protobuf | Vendor-neutral standard; exponential histograms; resource attributes | Complex data model (temporality, histogram types). Cumulative → delta conversion needs state; **delta preferred** for stateless ingestion | **P1** |
| MQTT 3.1.1/5 | Binary pub/sub over TCP | The IoT lingua franca; QoS 1/2; MQTT 5 flow control | Not a DB protocol: payload format is undefined (JSON, Sparkplug B protobuf, LP); needs a broker | **P1** (subscriber or embedded bridge) |
| Arrow Flight (gRPC) / Arrow IPC over HTTP | Columnar Arrow batches | Zero-parse bulk ingest; best throughput; natural for Python/Polars/DuckDB clients | Heavy dependency (gRPC, HTTP/2); Flight SQL requires HTTP/2 | P2 (bulk), P1 for query results |
| SQL wire (PG / MySQL) INSERT | text/binary rows | Every client library | ~10× slower than native paths | P2 |

## Reported throughput (vendor benchmark, GreptimeDB v1.0, M4 Max laptop, 1M series, batch 1000)
| Path | rows/s | p99 |
|---|---|---|
| gRPC bulk (Arrow) | 2,678,839 | 8.80 ms |
| gRPC stream | 1,562,134 | 10.77 ms |
| InfluxDB line protocol | 889,051 | 13.06 ms |
| OTLP (logs, HTTP+protobuf) | 621,367 | 16.38 ms |
| PostgreSQL INSERT | 73,760 | 101.58 ms |
Source: [GreptimeDB, Mar 2026](https://greptime.com/blogs/2026-03-24-ingestion-protocol-benchmark). These are **vendor numbers**; they show relative cost (Arrow ≈ 3× LP ≈ 12× SQL), not absolute limits. On a Pi, expect the protocol parser to be the CPU bottleneck: QuestDB's Pi 5 run over ILP/HTTP was CPU-bound at ~300k rows/s ([QuestDB blog](https://questdb.com/blog/raspberry-pi-5-benchmark/), vendor).

## Prometheus Remote Write details
- Binary protobuf, **Snappy block format** (not framed), `Content-Type: application/x-protobuf;proto=io.prometheus.write.v2.Request` for 2.0; mandatory `X-Prometheus-Remote-Write-*-Written` response headers in 2.0 ([spec](https://prometheus.io/docs/specs/prw/)).
- Grafana reports up to ~50% egress reduction with v2 because of string interning (vendor) ([Grafana](https://grafana.com/blog/how-prometheus-remote-write-v2-can-help-cut-network-egress-costs-by-as-much-as-50-)).
- Retries: senders retry on 5xx and 429, so the receiver must be **idempotent** for duplicates (same series, ts, value → no-op).

## OTLP notes
- TritanDB's design for temporality, histograms and cardinality: [[otlp-metrics-design]].
- Delta temporality "unburden[s] the client from keeping high-cardinality state" ([OTel data model](https://opentelemetry.io/docs/specs/otel/metrics/data-model/)). A TSDB storing cumulative counters must handle resets. Storing exponential histograms natively requires a non-float value type.

## MQTT and backpressure
- MQTT 5 **Receive Maximum** caps unacknowledged QoS 1/2 messages per connection (default 65,535). Exceeding it is a protocol error (0x93). QoS 0 is not flow-controlled. Brokers may simply stop reading the TCP socket ([HiveMQ](https://www.hivemq.com/blog/mqtt5-essentials-part12-flow-control/), [EMQX](https://www.emqx.com/en/blog/mqtt5-flow-control)).
- Pattern for the edge: device → local broker (Mosquitto) → TSDB subscriber that **acks QoS 1 only after the WAL group commit**. The broker then provides durability upstream of the DB.

## Backpressure summary
Bounded ingest queue ([[ring-buffer-ingestion]]) → HTTP 429/503 + `Retry-After`, gRPC `RESOURCE_EXHAUSTED`, MQTT stop-reading or withheld PUBACK. Never accept-and-drop silently. Expose rejected-write counters ([[tsdb-operations]]).

## Relevance to a lightweight TSDB
**Adopt** LP/HTTP + PRW 1.0 as the minimum (they cover Telegraf, Prometheus, Alloy and Vector). Add OTLP/HTTP (protobuf) and an MQTT subscriber as P1. Keep **Arrow IPC over HTTP** for bulk ingest and query results; full Flight only on the cloud build (feature flag, to keep the Pi binary small). **Avoid** a custom binary protocol like TritanDB's ZeroMQ+protobuf as the primary interface.

## See also
[[ring-buffer-ingestion]] · [[disruptor-ingest-pipeline]] · [[edge-cloud-sync]] · [[high-cardinality]] · [[prometheus-tsdb]] · [[lightweight-systems-landscape]]

## References
- Prometheus Remote-Write spec: https://prometheus.io/docs/specs/prw/ ; RW 1.0 vs 2.0 guide: https://oneuptime.com/blog/post/2026-08-03-prometheus-remote-write-1-vs-2-migration/view
- InfluxDB line protocol: https://docs.influxdata.com/influxdb3/clustered/reference/syntax/line-protocol/
- OTel metrics data model: https://opentelemetry.io/docs/specs/otel/metrics/data-model/
- GreptimeDB ingestion protocol benchmark (vendor): https://greptime.com/blogs/2026-03-24-ingestion-protocol-benchmark
- MQTT 5 flow control: https://www.hivemq.com/blog/mqtt5-essentials-part12-flow-control/
- InfluxDB 3 FDAP (Flight, DataFusion, Arrow, Parquet): https://www.influxdata.com/blog/flight-datafusion-arrow-parquet-fdap-architecture-influxdb/
