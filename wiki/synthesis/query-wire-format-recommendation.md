---
title: Query wire format recommendation for a lightweight TSDB (edge and cloud)
type: synthesis
tags: [query-results, wire-protocol, design-decision, arrow, json, postgres-wire, prometheus, grafana, edge, cloud]
sources: [query-wire-formats, arrow-flight, postgres-wire-protocol, prometheus-query-api, raasveldt-2017-client-protocols, wang-2022-connectorx]
updated: 2026-12-28
---

# Query wire format recommendation

**TL;DR.** Use **one HTTP server with content negotiation and three result encodings**, plus two optional protocols. (1) **JSON**: the Prometheus `/api/v1/query(_range)` format for PromQL, and row JSON / **JSON-lines** for SQL. It covers dashboards, alerts and small aggregates, which are the large majority of queries. (2) **Arrow IPC stream** (`application/vnd.apache.arrow.stream`) for large raw scans and analytics clients. It is columnar, streamed in batches of about 1 MB, and LZ4- or zstd-compressed by negotiation. (3) **CSV** for humans and spreadsheets. Then add a **pgwire subset** for BI tools and Grafana's PostgreSQL data source (P2), and **Flight SQL** on the cloud profile only (P3, gRPC is heavy). For edge→cloud sync and federation, **stream sealed compressed blocks verbatim** with CRC framing, the Prometheus `STREAMED_XOR_CHUNKS` idea. Never decode and re-encode. This follows the evidence: row and text protocols spend 10–60× longer than the raw transfer ([[raasveldt-2017-client-protocols]]), client decode dominates ([[wang-2022-connectorx]]), and the industry converged on Arrow for bulk results and JSON for dashboards ([[query-wire-formats]]).

## Decision: result size and client decide the format
| Query shape | Typical size | Format | Why |
|---|---|---|---|
| Dashboard panel (`time_bucket`, [[m4-aggregation]]-reduced, ≤ ~4×width points per series) | 1–100 KB | **Prometheus JSON** (PromQL) or **row JSON** (SQL) | Grafana reads it natively. Decode cost is negligible at this size. Debuggable with curl |
| Alert/rule evaluation, `last()`, single aggregates | < 1 KB | JSON | Same |
| Raw range scan, export, ML/notebook pull | MB–GB | **Arrow IPC stream** (chunked HTTP). zstd on slow links, LZ4 on LAN, none on localhost | Zero-parse for pandas, Polars and DuckDB. Bounded memory. 5–100× over row protocols in vendor tests ([[arrow-flight]]) |
| Same, but the client is a shell or spreadsheet | any | **JSONL** or **CSV**, streamed, with HTTP gzip | Universality. JSONL streams line by line (InfluxDB 3 recommends it for large results) |
| BI tool, psql, Grafana PostgreSQL data source | any | **pgwire** (binary results, portal row limits) | Driver ecosystem |
| JDBC/ODBC/ADBC at scale, distributed fetch | GB+ | **Flight SQL** (cloud only) | Standard drivers; parallel endpoints |
| TSDB↔TSDB: edge→cloud sync, federation, replica catch-up | MB–GB | **Raw sealed blocks** (our own block format) in CRC-framed ~1 MB messages; optionally Prometheus remote read with XOR chunks | Zero server CPU. About 1–2 B/sample. Prometheus saw memory drop from about 2.5 GB to about 50 MB and latency fall 2.5–4× ([[prometheus-query-api]]) |

## Phasing
| Phase | Edge profile (Pi, small static binary) | Cloud profile |
|---|---|---|
| **P1** | HTTP/1.1 server: `/api/v1/query`, `/query_range`, `/series`, `/labels` (Prometheus JSON); `/api/v1/sql?format=json\|jsonl\|csv\|arrow` (or `Accept:` negotiation); HTTP gzip; chunked streaming everywhere | Same |
| **P2** | Arrow IPC buffer compression (LZ4 default, zstd for uplinks); raw-block streaming endpoint for [[edge-cloud-sync]]; optional pgwire (feature flag) | pgwire on by default; Parquet download (`format=parquet`) for exports |
| **P3** | none | **Flight SQL** (tonic) with multi-endpoint `FlightInfo` for distributed scans; Prometheus remote-read server (`STREAMED_XOR_CHUNKS` if blocks are Gorilla-compatible, else `SAMPLES`) |

## Implementation rules
1. **Stream, don't materialise.** Write each batch as the scan produces it. Size Arrow batches at 8k–64k rows or about 1 MB, the Raasveldt sweet spot. For JSON, write series by series with a streaming writer. This keeps peak RSS flat on a 1 GB Pi.
2. **Negotiate compression and never stack it.** Use either HTTP `Content-Encoding` (zstd > gzip) or Arrow IPC buffer codecs (`Accept: …; codecs="lz4, zstd"`). Browser clients need HTTP compression. No compression on localhost ([Arrow over HTTP guidance](https://apache.googlesource.com/arrow-experiments/+show/HEAD/http/get_compressed/README.md)).
3. **Cancel on disconnect.** Check the socket between batches and abort the scan. ClickHouse documents that it does *not* do this, and wastes resources as a result.
4. **Errors after the 200.** For JSONL, emit a final `{"error":…}` line. For Arrow over HTTP, use an HTTP trailer or a terminal error record. For pgwire, `ErrorResponse`. For Flight, gRPC status.
5. **Timestamps.** Binary formats use int64 with an explicit unit (Arrow `timestamp[ns, UTC]`, or `ms` when the series resolution allows). Prometheus JSON uses float seconds (inherent ms limit). SQL JSON uses epoch values with an `epoch=` parameter (InfluxDB-style) or RFC 3339.
6. **NaN ≠ null.** Use Arrow validity bitmaps and PG length −1 for gaps. JSON gets `null` for gaps and the strings `"NaN"`/`"+Inf"` where values must be exact (Prometheus convention).
7. **Return shapes Grafana likes.** Wide frames (one time column, N value columns) for series that share timestamps, which is the common IoT case ([[iot-data-characteristics]]). Long format otherwise. Prometheus JSON is converted to frames by Grafana itself.
8. **Pushdown before encoding.** The cheapest bytes are the ones not sent. Push `time_bucket`, M4 and LTTB reduction to the server so dashboards never pull raw ranges ([[m4-aggregation]], [[downsampling-and-rollups]]).

## Trade-offs and rejected options
| Option | Verdict | Reason |
|---|---|---|
| Custom binary protocol (TritanDB ZeroMQ + protobuf) | Reject | No clients. Per-row protobuf decoded 3× slower than a native layout ([[raasveldt-2017-client-protocols]]) |
| Flight SQL on the edge | Defer | gRPC/HTTP2 stack adds binary size and needs HTTP/2-capable proxies. Arrow over HTTP gives the same columnar payload without them |
| pgwire as the *primary* interface | Reject | Row framing, per-field lengths and `pg_catalog` emulation work. Keep it for compatibility |
| Native ClickHouse-style block protocol | Reject | Proprietary, needs custom drivers. Arrow IPC is the standardised equivalent |
| Parquet as a streaming result format | Reject (export only) | Footer-at-end, not streamable. Fine for downloads |
| MessagePack/CBOR instead of JSON | Not worth it | Smaller than JSON but still row-wise and parsed per value, with no Grafana or tool ecosystem. Arrow dominates for bulk and JSON for small results |

## Open questions
- Measure (our benchmark, to do): JSON vs Arrow vs Arrow+LZ4/zstd encode cost on a Pi 4/5 for 1M-point ranges, and the bytes over a 10 Mbit/s cellular-class link.
- Binary-size delta of tonic/Flight SQL vs arrow-ipc only in a musl aarch64 build.
- Should raw-block streaming expose Prometheus remote read directly? Only if blocks keep Gorilla XOR chunks; see [[compression-landscape]] on choosing ALP/Chimp instead.

## See also
[[query-wire-formats]] · [[arrow-flight]] · [[postgres-wire-protocol]] · [[prometheus-query-api]] · [[ingestion-protocols]] · [[edge-cloud-sync]] · [[lightweight-tsdb-blueprint]]

## References
- [[raasveldt-2017-client-protocols]] (chunk size, compression vs link speed, protobuf cost)
- [[wang-2022-connectorx]] (client-side decode dominates)
- Prometheus remote read streaming: https://prometheus.io/blog/2019/10/10/remote-read-meets-streaming/
- InfluxDB 3 query formats: https://docs.influxdata.com/influxdb3/core/query-data/execute-queries/influxdb-v3-api/
- ClickHouse HTTP (disconnect behaviour): https://clickhouse.com/docs/interfaces/http
- StarRocks Flight vs MySQL (vendor): https://docs.starrocks.io/docs/unloading/arrow_flight_best_practices/
- Arrow over HTTP compression: https://apache.googlesource.com/arrow-experiments/+show/HEAD/http/get_compressed/README.md
