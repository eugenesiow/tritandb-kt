---
title: Prometheus query API (HTTP JSON) and remote read (streamed XOR chunks)
type: concept
tags: [query-results, wire-protocol, prometheus, json, protobuf, remote-read, grafana, streaming]
sources: [https://prometheus.io/docs/prometheus/latest/querying/api/, https://prometheus.io/blog/2019/10/10/remote-read-meets-streaming/, https://prometheus.io/docs/prometheus/latest/querying/remote_read_api/, https://github.com/grafana/mimir/pull/4557]
updated: 2026-12-28
---

# Prometheus query API and remote read

**TL;DR.** Prometheus returns query results in two ways. (1) The **HTTP JSON API** (`/api/v1/query`, `/api/v1/query_range`) is the de facto metrics query interface. Grafana, Thanos, Mimir, [[victoriametrics]], [[greptimedb]] and many SaaS products speak it. Its envelope is simple, timestamps are **float seconds** and sample values are **quoted strings**, so that NaN and ±Inf survive JSON. It is easy to implement and universally consumed, but verbose and costly to decode for large ranges. (2) **Remote read** (`/api/v1/read`) is snappy-compressed protobuf. Since Prometheus 2.13 (2019) it can **stream the raw XOR-compressed TSDB chunks** (`STREAMED_XOR_CHUNKS`) in framed messages of about 1 MB each, without decoding them. That cut memory to about 50 MB per request and latency 2.5–4×. For a lightweight TSDB, (1) is a mandatory compatibility surface and (2) is the model for shipping large raw ranges cheaply: **send stored compressed chunks as they are**.

## 1. HTTP JSON query API
| Aspect | Behaviour | Source |
|---|---|---|
| Envelope | `{"status":"success"\|"error","data":{...},"warnings":[...],"infos":[...]}`. Errors add `errorType` and `error`, with HTTP 400/422/503 | [API docs](https://prometheus.io/docs/prometheus/latest/querying/api/) |
| `resultType` | `vector`, `matrix`, `scalar` or `string`. `query_range` always returns `matrix` | docs |
| Sample encoding | `[ 1435781451.781, "1" ]`: Unix **seconds as a float** (millisecond precision) and the value **as a string** because JSON lacks NaN/Inf | docs |
| Series | `{"metric":{labels…},"values":[[t,"v"],…]}`. Labels are repeated per series, and each sample is a 2-element array | docs |
| Native histograms | `histogram`/`histograms` keys with string `count`/`sum` and `buckets` as a list of `[boundary_rule, left, right, count]` arrays | docs |
| Request | GET, or POST form-encoded for long queries. `limit` caps series, `stats=true\|all` adds timings and samples | docs |
| Streaming | None: one JSON document per request, so the server materialises the full result | docs (no streaming mode described) |
| Alternative codecs | The Prometheus server added pluggable API codecs and Accept-header negotiation in 2023, but **JSON is the only documented codec** on the public endpoint | [commit note via search](https://forger.sitiv.fr/apitech/prometheus/commit/46a28899a0e86b4b073bb3172a2ac4013ba87807) |
| Protobuf in practice | **Grafana Mimir** uses protobuf between querier and query-frontend by default since 2.8 (2023). It reduces CPU, memory and bandwidth, and JSON could not carry native histograms | [Mimir PR #4557](https://github.com/grafana/mimir/pull/4557), [2.8 release](https://github.com/grafana/mimir/releases/tag/mimir-2.8.0) |

**Costs.** Every sample is about 20–30 bytes of JSON text (`[1700000000.123,"42.5"],`), versus 16 bytes raw (i64 + f64) and about 1–2 bytes in a Gorilla chunk ([[gorilla-xor-compression]]). The client parses a float from a string for every value. HTTP gzip recovers much of the size but none of the parse cost. (These per-sample sizes are our arithmetic, not a vendor figure.)

## 2. Remote read
| Aspect | `SAMPLES` (2017) | `STREAMED_XOR_CHUNKS` (2.13, Oct 2019) |
|---|---|---|
| Payload | One protobuf `ReadResponse` of decoded (i64 ms, f64) samples, snappy-compressed | A stream of `ChunkedReadResponse` frames, each with `ChunkedSeries` (labels + raw **XOR chunks** straight from the TSDB) |
| Framing | One message | `uvarint size` + `uint32 CRC32-Castagnoli` (big-endian) + protobuf. Frames are about 1 MB (`--storage.remote.read-max-bytes-in-frame`) |
| Memory | Up to about 2.5 GB on each side for 10k series × 8 h | About 50 MB per request, roughly constant in series and samples |
| CPU / latency | Baseline | About 2× less CPU. 8 h: 34.7 s → 8.2 s. 2 h: 10.9 s → 4.1 s |
| Negotiation | Default | Client sets `accepted_response_types = [STREAMED_XOR_CHUNKS]` |
Source: [Prometheus blog, 2019-10-10](https://prometheus.io/blog/2019/10/10/remote-read-meets-streaming/) (project benchmark). The remote-read API is "not currently considered part of the stable API" ([docs](https://prometheus.io/docs/prometheus/latest/querying/remote_read_api/)). Thanos sidecars are its main consumer.

**Why chunks win.** The server does no decode and no re-encode. The bytes on the wire are about 1–2 per sample. Series are streamed one after another, so memory is bounded by the frame size. The client needs a Gorilla decoder, but any Prometheus-ecosystem client already has one. The cost is that the format is tied to the storage codec. Clients that cannot decode XOR must fall back to `SAMPLES`.

## 3. How Grafana consumes it
Grafana's Prometheus data source runs in the Grafana **backend** (Go). It parses the JSON with a streaming parser and converts it to **data frames**, which are serialised to the browser as Arrow tables ([Grafana dataplane](https://grafana.com/developers/dataplane/dataframes)). A Prometheus-compatible TSDB therefore needs no Grafana plugin. The JSON → frame conversion happens on the Grafana server.

## Timestamps, NaN and nulls
- Timestamps are float seconds in the JSON API and int64 milliseconds in remote read. The API cannot carry sub-millisecond precision. That is fine for scrape metrics but lossy for high-rate IoT data.
- NaN/±Inf are representable (as strings), but **missing** is represented only by absence of the sample. There is no null. Prometheus staleness markers are a special NaN bit pattern internally and are not exposed.

## Relevance to a lightweight TSDB
- **Adopt** the JSON query API for PromQL (vector/matrix) as a P1 compatibility surface. Grafana, alerting tools and dashboards work with no plugin. Stream the JSON writer series by series instead of building a DOM, to keep Pi memory flat.
- **Adopt the idea, not the bytes,** of `STREAMED_XOR_CHUNKS` for edge→cloud sync and federation: ship sealed, compressed blocks verbatim with CRC framing ([[edge-cloud-sync]]). Implementing Prometheus remote read *server* side is cheap if storage uses Gorilla-compatible chunks. Otherwise send `SAMPLES`.
- **Avoid** making the Prometheus JSON format the general SQL result format: it has no columns, no types, no nulls and strings for numbers.

## See also
[[query-wire-formats]] · [[promql]] · [[prometheus-tsdb]] · [[arrow-flight]] · [[query-wire-format-recommendation]] · [[gorilla-xor-compression]] · [[victoriametrics]]

## References
- HTTP API: https://prometheus.io/docs/prometheus/latest/querying/api/
- Remote read meets streaming (2019): https://prometheus.io/blog/2019/10/10/remote-read-meets-streaming/
- Remote read API status: https://prometheus.io/docs/prometheus/latest/querying/remote_read_api/
- Mimir protobuf query results: https://github.com/grafana/mimir/pull/4557
- Grafana data frames / Arrow: https://grafana.com/developers/dataplane/dataframes
