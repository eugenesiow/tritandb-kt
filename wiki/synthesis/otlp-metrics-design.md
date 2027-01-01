---
title: OTLP metrics in TritanDB (temporality, performance, recommendation)
type: synthesis
tags: [otlp, opentelemetry, temporality, ingestion, counters, histograms, design, plan]
sources: [ingestion-protocols, rebuild-plan, zone-maps, downsampling-and-rollups, https://opentelemetry.io/docs/specs/otel/metrics/data-model/, https://prometheus.io/docs/guides/opentelemetry/, https://github.com/prometheus/proposals/pull/48, https://docs.victoriametrics.com/victoriametrics/integrations/opentelemetry/, https://docs.greptime.com/user-guide/ingest-data/for-observability/opentelemetry/, https://www.elastic.co/docs/manage-data/data-store/data-streams/metric-temporality, https://clickhouse.com/docs/clickstack/ingesting-data/schemas, https://docs.datadoghq.com/opentelemetry/guide/otlp_delta_temporality/, https://docs.newrelic.com/docs/data-apis/understand-data/metric-data/cumulative-metrics/, https://community.dynatrace.com/t5/Troubleshooting/How-to-set-up-OpenTelemetry-metrics-with-delta-temporality/ta-p/269292, https://grafana.com/blog/opentelemetry-metrics-a-guide-to-delta-vs-cumulative-temporality-trade-offs/]
updated: 2027-01-01
---

# OTLP metrics in TritanDB

**TL;DR.** OpenTelemetry sums and histograms come in two *temporalities*:
- **Cumulative:** a running total since a start time, like a Prometheus counter.
- **Delta:** the change since the previous report.

Backends split three ways:
- **Convert at ingest.** Prometheus and Mimir, by default through the Collector's `deltatocumulative` processor; New Relic converts cumulative to delta.
- **Store as-is and make queries temporality-aware.** Elasticsearch 9.5, GreptimeDB, VictoriaMetrics ≥ 1.132, ClickHouse, and Prometheus's experimental native delta mode.
- **Accept only one.** Dynatrace rejects cumulative; Prometheus-compatible modes reject delta.

**Recommendation for TritanDB: store both as-is, with no conversion state at ingest.**
- Temporality becomes part of a series' identity, and the start time is kept as a column.
- Increase and rate are computed at query time, in a temporality-aware way.

This fits TritanDB's design: a stateless single-writer ingest path, out-of-order tolerance, and summaries per block. For delta series it is also a performance *win*: `increase` over any whole block is the block's stored `sum`, so delta rates over settled data need no disk reads.

Transport: OTLP over HTTP (protobuf and JSON), with no gRPC in the default build. For OpenTelemetry users, resource-attribute cardinality is the main performance risk, so follow the Prometheus convention: promote a few attributes to tags and keep the rest in a `target_info` table.

## 1. Temporality: what it is and why it matters
| | Cumulative | Delta |
|---|---|---|
| A point carries | The total over `(start_time, time]`, with `start_time` fixed until a reset | The change over `(start_time, time]`; consecutive intervals tile time |
| Who keeps state | **The sender** (the SDK keeps every series in memory) | Nobody; the sender forgets after each export |
| A lost export | Harmless: the next point still has the total | **That increase is lost** |
| Resets | A new `start_time` (exact), or a value decrease (Prometheus heuristic) | None |
| Increase over a range | `last − first`, plus corrections at resets | **The sum of the points** |
| Sensitive to | Restarts and multiple writers on one series | Duplicates and gaps; it needs a single writer per series |

Spec details that matter for storage ([OTel data model](https://opentelemetry.io/docs/specs/otel/metrics/data-model/)):
- `start_time_unix_nano` marks the last reset. When a sender loses cumulative state, it must reset the value and send a new start time. Prometheus does not use start time, so it misses a reset when the new value happens to be above the old one.
- Every stream must have a single writer. Identity is the resource, the instrumentation scope, the metric name and the attributes.
- Non-monotonic cumulative sums (UpDownCounters) behave like gauges. Non-monotonic delta sums are still deltas.

## 2. How other systems handle it
| System | Cumulative | Delta | Query side | Notes |
|---|---|---|---|---|
| **Prometheus 3** | Native | Two experimental flags: `otlp-deltatocumulative` (conversion via the embedded Collector processor) and `otlp-native-delta-ingestion` (stored as-is, type "unknown") | Use `sum_over_time` on native deltas, not `rate`. A proposal ([#48](https://github.com/prometheus/proposals/pull/48)) would merge the flags | [Prometheus OTel guide](https://prometheus.io/docs/guides/opentelemetry/) |
| **Mimir / Grafana Cloud** | Native | Convert first in the Collector or Alloy (`deltatocumulative`, experimental, which forgets streams after 5 min by default) | PromQL | The conversion needs every series' points to reach one Collector: stateful, hard to scale ([Grafana](https://grafana.com/blog/opentelemetry-metrics-a-guide-to-delta-vs-cumulative-temporality-trade-offs/)) |
| **VictoriaMetrics** | Native ("works best") | Stored as-is since v1.132.0; before that, **silently dropped** | `sum_over_time`, `rate_over_sum` | Its docs warn never to deduplicate or downsample delta series, because data is lost ([VM docs](https://docs.victoriametrics.com/victoriametrics/integrations/opentelemetry/)) |
| **GreptimeDB** | Native | As-is, tagged `otlp_aggregation_temporality="delta"` (legacy mode); rejected in Prometheus-compatible mode | **`increase` and `rate` are temporality-aware**: for deltas they sum the points | Temporality as a tag keeps the two kinds in separate series ([docs](https://docs.greptime.com/user-guide/ingest-data/for-observability/opentelemetry/)) |
| **Elasticsearch 9.5** | Native | Native, even under the same metric name | `RATE` takes differences of consecutive values for cumulative series and uses delta values directly | Temporality is a dimension; the two are stored and downsampled as separate series ([docs](https://www.elastic.co/docs/manage-data/data-store/data-streams/metric-temporality)) |
| **ClickHouse (ClickStack)** | Raw | Raw | The user's SQL | `otel_metrics_sum` stores `AggregationTemporality` and `IsMonotonic` columns per row; interpreting them is left to queries ([schema](https://clickhouse.com/docs/clickstack/ingesting-data/schemas)) |
| **Datadog** | Converted by differencing consecutive points; may drop points at startup | **Preferred** | — | Recommends `OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=delta` ([docs](https://docs.datadoghq.com/opentelemetry/guide/otlp_delta_temporality/)) |
| **New Relic** | Converted to delta (report at least every 5 min) | **Preferred** | — | "Generally a delta metrics system" ([docs](https://docs.newrelic.com/docs/data-apis/understand-data/metric-data/cumulative-metrics/)) |
| **Dynatrace** | **Rejected** with HTTP 400 | Required | — | Convert in the Collector ([community](https://community.dynatrace.com/t5/Troubleshooting/How-to-set-up-OpenTelemetry-metrics-with-delta-temporality/ta-p/269292)) |

**The trend:** newer and general-purpose engines (Elastic, GreptimeDB, VictoriaMetrics, ClickHouse) store both and handle temporality at query time, while Prometheus is moving the same way behind flags. Converting at ingest survives mainly where the query language assumes cumulative counters.

## 3. Ways to handle it in TritanDB
| Option | Ingest cost | Correctness risks | Query cost |
|---|---|---|---|
| A. Convert delta → cumulative at ingest | Running total per active series in server memory, plus expiry | Out-of-order or late deltas (which TritanDB accepts) arrive after the running sum has moved on, so stored values are wrong. A server restart loses the state unless it is logged | Same as Prometheus counters |
| B. Convert cumulative → delta at ingest | Last value per series | The first point after a start or restart is lost (Datadog's caveat). Out-of-order data gives wrong differences | Increase = sum, from summaries |
| **C. Store as-is; temporality-aware queries** | **None**: stateless, like line protocol | Needs the right identity (§4.1) | Delta: sum from summaries. Cumulative: reset-aware differences (§5.4) |
| D. Accept one temporality only | None | Pushes the conversion problem to every user's Collector | — |

**Choose C.** Options A and B add per-series state to a path that is deliberately stateless and single-threaded, and break exactly where TritanDB is strong: late and out-of-order data. Option D fails the "existing agents write without custom setup" goal from [[ingestion-protocols]].

## 4. Design (option C)
### 4.1 Data model and identity
- **Table** = the metric name, normalised per OTel's Prometheus compatibility rules, so OTLP and remote-write data line up (for example `http.server.duration` → `http_server_duration_seconds`).
- **Fields:**
  - `value` (f64, or i64 for integer sums).
  - `start_time` (i64, in database units). It is constant per stream until a reset, so it compresses to almost nothing.
  - Histograms add the fields in §4.3.
- **Tags** = the data point's attributes, the promoted resource attributes (§5.2), and one **reserved tag for temporality** (`__temporality__` = `delta` | `cumulative`, absent for gauges).
  - Putting temporality in the identity means a metric that switches (for example after an SDK configuration change) becomes two series and never mixes, as in Elasticsearch and GreptimeDB.
  - The monotonic flag goes in table metadata.
- **Duplicates.** TritanDB's last-write-wins merge at equal timestamps makes **retries idempotent** for both temporalities, which is good. Two *different* writers on one identity would overwrite each other's deltas. That breaks OTel's single-writer rule, and including `service.instance.id` in the identity (§5.2) prevents it.

### 4.2 Queries
- **PromQL:** `rate`, `increase` and `irate` dispatch on `__temporality__`:
  - **Cumulative:** standard Prometheus semantics, with resets taken from `start_time` changes (exact) and value decreases as a fallback.
  - **Delta:** `increase` is the sum of the points in the range, and `rate` is that sum divided by the range (GreptimeDB's definition). The VictoriaMetrics and Prometheus forms (`sum_over_time` and `rate_over_sum`) also work.
- **SQL:** add `increase(field)` and `rate(field)` aggregates with the same dispatch. Over buckets, `time_bucket` + `increase` is the natural "requests per hour" query.
- **Gauges and non-monotonic cumulative sums:** existing aggregates, unchanged.

### 4.3 Histograms
- **Explicit-bucket histograms: one wide row per point, not one series per bucket.**
  - The fields are `count`, `sum`, `min`, `max` and `b0…bN`, with the bucket bounds in table metadata. The data sheds Prometheus's series-per-bucket layout (one series for each `le`), so the timestamps are stored once and the series count is divided by the number of buckets.
  - A change in the bounds (rare) creates a new table version, through the existing `add_fields` mechanism.
  - Temporality applies to each bucket count, with the same dispatch as sums.
- **Exponential histograms:** a native histogram type (option A, decided 2026-12-30); options and trade-offs in §4.6.
- **Summaries** (legacy) are stored as quantile fields (`q0.5`, `q0.99`, …), plus count and sum.

### 4.4 Transport and protocol behaviour
- **OTLP over HTTP only:** `POST /v1/metrics`, with `application/x-protobuf` and `application/json` and gzip (already supported for line protocol). **No gRPC in the default build:** it needs HTTP/2 and in practice an async stack, which the dependency budget and binary-size rule exclude. Collectors and SDKs all support `http/protobuf`. gRPC can come later behind a feature flag if it is asked for.
- **Hand-written protobuf decoder,** like the existing remote-write decoder: no `prost` and no code generation. Decode straight into the interned compact batch that line protocol already uses.
- **gRPC later: three ways, none of which touch the core.**
  - **Now:** gRPC-only senders go through an OpenTelemetry Collector (OTLP/gRPC in, OTLP/HTTP out to TritanDB). This is standard practice and costs nothing. The OTel spec makes `http/protobuf` the default transport for SDKs, though some SDKs keep `grpc` as their default for backward compatibility (Go switched to HTTP in 2023), so this route will be needed.
  - **Option 1, an async listener behind a Cargo feature (`grpc`):** `tonic` + `tokio` on a current-thread runtime, in **one dedicated server thread**. It decodes requests and hands batches to the same bounded write queue the HTTP threads use. Async stays inside `tritan-server` and never reaches a core crate, which is what charter rule 2 allows ("async lives only in the server crate, if at all"). Cost: roughly 2–4 MB of binary (to be measured against the 15 MB budget) and five or six new dependencies to justify in `DEPENDENCIES.md`. It stays off by default.
  - **Option 2, hand-written synchronous HTTP/2:** gRPC is plain HTTP/2 with length-prefixed protobuf frames and trailers. A thread-per-connection HTTP/2 server for unary calls needs framing, HPACK header compression and flow control: about 1.5–2.5k lines with no new dependencies, in the same spirit as the hand-written HTTP/1.1 server. It is more work and more risk, but keeps the binary small and synchronous.
  - **Choose when demand appears:** option 1 if speed of delivery matters, option 2 if the size and dependency budgets matter more. Either way, the write queue, durability and responses are shared with OTLP over HTTP.
- **Spec-compliant responses:**
  - Partial success with `rejected_data_points` and a message.
  - 429 or 503 with `Retry-After` when the write queue is full, so clients retry. Retries are safe because of last-write-wins.
  - Acknowledge only after the configured durability point, the same as every other write path.

### 4.5 Naming and resource attributes: trade-offs
Prometheus-compatible naming (Prometheus 3's default `UnderscoreEscapingWithSuffixes`) plus `target_info`:

| | Gain | Cost |
|---|---|---|
| **Escaping and suffixes** (`http.server.request.duration` with unit `s` → `http_server_request_duration_seconds`; counters get `_total`) | OTLP and remote-write data land in the same tables. Existing PromQL, Grafana dashboards and alerts work unchanged. Unit and type suffixes keep apart two metrics that share a name but differ in type or unit | Names no longer match the OTel semantic conventions users read in their code. Escaping can collide (`a.b` and `a_b` become one table). Users searching for the dotted name won't find it |
| **No translation** (Prometheus' `NoTranslation`: UTF-8 names kept as sent) | OTel-native names, with no collisions from escaping | PromQL then needs quoted names (`{"http.server.request.duration"}`). Older dashboards and tools that expect Prometheus names don't match. Without suffixes, same-name metrics of different type or unit collide |
| **`target_info` + a few promoted attributes** | Low cardinality. Only `job` and `instance` multiply series. Resource attributes are stored once per change, not once per point | Filtering or grouping by a non-promoted attribute needs a join (`… * on (job, instance) group_left (k8s_namespace_name) target_info`), which is awkward to write and costs a join per query |
| **Promote everything** | Simple queries | Series explosion (pod UIDs, PIDs), long series keys, slower ingest, bigger postings |

**Decision (2026-12-30):** default to Prometheus-compatible escaping with suffixes, plus `target_info` and a small promotion list. Make three things configurable, mirroring Prometheus' own OTLP settings:
- the translation strategy, including `NoTranslation` (TritanDB's SQL already accepts quoted identifiers);
- the promotion list, which most deployments extend with `k8s.namespace.name`, `k8s.pod.name` or `deployment.environment`;
- an "ignore" list.

The original OTel name and unit are kept in table metadata, so tools can show them and a later version can resolve either name.

### 4.6 Exponential histograms: options and trade-offs
**What they are.**
- An exponential histogram has no bucket boundaries to configure. Boundaries are powers of `base = 2^(2^-scale)`, and bucket `i` covers `(base^i, base^(i+1)]`:
  - at scale 3, base ≈ 1.09, so each bucket is about 9% wide (around 4.5% worst-case relative error on a quantile);
  - at scale 0 the base is 2;
  - scales run from −10 to 20.
- A point carries the scale, a zero bucket (count and threshold), and for the positive and negative ranges an *offset* plus a dense array of counts, along with count, sum, min and max.
- SDKs start at a high scale and **halve the resolution (scale − 1) whenever the data's range needs more than the maximum bucket count** (160 by default). Two neighbouring buckets merge into one, so counts stay exact and only resolution is lost.
- Consequences: one series can change scale between points, and two histograms merge exactly only after both are brought to the lower scale.
- **Prometheus native histograms use the same scheme** (schemas −4 to 8), stable since Prometheus 3.8, and remote write 2.0 carries them. TritanDB's remote-write path currently *skips* them, so the same decision covers both inputs.

**Options:**

| Option | How | Gains | Costs | Who does this |
|---|---|---|---|---|
| **A. Native histogram type** | A new column type. In a block, a series' histograms are stored at one scale: **seal the block when the scale changes**, so nothing is ever downscaled. Bucket counts go into columns over the block's index range, compressed like other integer columns (mostly zeros and small deltas). The block summary is the merged histogram | **Exact.** Serves OTel exponential *and* Prometheus native histograms (remote write 2.0, and later scraping). `histogram_quantile`, `histogram_count`/`sum`/`fraction` and Grafana heatmaps work. Quantiles over settled data come from block summaries (merged histograms), so **no disk reads** | The largest piece of work on this page: a format change (a new column kind with variable bucket ranges), codec work, merge logic with downscaling for queries across blocks at different scales, new PromQL and SQL functions, and new output types (Arrow list or struct columns, a JSON shape). It also adds a fifth value type to the engine | Prometheus and Mimir (native histograms), Elasticsearch (an `exponential_histogram` field) |
| **B. Downscale at ingest to a fixed scale; store as wide rows** | Choose a scale per table (for example 3, which matches Prometheus' 1.1 bucket factor) and an index range. Downscale each point to it, and store bucket `i` as field `b<i>` (i64) next to count, sum, min and max, like explicit histograms (§4.3) | **Reuses everything:** fields, compression, block summaries (summed bucket counts give whole-block histograms from summaries for deltas) and `add_fields` when the range grows. Little new code | **Lossy and fixed:** precision is capped at the chosen scale, and values outside the range must widen the table (a schema change) or be clamped into the edge buckets. Rows can be wide: 8 decades at scale 3 is about 210 buckets, mostly zero, which compresses to almost nothing but costs CPU per column on decode. Prometheus native histograms would have to be converted the same way, losing their exactness | VictoriaMetrics: converts exponential histograms to its fixed log-bucket `vmrange` histograms (about 18 buckets per decade) |
| **C. Convert to classic explicit buckets** (`le` boundaries) | Choose fixed boundaries and re-bucket | The simplest option: existing `histogram_quantile` support | The worst precision: boundaries are guesses, and quantiles interpolate within wide buckets. Throws away the reason exponential histograms exist | Older backends |
| **D. Store the raw point** (a binary blob or arrays) | Keep the OTLP point as it is | Exact, cheap to ingest | Queries decode every point: no summaries, no merging in the engine | ClickHouse (`otel_metrics_exponential_histogram` with array columns) |

**Decision (owner, 2026-12-30): A, a native histogram type, delivered with OTLP in M6.** It also replaces the remote-write path's silent skipping of native histograms. The reasons:
- The Prometheus ecosystem is converging on this representation (native histograms are stable in Prometheus 3.8, supported by Grafana Cloud and AWS Managed Prometheus, and beta in Kubernetes 1.37). One type serves both protocols exactly.
- Sealing a block when the scale changes keeps storage exact and simple.
- Merged-histogram block summaries extend TritanDB's main advantage, answering from summaries, to quantiles.

**If A slips,** B is the stop-gap: quick to build and honest about its loss, provided the scale and range are explicit table settings, never silent. Whichever is chosen, do not drop histograms silently the way remote write does today. Count them and reject them visibly (OTLP partial success with `rejected_data_points`).

## 5. Performance considerations
1. **Ingest stays stateless.** Option C adds no per-series memory and no lookups beyond the existing series resolution. The cost per point is protobuf decoding plus the series lookup that line protocol already pays. *Measure:* OTLP throughput against line protocol on the same data. The target is within 1.5× per point, since OTLP is more verbose.
2. **Resource-attribute cardinality is the biggest risk.**
   - OTel resources carry dozens of attributes: `k8s.pod.uid`, `process.pid`, `host.id`, SDK versions and so on. Making them all tags multiplies series and makes every series key long.
   - **Default:** follow OTel's Prometheus compatibility spec, the same convention the remote-write route uses:
     - promote `service.name` (plus `service.namespace`) → `job`, and `service.instance.id` → `instance`;
     - promote a configurable allow-list on top;
     - write the full resource once per change into a `target_info` table.
   - Users join `target_info` when they need the other attributes.
3. **Series lookup per point.** OTLP repeats the resource and scope once per request, not once per point. Resolve the promoted resource tags once per resource block, then only hash each point's own attributes, reusing the interning added for line protocol (one compact batch per request).
4. **Compression.**
   - `start_time` is a constant run and almost free.
   - Delta counts are small integers, which FOR bit-packing handles well.
   - Cumulative counters are smooth and monotonic, which delta-of-delta and ALP handle well.
   - Wide histogram rows share one timestamp column across all buckets.
   - *Measure:* bytes per point against VictoriaMetrics on an OTel demo workload.
5. **Queries from summaries.**
   - **Delta:** increase over a block that is wholly in range is the block's existing `sum`, so whole-block delta rates need **no disk reads** (the same fast path as `sum`).
   - **Cumulative:** a block's `first` and `last` are not enough, because a reset inside the block hides increase. Add one summary value per counter field, the **reset-adjusted increase** within the block (8 bytes per field per block). Increase over a range then sums the block increases and adds the boundary differences between blocks (reset-aware), which also comes from summaries.
   - *Decide by measurement:* compute that value for every numeric field, or only for fields marked as monotonic counters (cheaper encoding).
6. **Rollups and compaction must respect temporality** (M6, [[downsampling-and-rollups]]). Delta rollups *sum*; cumulative rollups keep `last` plus the reset-adjusted increase. Neither is ever deduplicated by value, following VictoriaMetrics' warning. Day-close compaction already merges by timestamp under last-write-wins, which is safe for both.
7. **Request size and memory.** Bound decoded batches by the existing `--max-body-mb` and the write queue. OTLP batches from the Collector are usually 8,192 points (its batch processor default), which is comfortable.

## 6. Recommendation
1. **Store both temporalities as-is.** Never convert at ingest; record temporality in the identity and `start_time` as a column.
2. **Make `rate` and `increase` temporality-aware** in PromQL and SQL, using exact resets from `start_time`. Also support `sum_over_time` and `rate_over_sum`, so queries move over from Prometheus and VictoriaMetrics unchanged.
3. **OTLP over HTTP (protobuf and JSON, gzip) at `/v1/metrics`,** decoded by hand, with no gRPC by default. Partial-success responses and retryable status codes follow the spec.
4. **Use Prometheus-compatible naming and `target_info`,** so OTLP and remote-write data are the same tables and the same queries.
5. **Store explicit-bucket histograms as wide rows.** Defer exponential histograms to a native-histogram decision.
6. **Add a reset-adjusted increase summary for counters,** so cumulative rates are answered from summaries the way delta rates already are.
7. **Advice to users:**
   - Both temporalities work natively; keep the SDK default (cumulative).
   - Switch to delta (`OTEL_EXPORTER_OTLP_METRICS_TEMPORALITY_PREFERENCE=delta`) for very high cardinality, short-lived processes or serverless functions, where holding cumulative state in the SDK is costly.
   - Never put a `deltatocumulative` Collector in front of TritanDB.
8. **Milestone.** OTLP stays in M6 (v0.3). Two pieces are cheap to pull into M5 if wanted, because the remote-write path benefits too: the temporality-aware `increase`/`rate` in SQL, and the reset-adjusted counter summary. Prometheus remote write 2.0 carries a created timestamp, which plays the same role as `start_time`.

**Decisions (owner, 2026-12-30):**
- Recommendations 1, 2, 3, 5 and 7 are accepted.
- gRPC comes later, with the options in §4.4.
- Naming follows §4.5.
- The SQL `increase`/`rate` and the reset-adjusted counter summary move into **M5** (see [[rebuild-plan]]).
- Exponential histograms: **option A**, a native histogram type shared with Prometheus native histograms (§4.6).

**Gate (proposed):**
- An OTel demo workload (a Collector with host metrics, plus an SDK app in each temporality) ingests end to end, and PromQL `rate` gives the same answers for its delta and cumulative copies.
- Answers match VictoriaMetrics ≥ 1.132 on the cumulative copy.
- Delta `increase` over settled data does no disk reads.
- Ingest throughput is within 1.5× of line protocol per point.
- Measure the size of a wide histogram against the series-per-bucket layout.

## 7. Implementation (2027-01-01, branch `feat/otlp`)
Built in `crates/tritan-server/src/otlp.rs`, with PromQL changes in `prom/eval.rs`; tests in `crates/tritan-server/tests/otlp.rs`.

- **Built:** `POST /v1/metrics` and Prometheus' path `/api/v1/otlp/v1/metrics`, protobuf and JSON, gzip, hand-written decoders (no new dependencies). Gauges, sums, explicit histograms and summaries. Prometheus naming (`UnderscoreEscapingWithSuffixes`, checked against `prometheus/otlptranslator`) or `--otlp-translation none`. `job`/`instance`, `target_info` and `--otlp-promote`. Partial success with `rejected_data_points`, 429 + `Retry-After`, errors as `google.rpc.Status`. "No recorded value" points become stale markers.
- **Queries:** `rate`, `increase` and `irate` sum delta points (GreptimeDB's definition; no extrapolation). Wide rows are read as `<name>_bucket{le}` and `<name>{quantile}`, and matchers on `le`/`quantile` pick fields, so `histogram_quantile` works unchanged. `start_time` is hidden from metric listings.
- **Departures from §4, and why:**
  - Only **delta** streams are tagged (`__temporality__="delta"`). Cumulative streams carry no tag, so they are exactly the series remote write stores, and Prometheus queries and dashboards see no new label.
  - Monotonic sums gain `_total` **in both temporalities** (Prometheus adds it only to cumulative ones), so a delta and a cumulative copy share one table.
  - `value` is always f64, even for integer sums, so OTLP and remote-write data never conflict on the field's type.
  - Bucket bounds and quantiles live in **field names** (`le_0.5`, `quantile_0.99`), not table metadata: the catalog has no metadata, and schema-on-write adds fields when bounds change.
- **Measured (laptop, 100 hosts × 10 gauges, 4 clients):** OTLP protobuf 3.2–3.4M values/s, 42 bytes/value on the wire. Line protocol with one value per line (the same series shape) 2.7–2.8M values/s, 89 bytes/value. Line protocol with 10 fields per line 15M values/s: that is the denser row model, not faster parsing. The gate "within 1.5× of line protocol per point" is met.
- **Exact resets (same day):** `rate`, `increase` and `irate` read `start_time` with the counter and count a changed start time as a reset, as well as a value decrease. A test restarts a counter that climbs past its old value between reports: the value rule alone undercounts it (108 against 228).
- **End to end with a real Collector (2027-01-01, `bench/otel/run.sh`):** `otelcol-contrib` 0.167.0 on macOS sent host metrics and its own Prometheus metrics twice for about an hour: cumulative over protobuf, and delta (through `cumulativetodelta`) over JSON. 8.7k points in the first 90 s, none refused, no Collector errors. Over every 30 s window, the delta sum equalled the exact change of the cumulative copy (difference 0). PromQL agreed exactly for histogram quantiles and paging counters, and to 0.004% for a steady counter's `rate[30s]`. Bursty network bytes differed by up to 60% over 30 s and 13% over 5 min: that is Prometheus' extrapolation on the cumulative side (25 s of samples stretched to 30 s), reproduced on purpose, against exact sums on the delta side. A laptop sleep also showed that a delta point after a gap covers the whole gap, so windows overlapping it disagree until the gap leaves the window.
- **SQL counters (same day):** `increase`/`rate` in SQL with the delta dispatch, answered from a new per-block summary value (block format 2). Details in [[rebuild-plan]] M5.
- **Native histograms, stage 1: storage (2027-01-01).** A fifth column type, `Histogram` (type 5, in block format 2, which is still unreleased, so no further bump). One value is a whole exponential histogram: scale, count, sum, min, max, zero threshold and count, and positive and negative buckets (offset plus dense counts) in OpenTelemetry's index convention (Prometheus' index is ours plus one, converted at ingest). Departures from §4.6:
  - **No sealing on scale change.** Bucket counts are stored as the difference from the previous row's count for the same bucket when the scale is unchanged, otherwise from zero, so a scale change costs one uncompressed row, not a new block.
  - **The block summary is fixed-size, not a merged histogram:** count and sum totals (the increase of a delta series), reset-adjusted increases of count and sum (a fall in count is a reset), first and last count and sum, and min and max. Summaries stay `Copy` and constant-size in the index. Quantiles over whole blocks therefore decode the block for now; merged-histogram summaries can come later if measurements call for them.
  - Measured (cumulative stream, 40 live buckets, 100 observations a step): **40 B/row, against 91 B/row for the same data as wide float columns** (raw: 336). Encode plus decode runs at 1.25M rows/s (about 50M bucket counts/s), against 1.75M for the wide layout. The gap is one allocation per row on decode.
  - Plumbing: WAL tag 6, the write buffer, raw reads, query arrays, and output as a JSON object (`{"count", "sum", "min", "max", "scale", "zero_threshold", "zero_count", "positive": {"offset", "counts"}, "negative"}`), which CSV, Arrow and the bindings carry as text for now. Tests: block round trips with random histogram streams (resets, scale changes, stale markers, extreme values), brute-force summaries, append against compute, bit flips and garbage, WAL round trips, and the crash-simulation test with histogram fields.
- **Native histograms, stage 2: ingest (2027-01-01).** OTLP exponential histograms write one `value` field of the histogram type plus `start_time`, with the delta tag as for other delta streams; a "no recorded value" point is a stale histogram (the stale NaN in `sum`, Prometheus' convention). Prometheus native histograms from remote write 1.0 (`TimeSeries.histograms` = 4) and 2.0 (= 3, with `start_timestamp` = 17 going to `start_time`): spans and deltas become dense buckets, the index shifted by one (Prometheus' bucket `i` is `(base^(i−1), base^i]`). Float histograms are stored when every count is a whole number. Custom-bucket histograms (schema −53) and fractional counts are skipped, not fatal (a 400 would make Prometheus drop the batch's good samples), counted in `tritan_ingest_rejected_points_total` and left out of 2.0's `Histograms-Written` header. Remote read does not return histograms yet. Stale histograms print as null.
- **Native histograms, stage 3: PromQL (2027-01-01).** Query-time histograms carry float counts (`FloatHistogram` in `tritan-format/src/histogram.rs`, moved there from the server so SQL shares it): adding brings both to the coarser scale and the wider zero bucket (buckets wholly inside it move into it), which is exact for the scale and Prometheus' rule for the zero bucket. A contained evaluator path serves `histogram_quantile`/`_count`/`_sum`/`_avg`/`_fraction` over a histogram selector, its `rate`/`increase`, and `sum [by|without]` of those, rather than making every operator histogram-aware (series values stay `Option<f64>`); other operators on histograms give nothing. Cumulative `rate`/`increase` take last − first plus the value before each reset (a fall in count or a new `start_time`) and Prometheus' extrapolation factor, computed on the count; delta series sum their points. Quantiles and fractions interpolate exponentially within buckets, linearly in the zero bucket (which starts at 0 when there are no negative buckets). Results that are histograms answer in Prometheus' `histogram`/`histograms` JSON (`[rule, lower, upper, count]` buckets) for Grafana heatmaps. Tested end to end: delta, cumulative and restarted cumulative copies give the same increase (24), quantile (2^1.5), fraction, sum and average; mutation checks of the reset and extrapolation steps fail the test; Prometheus' bucket boundaries checked through `histogram_quantile(1, …)` on remote-written data.
- **Native histograms, stage 4: the rest of the functions (2027-01-01).** PromQL gains `histogram_stddev`/`_stdvar` (from bucket midpoints, geometric as Prometheus does), `irate`, `avg`, `*` and `/` by a scalar, and `+`/`-` between histogram vectors with `on`/`ignoring` (no `group_left`). SQL, the query builder and both bindings gain `histogram_count`/`_sum`/`_avg`/`_quantile(q, f)`/`_fraction(lo, hi, f)` as aggregates: per bucket, a delta series adds its points; a cumulative series counts each change, or the later point alone after a reset (a fall in count or a new `start_time`); stale markers break the chain; groups merge. These decode blocks (summaries hold no buckets). Tested: delta and restarted cumulative copies give identical hourly counts, sums, averages and fractions; a restart whose count does not fall is caught by the start time; mutation checks of both reset rules fail the test.
- **End to end with native histograms (2027-01-01, `bench/otel/run.sh`):** the Collector also pushes its own telemetry to its OTLP receiver, with a view that makes `otelcol_processor_batch_batch_send_size` a base-2 exponential histogram, so both copies (cumulative and `cumulativetodelta`) carry native histograms from the same points. Over 38 minutes of data (the laptop slept through most of the run), SQL `histogram_count`, `histogram_sum` and `histogram_quantile(0.9)` per minute agreed exactly between the copies in every minute. PromQL agreed to 0.3% for the native p90 and 7.3% for `histogram_count(increase(…[1m]))`: Prometheus' extrapolation on the cumulative side, as for counters. 218k points, none refused.
- **0.3.1 work (2027-01-01):** remote read returns native histograms (float and histogram series merged in label order). The Python and Node writers take histogram values as a dict/object in the output JSON shape or as that JSON text, so results round-trip; one parser (`tritan_sql::histogram_from_json`, on the JSON reader moved down from the server) serves both. Columnar and Arrow writes take histograms too (owner accepted the API break in a patch release): `ColumnSlice::Histogram`, now `#[non_exhaustive]`, and in the bindings a string column for a histogram field is parsed as histogram JSON, so a query's Arrow result writes straight back.
- **Not yet:** merged-histogram block summaries; PromQL counters answered from summaries; the comparison with VictoriaMetrics on the cumulative copy (for the next AWS campaign).

## Relevance to a lightweight TSDB
- **Adopt:** store-as-is with temporality in the identity (Elasticsearch, GreptimeDB), exact resets from start time, OTLP over HTTP only, and Prometheus-compatible naming with `target_info`.
- **Adapt:** GreptimeDB's temporality-aware `rate` and `increase`, answered from block summaries; histograms as wide rows rather than series per bucket.
- **Avoid:** conversion at ingest (stateful, wrong under out-of-order data), silently dropping a temporality (VictoriaMetrics before 1.132), deduplicating or downsampling deltas by value, and promoting every resource attribute to a tag.

## See also
[[ingestion-protocols]] · [[rebuild-plan]] · [[zone-maps]] · [[downsampling-and-rollups]] · [[out-of-order-ingestion]] · [[victoriametrics]] · [[promql]]

## References
- OTel metrics data model (temporality, start time, single writer, resets): https://opentelemetry.io/docs/specs/otel/metrics/data-model/
- Prometheus OTel guide and delta flags: https://prometheus.io/docs/guides/opentelemetry/ ; proposal: https://github.com/prometheus/proposals/pull/48 ; native delta PR: https://github.com/prometheus/prometheus/pull/16360
- Grafana: delta vs cumulative trade-offs: https://grafana.com/blog/opentelemetry-metrics-a-guide-to-delta-vs-cumulative-temporality-trade-offs/ ; Alloy `deltatocumulative`: https://grafana.com/docs/alloy/latest/reference/components/otelcol/otelcol.processor.deltatocumulative/
- VictoriaMetrics OpenTelemetry integration: https://docs.victoriametrics.com/victoriametrics/integrations/opentelemetry/
- GreptimeDB OTLP: https://docs.greptime.com/user-guide/ingest-data/for-observability/opentelemetry/
- Elasticsearch metric temporality: https://www.elastic.co/docs/manage-data/data-store/data-streams/metric-temporality ; https://www.elastic.co/search-labs/blog/otel-metrics-cumulative-delta-elasticsearch
- ClickStack schemas: https://clickhouse.com/docs/clickstack/ingesting-data/schemas
- Vendors (reported behaviour): Datadog https://docs.datadoghq.com/opentelemetry/guide/otlp_delta_temporality/ ; New Relic https://docs.newrelic.com/docs/data-apis/understand-data/metric-data/cumulative-metrics/ ; Dynatrace https://community.dynatrace.com/t5/Troubleshooting/How-to-set-up-OpenTelemetry-metrics-with-delta-temporality/ta-p/269292
