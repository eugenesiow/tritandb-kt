---
title: Continuous queries and streaming over time series
type: concept
tags: [streaming, continuous-queries, recording-rules, stream-aggregation, triggers, rollups]
sources: [https://docs.victoriametrics.com/victoriametrics/stream-aggregation/, https://docs.influxdata.com/influxdb3/core/plugins/, https://docs.influxdata.com/flux/v0/future-of-flux/, https://docs.timescale.com/use-timescale/latest/continuous-aggregates/about-continuous-aggregates, https://risingwave.com/blog/risingwave-vs-arroyo-rust-stream-processors/]
updated: 2026-12-28
---

# Continuous queries and streaming

**TL;DR.** A continuous query (CQ) runs incrementally as data arrives or on a schedule. It writes derived series (rollups, alerts, features) instead of answering ad hoc. TSDBs implement this in four ways: **ingest-time stream aggregation** (VictoriaMetrics vmagent), **scheduled re-evaluation** (Prometheus recording and alerting rules; InfluxDB 1.x CQs), **incremental materialised views** (TimescaleDB continuous aggregates; RisingWave/Materialize as streaming DBs), and **embedded triggers/plugins** (InfluxDB 3 Python processing engine on WAL flush or schedule). External stream processors (Flink, Arroyo, now Cloudflare-owned, and RisingWave) are heavy for an edge box. For a lightweight TSDB, the sweet spot is **ingest-path hooks on the block-flush event**: incremental rollups plus a few windowed alert rules, with mergeable state ([[zone-maps]]). Do not build a general streaming SQL engine.

## Approaches
| Approach | Example | When it runs | State | Late data |
|---|---|---|---|---|
| Ingest-time aggregation | VictoriaMetrics stream aggregation: `interval: 1m`, outputs `total`, `increase`, `avg`, `quantiles`, dedup; can replace recording rules ([docs](https://docs.victoriametrics.com/victoriametrics/stream-aggregation/)) | Per sample, flush per interval | In-memory per interval | Dropped or approximated after flush |
| Scheduled re-query | Prometheus recording rules; InfluxDB 1.x CQs | Every N s | None (recomputes) | Re-evaluation window |
| Incremental materialised view | TimescaleDB CAggs (invalidation log, refresh policy, optional real-time union) ([docs](https://docs.timescale.com/use-timescale/latest/continuous-aggregates/about-continuous-aggregates)) | Policy-driven | Materialised table | Invalidation, then re-refresh |
| Embedded triggers | InfluxDB 3 processing engine: WAL-flush, schedule (cron) and HTTP triggers running Python ([docs](https://docs.influxdata.com/influxdb3/core/plugins/)) | On flush or schedule | User-managed | User-managed |
| Streaming DB / engine | RisingWave (Postgres wire, MVs), Arroyo (DataFusion-based, windows + watermarks), Flink | Continuous | Managed, checkpointed | Watermarks |

History: InfluxQL CQs (1.x) gave way to Flux tasks (2.x). Flux is now in maintenance mode and **Flux tasks cannot move to InfluxDB 3**, so they must be rewritten, e.g. as Python plugins ([Future of Flux](https://docs.influxdata.com/flux/v0/future-of-flux/)). Streaming-engine comparisons are mostly vendor-authored ([RisingWave vs Arroyo](https://risingwave.com/blog/risingwave-vs-arroyo-rust-stream-processors/)).

## Design for a lightweight TSDB
1. **Hook points**: `onSample` (cheap, in the ingest thread, e.g. the Disruptor consumer in [[disruptor-ingest-pipeline]]) and `onBlockFlush(seriesId, blockSummary)`. Block flush is ideal because the summary is already computed ([[zone-maps]]). Rollup tiers merge it in O(1).
2. **Rule language**: the SQL subset (`SELECT time_bucket('1m'), avg(v) … GROUP BY 1`) compiled to an incremental plan when every aggregate is mergeable. Reject non-mergeable rules or run them on a schedule.
3. **Late data**: the [[quantum-reordering-buffer]] defines the lateness bound. Rules emit after the QRB window closes, effectively a watermark. Data later than that invalidates the bucket for re-computation ([[out-of-order-ingestion]]).
4. **Alerts**: `WHEN avg(v) OVER 5m > x FOR 2m` with state = last N bucket summaries.
5. **Edge → cloud**: CQ output is a natural **downsampled stream to forward** upstream, cutting bandwidth.

## Relevance to a lightweight TSDB
**Adopt** flush-time incremental rollups and simple windowed rules with mergeable state. **Adapt** VictoriaMetrics' idea of aggregating *before* storage for very high-rate inputs (pre-aggregation drops raw resolution, so make it opt-in). **Avoid** a general streaming engine or an embedded Python VM in the core. Expose a plugin/UDF ABI instead.

## See also
[[downsampling-and-rollups]] · [[zone-maps]] · [[quantum-reordering-buffer]] · [[out-of-order-ingestion]] · [[disruptor-ingest-pipeline]] · [[in-database-forecasting]] · [[promql]] · [[query-and-indexing-landscape]]

## References
- VictoriaMetrics stream aggregation: https://docs.victoriametrics.com/victoriametrics/stream-aggregation/
- InfluxDB 3 processing engine: https://docs.influxdata.com/influxdb3/core/plugins/
- Future of Flux: https://docs.influxdata.com/flux/v0/future-of-flux/
- TimescaleDB continuous aggregates: https://docs.timescale.com/use-timescale/latest/continuous-aggregates/about-continuous-aggregates
- Prometheus recording rules: https://prometheus.io/docs/prometheus/latest/configuration/recording_rules/
