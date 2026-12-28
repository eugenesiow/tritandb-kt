---
title: Downsampling, rollups and retention tiers
type: concept
tags: [pre-aggregation, rollups, downsampling, retention, continuous-aggregates]
sources: [https://docs.timescale.com/use-timescale/latest/continuous-aggregates/about-continuous-aggregates, https://www.tigerdata.com/docs/learn/continuous-aggregates/hierarchical-continuous-aggregates, https://docs.victoriametrics.com/victoriametrics/stream-aggregation/, https://docs.influxdata.com/influxdb3/core/plugins/]
updated: 2026-12-28
---

# Downsampling, rollups and retention tiers

**TL;DR.** Rollups store pre-computed aggregates at coarser resolutions (1 m, 1 h, 1 d) so that long-range queries and dashboards don't scan raw data. Retention tiers then delete raw data after N days but keep rollups longer. Industry practice in 2026: **TimescaleDB continuous aggregates** (incremental materialised views, hierarchical since 2.9, real-time union with raw data now opt-in), **VictoriaMetrics stream aggregation** (aggregate before storage), **Prometheus recording rules and Thanos/Mimir compactor downsampling** (5 m and 1 h), and **InfluxDB 3 Python processing-engine plugins** (replacing 1.x continuous queries and 2.x Flux tasks). For a lightweight TSDB, the cheapest rollup is the **block summary itself** ([[zone-maps]]). Add **calendar-aligned rollup tiers** only for (a) data that outlives raw retention and (b) `time_bucket` queries that would otherwise touch thousands of blocks.

## Approaches compared
| System | Mechanism | Freshness | Notes |
|---|---|---|---|
| TimescaleDB continuous aggregates | Materialised hypertable refreshed by policy over invalidated ranges; `time_bucket` GROUP BY | **Real-time mode** unions materialised and raw data. **Disabled by default since v2.13** (enabled v1.7–2.12) | Hierarchical CAggs (2.9+): a daily CAgg over an hourly one. Not all aggregates stack correctly, so use Toolkit two-step aggregates ([docs](https://www.tigerdata.com/docs/learn/continuous-aggregates/hierarchical-continuous-aggregates)) |
| VictoriaMetrics stream aggregation | vmagent or single node aggregates incoming samples by interval and labels *before* writing. Outputs include `total`, `increase`, `avg`, `quantiles(...)` | At ingest | Can replace recording rules. Multi-level downsampling (`-downsampling.period=30d:5m,…`) is Enterprise ([docs](https://docs.victoriametrics.com/victoriametrics/stream-aggregation/)) |
| Prometheus recording rules | A PromQL expression evaluated each interval, result written as a new series | Rule interval | Simple, but computes even if nobody queries |
| Thanos / Mimir compactor | Downsamples blocks to 5 m and 1 h, keeping count/sum/min/max/counter per window | Batch, hours later | Same mergeable set as [[zone-maps]] |
| InfluxDB 1.x continuous queries → 3.x plugins | CQs (InfluxQL) → Flux tasks (2.x, maintenance mode) → Python plugins on WAL-flush or schedule triggers (3.x) | Trigger-driven | [[continuous-queries]] |
| Apache IoTDB | Aggregates from TsFile chunk and page statistics; no separate rollup needed for many queries | Immediate | [[rui-2024-m4-lsm]] |

## Design rules
1. **Store mergeable partials, not final values.** Keep `(count, sum, min, max, first, last, integral, sketch)`, not `avg` or `p99`. Partials can be re-rolled into coarser tiers and merged with fresh raw data ("real-time aggregation"). TimescaleDB learned this the hard way. Its Toolkit "two-step aggregates" exist precisely because stacking `avg` or percentiles is wrong ([docs](https://www.tigerdata.com/docs/learn/continuous-aggregates/hierarchical-continuous-aggregates)).
2. **Align tiers to calendar buckets and to block cuts**, so a bucket never straddles a block ([[zone-maps]]). Time-zone-aware day buckets need care (TimescaleDB `time_bucket(..., timezone)`).
3. **Real-time by default.** Answer from `rollup ∪ summaries(unrolled blocks) ∪ decode(edge blocks)`. This is TritanDB's block-index algorithm extended with one more tier.
4. **Handle late data.** Out-of-order writes ([[quantum-reordering-buffer]]) must invalidate the affected rollup bucket, using an invalidation log as TimescaleDB does.
5. **Downsampling for display is different.** Use [[m4-aggregation]] or LTTB at query time, not stored rollups.

## Relevance to a lightweight TSDB
**Adopt** block summaries as tier 0. **Add** at most two calendar tiers (e.g. 1 h and 1 d) maintained incrementally at block flush, with per-tier retention. **Avoid** a general materialised-view engine. A fixed rollup schema (the mergeable stats of every field) covers ~90% of dashboard needs with no user configuration. Expose it through `time_bucket` in SQL so the planner picks the tier automatically.

## See also
[[zone-maps]] · [[aggregate-trees]] · [[continuous-queries]] · [[m4-aggregation]] · [[sketches]] · [[time-weighted-aggregation]] · [[timescaledb]] · [[prometheus-tsdb]] · [[time-series-sql-extensions]] · [[query-and-indexing-landscape]]

## References
- TimescaleDB continuous aggregates: https://docs.timescale.com/use-timescale/latest/continuous-aggregates/about-continuous-aggregates
- Hierarchical continuous aggregates: https://www.tigerdata.com/docs/learn/continuous-aggregates/hierarchical-continuous-aggregates
- VictoriaMetrics stream aggregation: https://docs.victoriametrics.com/victoriametrics/stream-aggregation/
- InfluxDB 3 processing engine: https://docs.influxdata.com/influxdb3/core/plugins/
- Thanos downsampling: https://thanos.io/tip/components/compact.md/#downsampling
