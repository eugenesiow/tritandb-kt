---
title: The high-cardinality problem
type: concept
tags: [indexing, cardinality, churn, prometheus, influxdb, victoriametrics]
sources: [https://docs.victoriametrics.com/victoriametrics/faq/, https://clickhouse.com/blog/clickhouse-vs-promethous-high-cardinality-p1-understanding-the-problem, https://www.influxdata.com/blog/introducing-influxdb-3-0]
updated: 2026-12-28
---

# The high-cardinality problem

**TL;DR.** In a "series-per-tag-combination" TSDB (Prometheus, InfluxDB 1/2, VictoriaMetrics), every new combination of tag values creates a **new series**. Each series costs index entries, an in-memory head structure and its own compressed chunks. Labels such as `user_id`, `pod`, `uuid` or `url` multiply series. **Churn** (series constantly replaced by new ones) inflates the index even when the active count is stable. There are three families of fixes: (1) **bound the index in time**, (2) **don't make a series per combination**: store tags as ordinary columns in a sorted columnar table, (3) **pre-aggregate away** the offending labels. IoT data is flat and wide, so the right model is a **device/stream series with many fields**, not a series per field per tag. That model alone avoids most of the problem.

## Cost per active series (reported, varies widely)
| Estimate | Source |
|---|---|
| ~8 KiB RAM per active series (rule of thumb, Prometheus) | [prometheus-users thread](https://groups.google.com/g/prometheus-users/c/_yUpPWtFaQA) |
| ~3–4 KB per active head series | [Last9](https://last9.io/blog/high-cardinality-metrics-prometheus-clickhouse), [dev.to](https://dev.to/alexandrev/prometheus-scalability-high-cardinality-and-how-to-fix-it-441d) |
| VictoriaMetrics single node: up to 100 M active series, 2 M samples/s; claims 10× less RAM than InfluxDB (vendor) | [VM FAQ](https://docs.victoriametrics.com/victoriametrics/faq/) |
| VM indexdb can be **up to 2× the data size** with ~30–40 labels per series (Kubernetes) | [VM FAQ](https://docs.victoriametrics.com/victoriametrics/faq/) |

At ~4–8 KB per series, a Raspberry Pi with 1 GB RAM saturates at roughly 10⁵ active series. That is an order of magnitude above a typical edge deployment, but trivially exceeded if every field becomes its own series and labels carry IDs.

## Mitigations by system
| Approach | Who | Mechanism | Trade-off |
|---|---|---|---|
| Time-partitioned index | Prometheus (per 2 h block), VictoriaMetrics (per-day index) | Old series drop out of new blocks' indexes. Queries touch only the days they cover | Long-range queries merge many indexes. Index grows with churn × retention |
| No series index; columnar + sort key | InfluxDB 3 (Parquet/DataFusion), ClickHouse, QuestDB | Tags are columns. Data is sorted by `(series key, time)`. Min/max stats and a catalog prune files and row groups ([[zone-maps]]) | Point lookups by tag rely on sort order plus stats. Weaker for highly selective tag-only filters on unsorted keys |
| Stream aggregation / recording rules | VictoriaMetrics vmagent, Prometheus | Drop high-cardinality labels before storage ([[continuous-queries]]) | Loses the detail permanently |
| Limits and explorers | Mimir, VM cardinality explorer, `vmestimator` | Reject or alert on spikes | Operational, not structural |
| Exemplars / traces for IDs | OpenTelemetry | Keep per-request IDs out of metrics | Needs another store |

InfluxData markets InfluxDB 3 as having "no cardinality limits" (vendor claim; [InfluxDB 3.0 intro](https://www.influxdata.com/blog/introducing-influxdb-3-0)). ClickHouse makes the same structural argument against Prometheus ([ClickHouse blog](https://clickhouse.com/blog/clickhouse-vs-promethous-high-cardinality-p1-understanding-the-problem)).

## Relevance to a lightweight TSDB
- **Adopt the wide-row data model** from [[siow-2018-tritandb]]. One series per device or stream with N fields stored as columns in the same block. A device with 8 fields is then 1 series, not 8 (57% of IoT Things have ≥5 fields; [[iot-data-characteristics]]).
- **Treat tags as low-cardinality dictionary-encoded columns**, and index only tag keys that are declared "indexed" in the schema. Everything else is a filterable column with zone-map pruning.
- **Partition the [[inverted-index]] by time**, so churn is bounded by retention.
- Expose the **active series count** and **new series per hour** as built-in metrics. Optionally enforce a hard cap (a Pi-safe default of, say, 100 k).

## See also
[[inverted-index]] · [[roaring-bitmaps]] · [[zone-maps]] · [[downsampling-and-rollups]] · [[prometheus-tsdb]] · [[influxdb-3]] · [[questdb]] · [[clickhouse]] · [[query-and-indexing-landscape]]

## References
- VictoriaMetrics FAQ (high cardinality, churn, indexdb): https://docs.victoriametrics.com/victoriametrics/faq/
- ClickHouse vs Prometheus for high cardinality: https://clickhouse.com/blog/clickhouse-vs-promethous-high-cardinality-p1-understanding-the-problem
- InfluxDB 3.0 introduction: https://www.influxdata.com/blog/introducing-influxdb-3-0
- Prometheus RAM per series discussion: https://groups.google.com/g/prometheus-users/c/_yUpPWtFaQA
