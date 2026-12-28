---
title: Time-series SQL extensions (time_bucket, SAMPLE BY, ASOF JOIN, gap filling, LATEST ON)
type: concept
tags: [query-language, sql, time_bucket, asof-join, gap-filling, interpolation, locf, questdb, timescaledb, influxql, kql]
sources: [https://questdb.com/docs/concept/sql-extensions/, https://questdb.com/docs/query/sql/sample-by/, https://questdb.com/docs/query/sql/asof-join/, https://docs.timescale.com/api/latest/hyperfunctions/gapfilling-interpolation, https://duckdb.org/docs/current/guides/sql_features/asof_join, https://docs.influxdata.com/flux/v0/future-of-flux/, https://learn.microsoft.com/en-us/kusto/query/time-series-analysis]
updated: 2026-12-28
---

# Time-series SQL extensions

**TL;DR.** By 2026 the query-language war has largely been won by **SQL plus a small set of time-series extensions**. InfluxData put Flux into maintenance mode and does not support it in InfluxDB 3, recommending SQL or InfluxQL ([Future of Flux](https://docs.influxdata.com/flux/v0/future-of-flux/)). The extensions that matter, and that every serious engine now has in some form, are: **time bucketing** (`time_bucket`, `SAMPLE BY`, `date_bin`), **gap filling** (`time_bucket_gapfill`, `FILL(PREV|LINEAR|NULL|const)`), **interpolation** (`locf`, `interpolate`), **ASOF JOIN** (nearest-earlier match, optionally with tolerance), **latest-per-key** (`LATEST ON … PARTITION BY`, `DISTINCT ON`, `last()`), and **time-weighted aggregates**. [[promql]] remains the lingua franca for metrics. A lightweight TSDB should offer **SQL with these ~8 extensions**, plus an optional PromQL subset.

## Feature matrix
| Feature | TimescaleDB | QuestDB | DuckDB | InfluxDB 3 (SQL/InfluxQL) | ClickHouse | KQL (ADX) |
|---|---|---|---|---|---|---|
| Bucketing | `time_bucket(width, ts [, origin/tz])` | `SAMPLE BY 1h [ALIGN TO CALENDAR]` | `time_bucket()`, `date_trunc` | `date_bin()` / `DATE_BIN_GAPFILL`; InfluxQL `GROUP BY time()` | `toStartOfInterval` | `bin()`, `make-series … step` |
| Gap fill | `time_bucket_gapfill` | `FILL(NONE/NULL/PREV/LINEAR/const)`, `FROM … TO` for edges | via `generate_series` + join | `date_bin_gapfill` + `locf`/`interpolate` | `WITH FILL` | `make-series` default + `series_fill_*` |
| LOCF / linear interpolation | `locf()`, `interpolate()` (outer aggregate) | `FILL(PREV)`, `FILL(LINEAR)` | window `last_value(... IGNORE NULLS)` | `locf()`, `interpolate()` | `WITH FILL … INTERPOLATE` | `series_fill_forward`, `series_fill_linear` |
| ASOF JOIN | — (LATERAL) | `ASOF JOIN … [TOLERANCE]`, `LT JOIN`, `SPLICE JOIN` | `ASOF [LEFT] JOIN` | — | `ASOF JOIN` | — |
| Latest per key | `DISTINCT ON`, `last(v, ts)` | `LATEST ON ts PARTITION BY k` | `arg_max`, `QUALIFY` | `selector_last` | `argMax` | `arg_max()` |
| Time-weighted avg | Toolkit `time_weight('LOCF'|'Linear')` | — | — | — | — | — |
| Forecast | — (external) | — | — | Python plugins | — | `series_decompose_forecast` |

Sources: [QuestDB SQL extensions](https://questdb.com/docs/concept/sql-extensions/), [SAMPLE BY](https://questdb.com/docs/query/sql/sample-by/), [ASOF JOIN](https://questdb.com/docs/query/sql/asof-join/); [TimescaleDB gap filling](https://docs.timescale.com/api/latest/hyperfunctions/gapfilling-interpolation); [time_weight](https://docs.timescale.com/api/latest/hyperfunctions/time-weighted-averages); [DuckDB ASOF](https://duckdb.org/2023/09/15/asof-joins-fuzzy-temporal-lookups.html); [KQL time series](https://learn.microsoft.com/en-us/kusto/query/time-series-analysis). Some cells (ClickHouse, InfluxDB 3 details) are from general documentation knowledge and should be verified per version.

## Semantics worth getting right
- **Gap-fill scope.** QuestDB fills only *between* existing points unless `FROM … TO` is given, and `FILL(LINEAR)` is incompatible with `FROM-TO`. TimescaleDB's `locf` accepts an optional "prior value" subquery for the left edge. Edge handling is where users get surprised.
- **Order of nesting.** In TimescaleDB `locf(avg(v))`: aggregate first, then fill. Linear interpolation of *bucket aggregates* ≠ resampling of raw points. Eckner argues both bias analysis on unevenly spaced data ([[eckner-unevenly-spaced]], [[unevenly-spaced-time-series]]).
- **ASOF tolerance.** Without a tolerance, a sensor that died yesterday still "matches" today. QuestDB added `TOLERANCE` for this.
- **Physical order.** These operators are cheap only because data is **stored sorted by time** per partition (QuestDB notes this explicitly). ASOF becomes a merge join and LATEST ON reads backwards from the last block.
- **Calendar alignment and time zones** for day/month buckets (TimescaleDB `time_bucket(..., 'Europe/Berlin')`).

## Mapping onto block summaries
| Operator | Can be answered from [[zone-maps]]? |
|---|---|
| `time_bucket` + count/sum/min/max/avg | Yes for buckets that fully contain blocks; decode edges |
| `last()` / LATEST ON | Yes (`v_last`, `t_last` of the newest block) |
| `first()` | Yes (`v_first`) |
| LOCF fill for empty buckets | Yes (previous bucket's `v_last`) |
| Time-weighted avg | Yes, if the block stores an integral plus first/last ([[time-weighted-aggregation]]) |
| ASOF JOIN | Partly: block `t_first/t_last` locate the candidate block; decode one block per probe |
| Percentiles | Only with [[sketches]] |

## Relevance to a lightweight TSDB
**Adopt** a SQL surface with: `time_bucket(width, ts [, offset])`, `FILL(NULL|PREV|LINEAR|value)` (QuestDB's form is the most concise), `first/last/locf/interpolate`, `time_weight`, `ASOF JOIN … TOLERANCE`, `LATEST ON … PARTITION BY`, `m4()` ([[m4-aggregation]]) and `sma(τ)` / `ema(τ)` ([[eckner-unevenly-spaced]]). **Avoid** inventing a new language (Flux is the cautionary tale). Graph/SPARQL front-ends can still compile to the same operators ([[map-match-operate]], [[semantic-iot-models]]).

## See also
[[promql]] · [[m4-aggregation]] · [[time-weighted-aggregation]] · [[in-database-forecasting]] · [[map-match-operate]] · [[semantic-iot-models]] · [[questdb]] · [[timescaledb]] · [[duckdb]] · [[influxdb-3]] · [[query-and-indexing-landscape]]

## References
- QuestDB SQL extensions: https://questdb.com/docs/concept/sql-extensions/
- TimescaleDB gap filling: https://docs.timescale.com/api/latest/hyperfunctions/gapfilling-interpolation
- DuckDB AsOf joins: https://duckdb.org/2023/09/15/asof-joins-fuzzy-temporal-lookups.html
- Future of Flux: https://docs.influxdata.com/flux/v0/future-of-flux/
- KQL time-series analysis: https://learn.microsoft.com/en-us/kusto/query/time-series-analysis
