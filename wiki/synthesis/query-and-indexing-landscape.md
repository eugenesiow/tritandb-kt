---
title: Query and indexing landscape, and a recommended architecture for a lightweight TSDB
type: synthesis
tags: [synthesis, indexing, query-processing, analytics, architecture, blueprint]
sources: [siow-2018-tritandb, moerkotte-1998-sma, andersen-2016-btrdb, jugel-2014-m4, rui-2024-m4-lsm, ferragina-2020-pgm-index, masson-2019-ddsketch, eckner-unevenly-spaced, abadi-2006-compressed-execution, https://ganeshvernekar.com/blog/prometheus-tsdb-persistent-block-and-its-index/, https://docs.victoriametrics.com/victoriametrics/faq/, https://questdb.com/docs/concept/sql-extensions/, https://docs.influxdata.com/flux/v0/future-of-flux/]
updated: 2026-12-28
---

# Query and indexing landscape → recommended architecture

**TL;DR.** Across 2014–2026 research and industry, four ideas give almost all of the query performance a TSDB needs. (1) An **inverted index over tags**, time-partitioned to contain churn. (2) **Per-block mergeable summaries** (zone maps / SMAs) used to *answer*, not just prune, aggregates. (3) **Vector-at-a-time execution** over decoded block columns, with late materialisation. (4) A **SQL surface with ~8 time-series extensions** plus a PromQL compatibility subset. TritanDB already had (2) in embryonic form, and it was its biggest query win. It lacked (1), (3) and a mainstream (4). Learned indexes, full aggregate trees, compressed-domain operator zoos and streaming engines are **not** worth their complexity for a Pi-to-cloud TSDB. Forecasting should be a pluggable table function, with classical models built in and time-series foundation models (TSFMs) as optional plug-ins.

## 1. Comparison of approaches
### Series and tag indexing
| Approach | Exemplar | Strength | Weakness | Verdict |
|---|---|---|---|---|
| One file or key per series, lookup by name | TritanDB, OpenTSDB rowkeys | Trivial | No tag predicates; many small files (SRBench 4702 stations) | Replace |
| Inverted index, sorted postings, per block | Prometheus TSDB | Small, immutable, mmap-able, fast AND/OR/NOT | Global label churn → index per block | **Adopt** ([[inverted-index]]) |
| Inverted index, per-day mergeset | VictoriaMetrics | Bounded churn per day | Index can reach 2× data | Adapt (time-partitioned) |
| Tags as sorted columns + stats, no series index | InfluxDB 3, ClickHouse, QuestDB | "Unlimited" cardinality; one storage path | Tag-only selective lookups rely on sort order | Adopt for non-indexed tags ([[high-cardinality]]) |
| Roaring bitmaps for postings | Lucene, Druid, Pilosa | Dense-list ops | Overkill for small N | Optional container ([[roaring-bitmaps]]) |

### Time indexing and aggregates
| Approach | Exemplar | Gain | Cost | Verdict |
|---|---|---|---|---|
| Sparse block directory (`t_first` per block) | All TSDBs | O(log B) seek | ~16 B per block | **Adopt** with interpolation search |
| Zone map / SMA per block | Moerkotte 1998, TritanDB, Parquet, ClickHouse, TsFile | Aggregates without decode; value-predicate pruning | ~100 B per field per block | **Adopt (core)** ([[zone-maps]]) |
| Aggregate tree | BTrDB (K=64, CoW) | O(log N) any-resolution stats; 119 M values/s queried | Complexity; CoW write amplification | Adapt: 1–2 summary levels ([[aggregate-trees]]) |
| Calendar rollup tiers | TimescaleDB CAggs, Thanos, VictoriaMetrics | Long-range queries; retention beyond raw | Maintenance, late data | Adopt 1 h / 1 d tiers ([[downsampling-and-rollups]]) |
| Learned index (PGM, FITing-tree) | Research; SBITS on MCUs | 83–1140× smaller than B+-tree; 2–5× on MCUs | Little gain over a cached block directory | **Avoid** ([[learned-indexes]]) |
| Per-bucket sketches | Datadog (DDSketch), Prometheus native histograms | Mergeable percentiles | KBs per bucket | Adopt in rollups ([[sketches]]) |

### Execution
| Approach | Exemplar | Verdict |
|---|---|---|
| Row-at-a-time Volcano / Jena iterators | TritanDB (`QueryIterAlt`, `TrOp`) | Replace |
| Vectorized, batch of 1–8 k values | DuckDB (2048), DataFusion (8192), Velox, ClickHouse | **Adopt** a minimal form ([[vectorized-execution]]) |
| Compressed-domain execution | C-Store, DuckDB dict/const vectors, FastLanes | Adopt summary short-circuit + RLE timestamps + dictionary tags only ([[query-on-compressed-data]]) |
| Embedding a full engine | InfluxDB 3 / GreptimeDB on DataFusion; DuckDB extensions | Viable cloud-tier option |

### Query languages
| Language | Status 2026 | Verdict |
|---|---|---|
| SQL + TS extensions | Winner: TimescaleDB, QuestDB, InfluxDB 3, DuckDB, ClickHouse | **Primary** ([[time-series-sql-extensions]]) |
| PromQL | De facto for metrics | Compatibility subset ([[promql]]) |
| InfluxQL | Kept in InfluxDB 3 | Skip |
| Flux | Maintenance mode; not in InfluxDB 3 | Avoid (cautionary tale) |
| KQL | Strong TS functions (`make-series`, `series_*`) | Borrow function ideas |
| SPARQL / RDF | Metadata discovery only (Brick, SOSA); not for observations | Optional metadata front-end ([[semantic-iot-models]]) |

## 2. What TritanDB got right, and what it missed
| TritanDB design ([[siow-2018-tritandb]]) | Assessment in 2026 |
|---|---|
| In-memory block index with avg/min/max/count per 64 KB block; aggregate = fold summaries + decode first and last blocks (3.3× / 1.2× faster than Akumuli) | **Right**, and the industry consensus (Parquet page index, TsFile stats, ClickHouse skip indexes, BTrDB). Keep it |
| Stored **avg** | Store **sum** (mergeable without float error from re-multiplying) |
| No **first/last** or extrema **timestamps** | Missed. Needed for M4, LOCF fill, LATEST, `rate()`, time-weighted averages ([[m4-aggregation]], [[time-weighted-aggregation]]) |
| Blocks cut by **bytes**, not time; `GROUP BY hours` may full-scan (§8.1) | Missed. Cut on calendar boundaries too, and add 1 h / 1 d tiers ([[zone-maps]]) |
| One TrTable per series; no tag index | Missed for multi-tenant/cloud. Add an [[inverted-index]] |
| **Wide rows** (many fields per series) | **Right**, and the key defence against [[high-cardinality]] |
| Map-match-operate SPARQL → operators | **Right idea, dated surface**. The same compile-to-operators approach should serve SQL and PromQL; SPARQL only for metadata ([[map-match-operate]], [[semantic-iot-models]]) |
| Jena-style row iterators | Missed. Vectorize ([[vectorized-execution]]) |
| Eckner SMA for unevenly spaced data | **Right and ahead of its time**. Few TSDBs offer it (TimescaleDB `time_weight` is the closest) ([[eckner-unevenly-spaced]]) |
| Seasonal ARIMA as a query function | Right shape (forecast as an operator), wrong engine. Use ETS/naive built in plus TSFM plug-ins ([[in-database-forecasting]]) |
| QRB bounds lateness | **Right**. It doubles as the watermark for [[continuous-queries]] |

## 3. Recommended indexing and query architecture
### 3.1 Data model
- **Series = (measurement, indexed tag set)** with **N typed fields** (wide row). Non-indexed tags are dictionary-encoded columns.
- Each field declares an interpolation kind: `signal` (linear) or `state` (LOCF). This drives `FILL`, `time_weight` and SMA defaults ([[unevenly-spaced-time-series]]).

### 3.2 Indexes (per time partition, e.g. 1 day; immutable once sealed)
1. **Series index**: symbol table + series table + sorted postings `term → [seriesId]` (Prometheus layout). Postings switch to Roaring containers when dense. Head partition is in memory (hash + sorted arrays); sealed partitions are mmapped.
2. **Block directory per series**: array of `(t_first, t_last, offset, len)`, binary or interpolation search.
3. **Block summary per (block, field)**, about 100 B: `count, sum, min, max, t_min, t_max, v_first, v_last, I_locf` (+ `sum_sq`, reset count for counters). Stored in the block header *and* duplicated in the directory, so queries never touch block bytes for full-coverage blocks.
4. **Summary level 1**: a node per 64 blocks (the same fields merged), i.e. a 2-level [[aggregate-trees]] with no CoW.
5. **Rollup tiers**: 1 h and 1 d buckets of the same summary (+ optional DDSketch per field), maintained at block flush, with independent retention ([[downsampling-and-rollups]], [[sketches]]).
6. Blocks cut at **min(64 KB-ish or 1024–8192 rows, calendar hour boundary)**, so tier buckets align with blocks ([[block-size-tradeoffs]]).

### 3.3 Execution
- **Physical operators** on `Vector{ LongArray ts; DoubleArray/LongArray v[]; IntArray? sel }` of one block: `IndexSelect → BlockScan(range, fields) → Filter → {BucketAgg | M4 | Window(sma/ema) | AsofJoin | Latest} → Project`.
- **Summary short-circuit** in `BlockScan`: a covered block emits a summary row. Edge blocks decode only the timestamp column first, then the needed fields at the selected positions (late materialisation) ([[query-on-compressed-data]]).
- **Planner rule**: choose the coarsest tier whose bucket ≤ the requested bucket, then L1 nodes, then block summaries, then decode. This generalises TritanDB's "index + first/last block".
- **Parallelism**: morsels = (series, block range), one worker per core (4 on a Pi).

### 3.4 Query surface
- **SQL** subset: `SELECT … FROM m WHERE tag=… AND time BETWEEN … GROUP BY time_bucket(…)` with `FILL(NULL|PREV|LINEAR|v)`, `first/last`, `time_weight`, `sma(τ)/ema(τ)`, `m4(w)`, `ASOF JOIN … TOLERANCE`, `LATEST ON … PARTITION BY`, and `forecast(...)` as a table function.
- **PromQL** subset over the same operators, for Grafana compatibility. **HTTP** `?width=` returns M4 directly for charts.
- Optional **SPARQL/Brick front-end** that resolves graph patterns to series-ID sets (the map/match of [[map-match-operate]]), then hands off to the same plan.

### 3.5 Continuous and analytics
- Flush-time hooks maintain tiers and evaluate simple windowed rules. Use the QRB window as the watermark ([[continuous-queries]]).
- `forecast()`: ETS/seasonal-naive built in. ONNX Chronos-Bolt plug-in at the edge; TimesFM via remote call in the cloud. Input comes from the 1 h tier with time-weighted LOCF regularisation ([[in-database-forecasting]]).

### 3.6 Expected cost (estimates, to be measured)
| Item | Pi-scale example: 10 k series × 8 fields, 1 Hz, 30 days |
|---|---|
| Raw points | 10 k × 8 × 2.6 M ≈ 2×10¹¹ field-values (compressed with ALP/Gorilla, roughly 1–2 B/value, ≈ 200–400 GB; too much for a Pi). A realistic Pi load is ~1 k series, giving ≈ 20–40 GB |
| Block summaries | ~100 B × fields × blocks: a few % of data |
| Series index | ≪ 10 MB for 10 k series |
| Typical dashboard query (30 d, 800 px, 10 series) | Reads ~2 edge blocks + ≤ 63 summaries per level per series. Expect ms-scale latency |

## 4. Open questions
- **Block size vs summary granularity**: should summaries cover the 1024-value vector (FastLanes/ALP unit) rather than the 64 KB block? More summaries mean finer pruning but more RAM ([[block-size-tradeoffs]]).
- **Counter semantics**: store reset-aware partials for `rate()` (as Thanos does) or compute at query time?
- **Embed DataFusion/DuckDB vs a hand-written engine**: depends on [[implementation-language-choice]]. A JVM/Kotlin engine cannot embed DataFusion cheaply.
- **Sketch default**: DDSketch vs OTel exponential histogram encoding (wire-compatible with Prometheus native histograms), and whether to keep them per block or per tier only.
- **Out-of-order into sealed blocks**: invalidate summaries (as TimescaleDB does) or use M4-LSM-style verification ([[rui-2024-m4-lsm]]).

## See also
[[inverted-index]] · [[zone-maps]] · [[aggregate-trees]] · [[downsampling-and-rollups]] · [[m4-aggregation]] · [[sketches]] · [[vectorized-execution]] · [[query-on-compressed-data]] · [[time-series-sql-extensions]] · [[promql]] · [[semantic-iot-models]] · [[in-database-forecasting]] · [[continuous-queries]] · [[time-weighted-aggregation]] · [[learned-indexes]] · [[high-cardinality]] · [[tritandb]] · [[lightweight-tsdb-blueprint]] · [[storage-engine-landscape]] · [[compression-landscape]]

## References
- TritanDB: [[siow-2018-tritandb]] (§4.3.4 block index, §7.3 Fig. 17, §8)
- Prometheus index: https://ganeshvernekar.com/blog/prometheus-tsdb-persistent-block-and-its-index/
- VictoriaMetrics FAQ: https://docs.victoriametrics.com/victoriametrics/faq/
- SMA: [[moerkotte-1998-sma]] · BTrDB: [[andersen-2016-btrdb]] · M4: [[jugel-2014-m4]], [[rui-2024-m4-lsm]]
- PGM: [[ferragina-2020-pgm-index]] · DDSketch: [[masson-2019-ddsketch]] · Eckner: [[eckner-unevenly-spaced]] · Abadi: [[abadi-2006-compressed-execution]]
- QuestDB SQL extensions: https://questdb.com/docs/concept/sql-extensions/ · Future of Flux: https://docs.influxdata.com/flux/v0/future-of-flux/
