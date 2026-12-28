---
title: Vectorized query execution (and how a tiny engine gets most of it)
type: concept
tags: [query-execution, vectorized, simd, duckdb, datafusion, velox, iterators]
sources: [pedreira-2022-velox, https://duckdb.org/docs/current/internals/vector, https://datafusion.apache.org/, https://dl.acm.org/doi/10.1145/3626246.3653368]
updated: 2026-12-28
---

# Vectorized query execution

**TL;DR.** Classic Volcano iterators call `next()` once **per row**. Virtual calls, boxing and branch mispredictions dominate CPU time. **Vectorized engines** (MonetDB/X100 → DuckDB, DataFusion on Arrow, Velox, ClickHouse) pass **batches of ~1–8 k values per column** between operators. Tight loops over primitive arrays let the compiler auto-vectorise (SIMD) and amortise interpretation overhead. TritanDB used **Jena-style row iterators** (`QueryIterAlt`, `TrOp` in `src/main/kotlin/com/tritandb/engine/query/`) that box every binding. That is the biggest query-speed gap vs 2026 engines. A tiny engine gets **most of the benefit** from three things: (1) **operators over primitive column vectors of one decoded block** (e.g. 1024 values, matching FastLanes/ALP vector size), (2) a **selection vector** instead of copying, and (3) **specialised kernels** for the few TS hot paths (range filter, bucketed aggregate, M4, rate). It does not need a full planner.

## Engines at a glance
| Engine | Batch | Model | Notes |
|---|---|---|---|
| DuckDB | `STANDARD_VECTOR_SIZE` = **2048** values; row groups of 122,880 rows (60 vectors) | Push-based pipelines, morsel-driven parallelism | Vector types: flat, **constant**, **dictionary**, sequence, FSST, so it executes on compressed forms ([docs](https://duckdb.org/docs/current/internals/vector)) |
| Apache DataFusion | Arrow `RecordBatch`, default 8192 rows | Pull-based streams (async Rust), partitioned | Embeddable and modular; powers InfluxDB 3, Arroyo, GreptimeDB ([SIGMOD 2024](https://dl.acm.org/doi/10.1145/3626246.3653368)) |
| Velox (Meta) | Arrow-compatible vectors with **encodings** (flat, constant, dictionary, lazy) | Library, not a DB; used by Presto C++, Spark/Gluten | [[pedreira-2022-velox]] |
| ClickHouse | Column chunks ("blocks") of up to 65,536 rows | Vectorized plus JIT for expressions | [[clickhouse]] |
| QuestDB | Java with JNI SIMD kernels for aggregates; JIT-compiled filters | | [[questdb]] |

## Why it matters for time series specifically
- TS queries are **scan + filter on time + aggregate**, which is exactly the vectorized sweet spot. Join-heavy plans are rare.
- Decoding Gorilla/delta-of-delta is inherently sequential per value. Newer codecs (ALP, FastLanes FOR/bit-packing, Chimp) decode **1024 values at a time** with SIMD ([[alp-compression]], [[fastlanes]]). Only a vectorized consumer can exploit that.
- Per-row iterators on the JVM box doubles and allocate per row. In TritanDB each SPARQL binding is a map. Even an unvectorised **primitive** loop over `DoubleArray` is typically 10–100× faster than boxed iterators (general JVM experience; to be measured with our own benchmark, see [[benchmarking-methodology]]).

## The "tiny engine" recipe
1. **Unit of work = one decoded block column**, as `LongArray ts` plus `DoubleArray v`, with a `sel: IntArray?` selection vector.
2. Operators: `Scan(series, [t1,t2], fields)` → `Filter(pred)` (sets `sel`) → `BucketAgg(Δ, aggs)` / `M4(w)` / `Window(τ)` → `Project`. Each operator processes a whole vector per call.
3. **Summary short-circuit**: `Scan` asks the block index first. Fully covered blocks emit a *summary row* instead of decoded vectors, and aggregates accept both ([[zone-maps]], [[query-on-compressed-data]]).
4. **Late materialisation**: decode the timestamp column, filter, then decode only the needed value columns at the selected positions.
5. Parallelism: one task per series × block group (morsel-style). On a Pi 4/5 with 4 cores this is enough.
6. JVM specifics: the Kotlin/Java Vector API (`jdk.incubator.vector`, still incubating in JDK 25) or plain loops that C2 auto-vectorises. Avoid `Sequence<T>` and boxed `List<Double>`.

Rather than writing your own, you can **embed DataFusion** (Rust) or **DuckDB** ([[duckdb]]) as the SQL layer over your own storage via a table provider or extension. That is the 2024–2026 trend (InfluxDB 3, GreptimeDB, Arroyo all use DataFusion). The cost is binary size: tens of MB, fine on a Pi but not on an MCU.

## Relevance to a lightweight TSDB
**Adopt** block-at-a-time vectors with selection vectors and specialised kernels. **Replace** TritanDB's Jena-style row iterators (keep the operator algebra of [[map-match-operate]], change the physical execution). **Consider** embedding DataFusion or DuckDB for general SQL if the implementation language allows. Keep a hand-written fast path for the 5–6 hot TS operators either way.

## See also
[[query-on-compressed-data]] · [[zone-maps]] · [[duckdb]] · [[clickhouse]] · [[questdb]] · [[influxdb-3]] · [[alp-compression]] · [[fastlanes]] · [[implementation-language-choice]] · [[pedreira-2022-velox]] · [[query-and-indexing-landscape]]

## References
- DuckDB vectors: https://duckdb.org/docs/current/internals/vector
- Lamb et al., *Apache Arrow DataFusion: A Fast, Embeddable, Modular Analytic Query Engine*, SIGMOD 2024: https://dl.acm.org/doi/10.1145/3626246.3653368
- Pedreira et al., *Velox: Meta's Unified Execution Engine*, PVLDB 15, 2022: https://www.vldb.org/pvldb/vol15/p3372-pedreira.pdf
- Boncz, Zukowski, Nes, *MonetDB/X100: Hyper-Pipelining Query Execution*, CIDR 2005: https://www.cidrdb.org/cidr2005/papers/P19.pdf
