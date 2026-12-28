---
title: Map-Match-Operate (graph-query → time-series translation)
type: concept
tags: [query-translation, rdf, sparql, data-model, tritandb, ontology]
sources: [siow-2018-tritandb]
updated: 2026-12-28
---

# Map-Match-Operate

**TL;DR.** Map-match-operate is TritanDB's formal abstraction for querying time-series storage through a **rich graph data model** (RDF, or JSON Schema as a restricted graph) without storing the graph. **Map** binds graph vertices to time-series columns and timestamps. **Match** resolves a query's graph pattern (SPARQL BGPs) against those mappings. **Operate** executes the remaining algebra (filter, join, union, aggregate, …) as time-series operators. Only metadata lives in the graph. Observations stay as compressed columns. That removes the about 87% of RDF triples that are redundant observation metadata, and the translation overhead is under 2 ms warm on a server.

## Formalism ([[siow-2018-tritandb]], Section 5.1)
- **Definition 5.1:** `μ(q, M, T)` returns the result set of query `q` over models `M` and time-series DB `T`.
- **Map, 5.2:** `μ_map(m, t) → 𝔹`, a binary relation of bindings `b = (x, y)` with `x ∈ V` (graph vertices) and `y ∈ (τ × C)` (timestamps × columns). The model mapping is `m_map = m ∪ 𝔹`. For RDF, `x ∈ (I × L)` (IRIs × literals). Formalised in S2SML.
- **Match, 5.3:** `μ_match(q_graph, M_map) → 𝔹_match` between query variables `v` and `(τ × C × V)`. For SPARQL this is BGP matching against the relevant `m_map`.
- **Operate:** walk the query's operator tree (Fig. 11), whose leaves are `Q_graph` matches. Each leaf yields `scan(TS)` over the bound columns. Inner nodes are relational operators.

Example (SRBench Q6, stations with poor weather):
`R = Π_station( ∪( ∪(σ_windSpeed>100(Q^windSpeed), σ_rain>100(Q^rain)), σ_snow=true(Q^snow) ) )`

## SPARQL algebra → TritanDB operators (Appendix B, Table 15)
| SPARQL | Operator |
|---|---|
| BGP | `match(BGP, map)`, `scan(TS)` |
| Join / LeftJoin | `join(expr)` / `semiJoin(expr)` |
| Filter | `filter(expr)` (time filters are pushed into the range scan) |
| Union | `union()`: merge-sort time-ordered series in linear time |
| Extend / Minus / Graph | `extend(expr,var)` / `minus()` / `setMap(map)` |
| Group/Aggregate | `aggregate(groupKey, aggr)`: count, sum, avg, min, max, sample, groupconcat |
| OrderBy / Project / Distinct, Reduced / Slice | `sort` / `project` / `distinct` / `limit(offset, fetch)` |

The operator API was modelled on Apache Calcite's relational algebra. Because time series come out sorted, `distinct` only needs to drop *adjacent* duplicates.

## Engine design (Section 6.3, Fig. 13)
Three pieces are swappable through Kotlin interfaces:
- **Parser**, driven by the query grammar.
- **Matcher** (SWIBRE): stripped-down Jena, full Jena, or rdf4j.
- **Operator** (SWIPE iterators).

`m_map` models are auto-generated from SSN-ontology templates when a series is created, held in memory as `M_map`, and persisted as RDF Thrift.

## Measured overhead (Table 10)
| Setup | Cross-sectional | Deep-history | Aggregation |
|---|---|---|---|
| Server1 | 54.0 ms | 52.2 ms | 53.7 ms |
| Pi 2 B+ | 582.0 ms | 532.0 ms | 537.8 ms |

These are first-query times on a cold JVM. Warm: under 2 ms on servers and under 10 ms on the Pi. Most of the cold cost is JVM warm-up and class loading, not the algorithm ([[implementation-language-choice]]).

## In this repo
`src/main/kotlin/com/tritandb/engine/query/engine/SparqlOpVisitor.kt` (a Jena `OpVisitor`) plus the `QueryIter*Alt.kt` iterators, and `query/op/{RangeFlatChunk,Distinct,Limit}.kt`. The mapping example is `models/shelburne.ttl`.

## Relevance to a lightweight TSDB
**Adapt the idea, reconsider the surface.** The lasting insight is that **metadata and data are separated**: keep a small mutable *metadata graph or catalog* (devices, sensors, units, locations, tags) and *virtualise* it over immutable columnar data. This is what tag indexes ([[inverted-index]]), TDengine's "super tables" and IoTDB's schema tree all do. Many fewer users write SPARQL today than SQL or PromQL ([[semantic-iot-models]]). A pragmatic design is:
- **SQL with time-series extensions** as the main surface ([[time-series-sql-extensions]]).
- The metadata catalog exposed as tables, optionally as RDF/SOSA through a mapping for semantic interoperability.
- A translation layer that compiles each surface (SQL, PromQL, SPARQL) to one logical plan, the "operate" step, as in the paper.

## See also
[[semantic-iot-models]] · [[query-and-indexing-landscape]] · [[iot-data-characteristics]] · [[tritandb]] · [[tritandb-code-map]]

## References
- [[siow-2018-tritandb]], Section 5, Section 6.3, Appendix B
- SPARQL 1.1 algebra: https://www.w3.org/TR/sparql11-query/#sparqlQuery
- Apache Calcite algebra: https://calcite.apache.org/docs/algebra.html
