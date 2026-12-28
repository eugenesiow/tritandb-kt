---
title: "Moerkotte 1998 — Small Materialized Aggregates: A Light Weight Index Structure for Data Warehousing"
type: source
tags: [zone-maps, sma, aggregates, indexing]
sources: [https://www.vldb.org/conf/1998/p476.pdf]
updated: 2026-12-28
---

# Moerkotte (1998). *Small Materialized Aggregates*. VLDB 1998, pp. 476–487

**TL;DR.** Instead of large materialised data cubes or B-trees, compute **many cheap aggregates (min, max, sum, count, …) for each small bucket of consecutive tuples** and store them in a separate SMA file. Queries use SMAs to **skip** buckets that can't qualify and to **answer** aggregates over fully qualifying buckets without reading them. Only partial buckets are scanned. SMAs are tiny and cheap to maintain on append, and they work best when data is clustered on the predicate attribute (e.g. time). This is the ancestor of zone maps (Netezza), Parquet/ORC statistics, ClickHouse skip indexes, and **TritanDB's block index** ([[zone-maps]]).

## Key claims
| Claim | Detail |
|---|---|
| Structure | Per bucket: a vector of aggregate values; one SMA file per aggregate expression |
| Use | Bucket elimination plus aggregate answering for range predicates |
| Result | Large speedups on TPC-D (≈100× on Q1 per a third-party summary; unverified against the PDF) |
| Sweet spot | Clustered or append-ordered data such as time, which describes every TSDB |

## Relevance to a lightweight TSDB
**Foundational.** Per-block mergeable stats are the most cost-effective index for a TSDB. See [[zone-maps]] for the recommended stat set.

## See also
[[zone-maps]] · [[aggregate-trees]] · [[siow-2018-tritandb]]

## References
- https://www.vldb.org/conf/1998/p476.pdf · tech report: https://pi3.informatik.uni-mannheim.de/~moer/Publications/MA-98-01.pdf
