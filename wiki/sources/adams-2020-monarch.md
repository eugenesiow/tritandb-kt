---
title: "Adams et al. 2020: Monarch: Google's Planet-Scale In-Memory Time Series Database"
type: source
tags: [monarch, in-memory, distributed, admission-window, recovery-log]
sources: [https://www.vldb.org/pvldb/vol13/p3181-adams.pdf]
updated: 2026-12-28
---

# Adams et al. (2020). *Monarch*. PVLDB 13(12): 3181–3194

**TL;DR.** Describes Google's monitoring TSDB: regional zones of in-memory **leaves** plus global query and config planes. It stores close to **1 PB compressed in memory**, ingests TB/s, serves millions of QPS, and has run since 2010. The storage-relevant ideas are timestamp sharing, best-effort recovery logs, collection aggregation with an admission window, and lexicographic target sharding. System page: [[monarch]].

## Key claims
| Topic | Claim |
|---|---|
| Why in-memory | Isolates monitoring from failures of persistent storage (Bigtable, Colossus, Spanner depend on Monarch) |
| Leaf store | Timestamp sequences shared by ~10 series on average. Delta + RLE, light compression to balance CPU and memory. Low fragmentation and allocation churn |
| Recovery logs | Written to Colossus without waiting for acks. Compacted, rewritten for reads, merged into a long-term repository. Replicated async across 3 clusters |
| Collection aggregation | Deltas every TD = 10 s. Bucketed by end time, reduced at leaves. Admission window TW = TD + TrueTime ε. Late deltas rejected (negligible fraction). Finalized buckets are immutable |
| Data model | Schematized targets + metrics. Distribution (histogram) values with exemplars |
| Lessons | Lexicographic sharding by target. Push beats pull. Schemas help. Scaling is continuous. Multi-tenancy is hard for developers |

## Relevance to a lightweight TSDB
- **Adopt:** timestamp sharing across a device's sensors. An explicit admission window for late data ([[out-of-order-ingestion]]).
- **Avoid:** RAM-resident retention on small hardware.

## See also
[[monarch]] · [[gorilla-beringei]] · [[pelkonen-2015-gorilla]] · [[storage-engine-landscape]]

## References
- https://www.vldb.org/pvldb/vol13/p3181-adams.pdf
