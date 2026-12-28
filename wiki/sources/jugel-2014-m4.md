---
title: "Jugel et al. 2014 — M4: A Visualization-Oriented Time Series Data Aggregation"
type: source
tags: [visualization, downsampling, m4, query-rewriting]
sources: [https://datavis.cs.columbia.edu/files/papers/m4.pdf, https://doi.org/10.14778/2732951.2732953]
updated: 2026-12-28
---

# Jugel, Jerzak, Hackenbroich, Markl (2014). *M4*. PVLDB 7(10), VLDB 2014

**TL;DR.** This SAP and TU Berlin paper shows that a line chart of width w pixels needs only the **first, last, min and max** tuples per pixel column (≤4w tuples) to be **pixel-identical** to plotting the full series. It implements this as a **relational query rewrite**, so any RDBMS can serve interactive time-series charts with up to ~100× less data transfer. It is the theoretical basis for exact visual downsampling in TSDBs ([[m4-aggregation]]).

## Key claims
| Claim | Detail |
|---|---|
| Problem | RDBMS-backed visualisation can't meet latency and ingestion demands for high-volume series. Generic reduction (sampling, averaging, PAA) introduces visual errors |
| M4 | Per pixel column: `min(t), max(t), min(v), max(v)` tuples (first, last, bottom, top) |
| Theorem | vis(T) = vis(M4(T)) for two-colour line rasterisation; 4·w tuples suffice |
| Implementation | SQL rewrite: group by `round(w·(t−t1)/(t2−t1))`, aggregate, then join back for the matching tuples |
| Result | Up to two orders of magnitude reduction with no visual error, on manufacturing, stock and sports (soccer ball sensor) data |

## Relevance to a lightweight TSDB
M4 is exact, decomposable and maps directly onto per-block first/last/min/max statistics with timestamps. Blocks wholly inside one pixel column need no decode. **Adopt** as a native operator. See [[m4-aggregation]] and the IoTDB follow-up [[rui-2024-m4-lsm]].

## See also
[[m4-aggregation]] · [[rui-2024-m4-lsm]] · [[zone-maps]] · [[downsampling-and-rollups]]

## References
- PDF: https://datavis.cs.columbia.edu/files/papers/m4.pdf
- DOI: https://doi.org/10.14778/2732951.2732953
