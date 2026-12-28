---
title: "Rui et al. 2024 — Time Series Representation for Visualization in Apache IoTDB (M4-LSM)"
type: source
tags: [visualization, m4, lsm, iotdb, chunk-metadata, learned-index]
sources: [https://yuyuankang.github.io/assets/pdf/Time_series_representation_for_visualization_in_apache_iotdb.pdf, https://doi.org/10.1145/3639290]
updated: 2026-12-28
---

# Rui, Huang, Song, Kang, Wang, Wang (2024). *Time Series Representation for Visualization in Apache IoTDB*. PACMMOD 2(1), SIGMOD 2024

**TL;DR.** Implementing M4 in an LSM-based TSDB naively means merge-sorting all overlapping chunks of a series (out-of-order writes, updates, deletes) into one ordered series and then aggregating. **M4-LSM** avoids merging. It uses **chunk metadata** (first, last, bottom and top points) as candidate representation points for each pixel column, and loads chunk data only when a candidate cannot be verified (overlapped by a newer chunk, or deleted). Inside chunks, a **step-regression index on timestamps** jumps to the first and last points of a span. It ships as a native operator in Apache IoTDB and is deployed in industry ([[apache-iotdb]]).

## Key ideas
| Idea | Detail |
|---|---|
| Representation functions | `G ∈ {FP, LP, BP, TP}` per time span, i.e. M4 ([[jugel-2014-m4]]) |
| Merge-free | Compute candidates per chunk from metadata. Verify the candidate is the "latest" version, i.e. not overwritten by an overlapping chunk with a higher version |
| Deletes and updates | Update chunk metadata lazily (§5) rather than rewriting |
| Intra-chunk index | Timestamps are near-regular, so a step-regression (piecewise linear with steps) model predicts positions ([[learned-indexes]]) |
| Datasets | BallSpeed and MF03 (from the original M4 paper), plus large-scale train and industrial datasets |

## Relevance to a lightweight TSDB
This validates per-block **first/last/min/max with timestamps** as the metadata a TSDB must keep. With an append-mostly design (TritanDB's QRB + immutable TrTables) the overlap problem is mostly confined to the head block, so the simpler [[zone-maps]] + decode-edge-blocks approach suffices. Keep M4-LSM's verification logic in mind if out-of-order writes into old blocks are allowed ([[out-of-order-ingestion]]).

## See also
[[m4-aggregation]] · [[jugel-2014-m4]] · [[apache-iotdb]] · [[zone-maps]] · [[lsm-tree]]

## References
- PDF: https://yuyuankang.github.io/assets/pdf/Time_series_representation_for_visualization_in_apache_iotdb.pdf
- DOI: https://doi.org/10.1145/3639290
