---
title: "Pedreira et al. 2022 — Velox: Meta's Unified Execution Engine"
type: source
tags: [query-execution, vectorized, velox, arrow]
sources: [https://www.vldb.org/pvldb/vol15/p3372-pedreira.pdf, https://engineering.fb.com/2023/03/09/open-source/velox-open-source-execution-engine/]
updated: 2026-12-28
---

# Pedreira et al. (2022). *Velox: Meta's Unified Execution Engine*. PVLDB 15

**TL;DR.** Velox is an open-source C++ **execution library**, not a database. It provides vectorized operators, expression evaluation, Arrow-compatible columnar vectors **with encodings** (flat, constant, dictionary, lazy), memory management and connectors. Meta uses it to unify engines: Presto C++ workers ("Prestissimo") replace Java workers, and Spark integrates via Gluten. Its thesis is that execution engines are commodity components that should be shared, the same argument behind Apache DataFusion.

## Relevance to a lightweight TSDB
Velox itself is too heavy (a large C++ dependency) for a Pi-class TSDB. Its design lessons transfer, though: **encoded vectors** let operators skip decoding constants and dictionaries; **lazy vectors** decode a column only if a downstream operator touches it (late materialisation); and the **embed, don't build** philosophy. For an embeddable engine of the same kind, see DataFusion ([[vectorized-execution]]).

## See also
[[vectorized-execution]] · [[query-on-compressed-data]] · [[duckdb]]

## References
- https://www.vldb.org/pvldb/vol15/p3372-pedreira.pdf
- https://engineering.fb.com/2023/03/09/open-source/velox-open-source-execution-engine/
