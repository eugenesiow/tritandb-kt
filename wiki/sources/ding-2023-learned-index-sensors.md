---
title: "Ding, Carvalho, Lawrence 2023 — Learned indexes for time series on embedded sensor devices"
type: source
tags: [learned-index, embedded, flash, sensors, pgm, radixspline]
sources: [https://arxiv.org/abs/2302.03085]
updated: 2026-12-28
---

# Ding, Carvalho, Lawrence (2023). *Using Learned Indexes to Improve Time Series Indexing Performance on Embedded Sensor Devices*. SENSORNETS 2023

**TL;DR.** On microcontroller-class sensor nodes with flash storage, the authors add **RadixSpline** and **PGM** learned indexes over append-only, increasing timestamps to SBITS, a sequential flash index for embedded time series. They evaluate on real devices and datasets and report **2–5× faster queries** than SBITS's binary search and linear interpolation.

## Relevance to a lightweight TSDB
This is the strongest evidence that learned indexes pay off for time series. The context matters, though: KB-scale RAM, flash page reads and **no block summaries**. On a Pi-class or cloud TSDB with a cached block directory, the gain shrinks to near zero ([[learned-indexes]]). Relevant if the TSDB ever targets MCUs (ESP32-class).

## See also
[[learned-indexes]] · [[ferragina-2020-pgm-index]] · [[flash-and-sd-card-wear]]

## References
- https://arxiv.org/abs/2302.03085 · thesis: https://open.library.ubc.ca/cIRcle/collections/24/items/1.0434631
