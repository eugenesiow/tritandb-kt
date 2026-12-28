---
title: "Liu, Jiang, Paparrizos & Elmore (2021): Decomposed Bounded Floats for Fast Compression and Queries (BUFF)"
type: source
tags: [compression, floating-point, bounded-precision, simd, paper]
sources: [https://www.vldb.org/pvldb/vol14/p2586-liu.pdf]
updated: 2026-12-28
---

# Liu et al. 2021: BUFF (PVLDB 14(11): 2586–2598)

**TL;DR.** Many applications store low-precision floats in a narrow range: clinical thermometers 80.0–120.9, GPS ±180.0000, index funds to 4 decimals. BUFF converts them to fixed point at the declared precision (FOR-subtracted), splits the codes into byte-sliced sub-columns, and evaluates filters and aggregates on the encoded bytes with SIMD, using early termination.

## Key claims and numbers
- Up to 35× faster for low-selectivity filtering, and up to 50× faster for aggregation and high-selectivity filtering, vs state of the art. Average 22× query speedup vs the second-best float compressor.
- Compression ratio comparable to Sprintz-for-floats and other baselines. Gzip is the slowest and Snappy fast but weak.
- Competitors re-implemented in Rust: Gorilla, GorillaBD (Gorilla on bounded-precision input), Sprintz (quantised), ByteSlice, FIXED, plus gzip/snappy.
- Precision→bits table: 1 decimal = 5 bits … 10 decimals = 35 bits.

## Caveats
- Lossless only up to the declared precision. Precision must be known from the schema or the sensor.

## Pages updated
[[buff-compression]] · [[byte-stream-split]] · [[compression-landscape]]

## References
- https://www.vldb.org/pvldb/vol14/p2586-liu.pdf ; DOI 10.14778/3476249.3476305
- https://github.com/johnpaparrizos/buff
