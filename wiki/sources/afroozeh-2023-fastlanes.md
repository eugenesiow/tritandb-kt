---
title: "Afroozeh & Boncz (2023): The FastLanes Compression Layout — Decoding >100 Billion Integers per Second with Scalar Code"
type: source
tags: [compression, integers, simd, layout, paper]
sources: [https://www.vldb.org/pvldb/vol16/p2132-afroozeh.pdf]
updated: 2026-12-28
---

# Afroozeh & Boncz 2023: FastLanes (PVLDB 16(9): 2132–2144)

**TL;DR.** FastLanes redesigns the *layout* of lightweight encodings (bit-packing, FOR, DELTA, DICT, RLE) so decoding has no cross-lane dependencies. It interleaves values for a virtual 1024-bit SIMD register (FLMM1024) and uses a Unified Transposed Layout ("04261537" order of eight 8×16 tiles) common to all columns. The scalar implementation auto-vectorises on every ISA.

## Key claims and numbers
- Decoding "> 40 values per CPU cycle" on Intel, AMD, Apple and AWS CPUs (abstract).
- Interleaved unpack on AVX-512: 70 values/cycle = 140 billion values/s on a 2 GHz core (52 GB/s at 3 bits/value).
- 116 pre-compiled unpack kernels, each producing 1024 values.
- RLE is remapped to DELTA + DICT to reuse the fast DELTA kernel on the transposed layout.
- Fusing unpack with FOR/DELTA avoids the decode becoming STORE-bound.
- Scalar code gains too: 8-bit data decodes "8× faster using 64-bit scalar".

## Caveats
- Micro-benchmarks are on L1-resident data. Real scans are bounded by operator cost ("the pipeline runs 100× slower"), so decode becomes "practically free" rather than the bottleneck.

## Pages updated
[[fastlanes]] · [[integer-encodings]] · [[alp-compression]] · [[compression-landscape]]

## References
- https://www.vldb.org/pvldb/vol16/p2132-afroozeh.pdf
- https://github.com/cwida/FastLanes
