---
title: FastLanes (interleaved bit-packing and the Unified Transposed Layout)
type: concept
tags: [compression, integers, simd, bit-packing, vectorized, layout, fastlanes]
sources: [afroozeh-2023-fastlanes, afroozeh-2024-alp, https://www.vldb.org/pvldb/vol16/p2132-afroozeh.pdf]
updated: 2026-12-28
---

# FastLanes

**TL;DR.** FastLanes (Afroozeh & Boncz, PVLDB 16(9) 2023) is a *layout*, not a new entropy code. It makes the classic lightweight encodings (bit-packing, FOR, DELTA, DICT, RLE) decode with no data dependencies across SIMD lanes. It does this in two ways. (1) It **interleaves** bit-packed values as if the machine had a virtual **1024-bit register** (FLMM1024). (2) It reorders every block of 1024 tuples into a **Unified Transposed Layout** (order "04261537", eight 8×16 tiles), so DELTA decoding runs in parallel lanes instead of one serial prefix-sum. It is written in plain scalar code that compilers auto-vectorise on SSE, AVX2, AVX-512 and NEON. Bit-unpacking reaches **70 values/cycle on AVX-512** (≈140 billion values/s on one 2 GHz core), and the paper reports ">40 values per CPU cycle" across Intel, AMD, Apple and Graviton. For a lightweight TSDB, FastLanes is the right *physical layout* for integer and timestamp columns in sealed blocks, and it is the substrate [[alp-compression]] uses.

## Key ideas
| Problem | FastLanes fix |
|---|---|
| Classic horizontal bit-packing puts value i+1 right after value i, so SIMD decode needs shuffles | Interleave: value i goes in lane i mod S of a 1024-bit word. Each lane unpacks independently with shift/and/or |
| Different SIMD widths (128/256/512) need different layouts | Target a *virtual* 1024-bit register. One layout serves every ISA, and scalar code also benefits from instruction-level parallelism |
| DELTA decode is a serial dependency chain | Transpose: store 1024 values so each lane holds a contiguous subsequence. Decode = S independent prefix sums, with S base values stored per vector |
| RLE decode is control-flow heavy | Re-map RLE to DELTA + DICT on the transposed layout, so it reuses the fast DELTA kernel |
| Decode becomes STORE-bound | **Fuse** unpacking with FOR/DELTA/DICT into one kernel (FFOR). ALP reports ≈40% faster decode from fusion ([[afroozeh-2024-alp]], Sec. 4) |

- Uses 116 pre-compiled unpack functions (one per bit-width × type), each yielding a vector of 1024 values ([[afroozeh-2023-fastlanes]], Sec. 2).
- The transposed order must be the **same for all columns** of a table, so tuples stay aligned across columns. That is why it is "unified".

## Numbers ([[afroozeh-2023-fastlanes]])
| Measurement | Value |
|---|---|
| Interleaved bit-unpack, AVX-512 | 70 values/cycle (140 billion/s at 2 GHz; 52 GB/s at 3 bits/value) |
| Across Intel, AMD, Apple M1, Graviton | "> 40 values per CPU cycle" (abstract) |
| Scalar code, auto-vectorised vs explicit intrinsics | about equal; scalar even gains from the layout (8-bit data decoded "8× faster using 64-bit scalar") |

## Adoption
- [[alp-compression]] (DuckDB default float codec) uses FastLanes FFOR and DICT.
- The Vortex columnar format ships FastLanes BitPacked and Delta encodings, plus ALP and FSST, with a BtrBlocks-style sampling compressor ([GitHub](https://github.com/spiraldb/vortex)).
- The FastLanes file format project at CWI: https://github.com/cwida/FastLanes

## Relevance to a lightweight TSDB
- **Adopt the layout ideas, in a simplified form.** Use 1024-value vectors per column inside each block, FOR + interleaved bit-pack for integers, and transposed DELTA for timestamps. This makes decode nearly free and gives per-vector random access (a 64 KB block holds several vectors).
- **Caveat for timestamps:** a transposed DELTA needs S base values per vector (e.g. 16 × 8 B = 128 B per 1024 values = 1 bit/value overhead). For perfectly periodic timestamps, a scalar delta-of-delta plus RLE ([[timestamp-compression]]) may be smaller. Use FastLanes DELTA when timestamps jitter and decode speed matters.
- **Caveat for the JVM:** auto-vectorisation of this pattern is reliable in C/C++/Rust/Zig. On the JVM it needs the Vector API (see [[implementation-language-choice]]).
- Raspberry Pi 4/5 (Cortex-A72/A76) has 128-bit NEON, the same width as Graviton2, which the paper benchmarked.

## See also
[[integer-encodings]] · [[alp-compression]] · [[vectorized-execution]] · [[query-on-compressed-data]] · [[timestamp-compression]] · [[compression-landscape]]

## References
- [[afroozeh-2023-fastlanes]]: https://www.vldb.org/pvldb/vol16/p2132-afroozeh.pdf ; code https://github.com/cwida/FastLanes
- [[afroozeh-2024-alp]]: https://ir.cwi.nl/pub/33334/33334.pdf
