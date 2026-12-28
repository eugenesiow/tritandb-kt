---
title: "Lemire & Boytsov (2015): Decoding billions of integers per second through vectorization"
type: source
tags: [compression, integers, simd, bit-packing, pfor, paper]
sources: [https://arxiv.org/abs/1209.2137]
updated: 2026-12-28
---

# Lemire & Boytsov 2015 (Software: Practice & Experience 45(1))

**TL;DR.** This paper introduced **SIMD-BP128**, vectorised bit-packing over 128-integer blocks, and **SIMD-FastPFOR**, vectorised patched FOR. It set the template for fast integer decoding used by later columnar formats, and it is the predecessor of FastLanes.

## Key claims (abstract)
- SIMD-BP128 is "nearly twice as fast as the previously fastest schemes on desktop processors (varint-G8IU and PFOR)", and "saves up to 2 bits per integer".
- SIMD-FastPFOR "has a compression ratio within 10% of a state-of-the-art scheme (Simple-8b) while being two times faster during decoding."
- The library (FastPFor, C++, Apache-2.0) claims decoding of "at least 4 billions of compressed integers per second" (≈ 15 GB/s) on x64, with SSE and NEON paths ([GitHub](https://github.com/fast-pack/FastPFor)).

## Caveats
- Benchmarks on 32-bit integers from posting lists (sorted, delta-coded). TSDB residuals behave similarly after delta + zigzag.
- The varint-G8IU scheme is patented ("avoid if you want to avoid patents", README).

## Pages updated
[[integer-encodings]] · [[fastlanes]] · [[compression-landscape]]

## References
- https://arxiv.org/abs/1209.2137
- https://github.com/fast-pack/FastPFor
