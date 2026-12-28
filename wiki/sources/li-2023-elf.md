---
title: "Li et al. (2023): Elf — Erasing-based Lossless Floating-Point Compression (and Elf+ extension)"
type: source
tags: [compression, floating-point, xor, streaming, paper]
sources: [https://www.vldb.org/pvldb/vol16/p1763-li.pdf, https://arxiv.org/abs/2306.16053]
updated: 2026-12-28
---

# Li et al. 2023: Elf (PVLDB 16(7): 1763–1776), plus the Elf+ journal extension

**TL;DR.** Decimal-origin doubles carry useless low mantissa bits. Elf zeroes ("erases") them, so XOR with the previous value yields long trailing-zero runs. It stores the decimal significand count so decode can restore the exact value. It is O(N) time and O(1) space, streaming, and lossless. The extended version (Elf+, arXiv 2306.16053) encodes the significand count relative to the previous value. Evaluated on 22 datasets against 9 competitors.

## Key claims and numbers (extended version, Table 3; 1,000-value blocks)
- Compression ratio (compressed/original), time series: Elf 0.37, **Elf+ 0.33**, Chimp128 0.42, Chimp 0.70, Gorilla 0.76, FPC 0.75, Zstd 0.40, Xz 0.33.
- Elf vs Chimp128: 12.4% relative ratio improvement; vs Gorilla 43.9%. Elf+ adds 7.6% over Elf.
- Time (µs per 1k values, TS avg): Elf 60 comp / 44 decomp; Elf+ 48/33; Gorilla 18/18; Chimp128 32/20; Zstd 217/57.
- Elf+ takes 79.5% / 80.2% of Elf's compression / decompression time.
- Fails on large-β data (POI-lat/lon): ratio up to 1.07, i.e. expansion.
- Chimp128 "would allocate 33KB memory" per connection.
- Break-even: Elf beats Chimp128 end-to-end when transmission is < 6.17×10⁷ bit/s; Elf+ < 1.96×10⁸ bit/s.

## Caveats
- The authors' own Java benchmark. ALP's independent evaluation finds Elf 47× (comp) and 215× (decomp) slower than ALP, and slightly worse than Zstd on ratio when Zstd uses large blocks ([[afroozeh-2024-alp]]).
- Follow-ups: Elf*/SElf* (arXiv 2308.11915) and Serf (SIGMOD 2025, error-bounded).

## Pages updated
[[elf-compression]] · [[chimp-compression]] · [[camel-and-decimal-xor]] · [[compression-landscape]]

## References
- PVLDB: https://www.vldb.org/pvldb/vol16/p1763-li.pdf
- Extended: https://arxiv.org/abs/2306.16053
- Code: https://github.com/Spatio-Temporal-Lab/elf
