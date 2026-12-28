---
title: "Lv, Li, Yang, Xie, Chen & Jensen (2026): DeXOR — Enabling XOR in Decimal Space for Streaming Lossless Compression of Floating-point Data"
type: source
tags: [compression, floating-point, streaming, decimal, benchmark, paper]
sources: [https://www.vldb.org/pvldb/vol19/p849-li.pdf, https://arxiv.org/abs/2601.00695]
updated: 2026-12-28
---

# Lv et al. 2026: DeXOR (PVLDB 19(5): 849–861)

**TL;DR.** DeXOR is a streaming lossless float codec that uses only the immediately preceding value. It finds the longest common *decimal* prefix with that value and stores a scaled decimal suffix, with error-tolerant rounding and an exception handler (exponent subtraction) for high-precision values. Its evaluation is also the most recent broad streaming-codec benchmark: 22 datasets; Gorilla, Chimp, Elf, Elf+ and Camel, plus buffered Chimp128, SElf*, Elf* and ALP. It includes an Apache IoTDB integration.

## Key claims and numbers (Table 2, geomean over 22 datasets; Java)
- ACB (bits/value): **DeXOR 17.82**, Elf+ 27.31, Elf 29.72, Gorilla 49.09, Chimp 51.18. Camel is lossless only on low-precision sets (low-dp geomean 14.86 vs DeXOR 12.70).
- Decompression MB/s: DeXOR 53.12, Chimp 44.41, Gorilla 41.39, Elf 31.86, Elf+ 25.90. Compression MB/s: Chimp 15.69, Elf+ 15.14, DeXOR 14.94, Gorilla 13.94.
- Abstract: "15% higher compression ratio and a 20% faster decompression speed" than the state of the art.
- Buffered schemes (Table 4): Elf* 17.55, DeXOR 17.82, SElf* 19.55, Chimp128 31.37, **ALP 52.97** bits/value.
- Pre-normalisation (z-score / 0–1) wrecks every codec: CT goes from 11.33 to 57.10 bits for DeXOR (Table 5).

## Caveats
- Java implementations. The ALP number conflicts strongly with ALP's own paper (see [[alp-compression]]). Absolute MB/s are far below C++ codecs.

## Pages updated
[[camel-and-decimal-xor]] · [[chimp-compression]] · [[elf-compression]] · [[alp-compression]] · [[lossy-compression]] · [[compression-landscape]]

## References
- https://www.vldb.org/pvldb/vol19/p849-li.pdf ; arXiv https://arxiv.org/abs/2601.00695
- Code: https://github.com/SuDIS-ZJU/DeXOR
