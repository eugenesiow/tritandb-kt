---
title: "Blalock, Madden & Guttag (2018): Sprintz — Time Series Compression for the Internet of Things"
type: source
tags: [compression, iot, integers, embedded, paper]
sources: [https://arxiv.org/abs/1808.02515]
updated: 2026-12-28
---

# Blalock et al. 2018: Sprintz (Proc. ACM IMWUT 2(3), Article 93)

**TL;DR.** Sprintz is a lossless compressor for 8/16-bit integer sensor series that fits microcontrollers. It has four stages: forecast (delta, or the learned FIRE predictor) → zigzag → per-8-sample bit-packing → zero-block RLE, with optional Huffman coding. The motivation: radio transmission (tens of mW over BLE) dwarfs computation (tens of µW), so compressing on the device saves power.

## Key claims and numbers
- < 1 KB memory, blocks as small as 8 samples, virtually no added latency.
- Decompression > 3 GB/s single-threaded on a server.
- FIRE (Fast Integer REgression) "significantly outperforms alternatives such as delta coding".
- Most ADCs give ≤ 32 bits, typically ≤ 16 useful bits. This is the justification for integer focus.

## Caveats
- Integers only; floats need quantisation. Results in the paper predate Chimp, Elf and ALP.
- Independent 2025 study: excellent speed/ratio, but weak on data with long constant runs and switching (ABB Drive) unless combined with Quantile Reshuffling ([[matt-2025-ts-compression-study]]).

## Pages updated
[[sprintz]] · [[lossy-compression]] · [[integer-encodings]] · [[compression-landscape]]

## References
- https://arxiv.org/abs/1808.02515 ; DOI 10.1145/3264903
- https://github.com/dblalock/sprintz
