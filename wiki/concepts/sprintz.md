---
title: Sprintz (forecast + bit-pack + RLE + Huffman for IoT integer time series)
type: concept
tags: [compression, integers, iot, embedded, forecasting, bit-packing, sprintz]
sources: [blalock-2018-sprintz, matt-2025-ts-compression-study, https://arxiv.org/abs/1808.02515]
updated: 2026-12-28
---

# Sprintz

**TL;DR.** Sprintz (Blalock, Madden & Guttag, IMWUT/UbiComp 2018) compresses **8- and 16-bit integer** sensor time series on microcontrollers. Per block of **8 samples** (per column for multivariate data), it (1) predicts each value with delta coding or **FIRE**, an online-learned integer linear forecaster, (2) **bit-packs** the residuals at the block's max width, after zigzag, (3) run-length-encodes all-zero blocks, and (4) optionally Huffman-codes the headers and payload. It needs **< 1 KB of memory**, adds virtually no latency, and decompresses at **> 3 GB/s single-threaded**. A 2025 neutral study placed it on the speed/ratio Pareto front together with Pcodec. For a lightweight TSDB it is the reference design for **device-side** compression and for **quantised** sensor columns. Apache IoTDB ships it as an encoding.

## Algorithm ([[blalock-2018-sprintz]], Alg. 1–3)
1. Forecast: delta (`pred = xₜ₋₁`) or FIRE (fixed-point coefficients learned by sign-gradient steps, with a learning rate as a bit shift).
2. Residual → zigzag → per-column width `nbits = max requiredNumBits(err)` over 8 samples.
3. If every column needs 0 bits, count consecutive zero blocks (RLE).
4. Write headers (widths) and payload. Optionally Huffman-code them.

Decode is the reverse, and it is vectorisable because each block's residuals share one width.

## Numbers
| Claim | Value | Source |
|---|---|---|
| Memory | < 1 KB | [[blalock-2018-sprintz]] abstract |
| Block size | as few as 8 samples | Sec. 1 |
| Decompression | > 3 GB/s single thread | abstract |
| Neutral study (UCR/PAMAP2/MSRC-12/AMPds2/ABB) | speed comparable to Snappy/LZ4, ratio close to Brotli/bzip2 | [[matt-2025-ts-compression-study]] |
| Weakness | ABB Drive data (long constant runs, high-amplitude switching): score 0.23 vs Brotli 0.60, rising to 0.45 with Quantile Reshuffling | [[matt-2025-ts-compression-study]], Table II |

## Limits
- **Integers only.** Floats must be quantised first: lossy unless you know the decimal precision. BUFF re-implemented Sprintz for floats by quantising ([[buff-compression]]).
- Designed for ≤ 16-bit ADC data. 64-bit timestamps and wide counters lose the benefit.

## Relevance to a lightweight TSDB
- **Adopt for edge ingestion of raw ADC integers.** If the device knows the precision (e.g. 0.1 °C → int16), quantise and Sprintz-encode before sending. This links to [[edge-cloud-sync]] and [[lossy-compression]].
- **Adopt the structure** (tiny blocks, per-block width, zero-block RLE) for the head chunk: it is a streaming-friendly cousin of FastLanes FOR+BP.
- The IoTDB `SPRINTZ` encoding (INT32/INT64/FLOAT/DOUBLE) shows production use ([IoTDB docs](https://iotdb.apache.org/UserGuide/latest/Technical-Insider/Encoding-and-Compression.html); see [[apache-iotdb]]).

## See also
[[integer-encodings]] · [[pcodec]] · [[buff-compression]] · [[lossy-compression]] · [[iot-data-characteristics]] · [[compression-landscape]]

## References
- [[blalock-2018-sprintz]]: https://arxiv.org/abs/1808.02515 ; code https://github.com/dblalock/sprintz
- [[matt-2025-ts-compression-study]]: https://arxiv.org/abs/2510.07015
