---
title: Timestamp compression (delta-of-delta, Delta-RLE-LEB128, Delta-RLE-Rice)
type: concept
tags: [compression, timestamps, delta, rice-coding, leb128]
sources: [siow-2018-tritandb, pelkonen-2015-gorilla]
updated: 2026-12-28
---

# Timestamp compression

**TL;DR.** Timestamps in a series are monotonic and often nearly periodic, so you store **deltas**, or **deltas of deltas**, with variable-length codes. TritanDB found that **adaptive Delta-RLE-Rice** is best for low-precision (second) timestamps. **Delta-of-delta** (Gorilla-style) is best for ms/ns timestamps with jitter. Either way, after encoding, timestamps take only **2–12% of total storage**: values dominate. For newer integer codecs (Simple-8b, FastPFor, FastLanes, pcodec), see [[integer-encodings]] and [[compression-landscape]].

## Methods (illustrated in [[siow-2018-tritandb]], Fig. 3)

### 1. Delta-of-delta (ΔΔ), from Gorilla
- The block header stores the full first timestamp (64 bits). The first delta gets a fixed width that depends on block span and precision: 14 bits for a 4-hour block in seconds, 24 for ms, 44 for ns.
- Each later point stores `ΔΔ = (tₙ − tₙ₋₁) − (tₙ₋₁ − tₙ₋₂)` with a prefix code:

| Prefix | Payload | Range |
|---|---|---|
| `0` | — | ΔΔ = 0 (perfectly periodic: **1 bit/point**) |
| `10` | 7 bits | [−63, 64] |
| `110` | 24 bits | ±2²³ |
| `1110` | 32 bits | ±2³¹ |
| `1111` | 64 bits | anything |

(The original Gorilla paper uses 7/9/12/32-bit buckets for second precision. TritanDB widened them for ms precision.)

### 2. Delta-RLE-LEB128
- Run-length ρ plus delta Δ, each LEB128-encoded (7 payload bits per byte plus a continuation bit, as in DWARF, Dalvik and protobuf varints).
- Byte-aligned, so it is simple and fast, but at least 8 bits per field. It lost on every dataset.

### 3. Delta-RLE-Rice (adaptive)
- Rice coding with parameter k: quotient `q = ⌊u / 2^k⌋` in unary, remainder in k bits.
- **Backward adaptation**, inspired by Malvar's adaptive Run-Length/Golomb-Rice (RLGR): after each value, if `q = 0` then `k−1`; if `q = 1` keep k; if `q > 1` then `k + q`. The decoder replays the same rule, so k is never stored.
- Separate k values for runs (`k_ρ`) and deltas (`k_Δ`).

## Results (Table 5, MB)
| Dataset | ΔΔ | LEB128 | Rice | Uncompressed delta |
|---|---|---|---|---|
| SRBench (s) | 0.6 | 0.5 | **0.4** | 5.2 |
| Shelburne (ms) | **8.0** | 18.3 | 13.6 | 99.5 |
| Shelburne (ns) | **35.9** | 56.2 | 44.1 | 99.5 |
| GreenTaxi (s) | 4.0 | 6.9 | **1.5** | 35.5 |

## In this repo
- `src/main/kotlin/com/tritandb/engine/tsc/CompressorFlatChunk.kt` (`compressTimestamp`) implements **only ΔΔ**, with buckets 1/2+7/3+24/4+32/4+64 bits. The code comment on the 24-bit branch says `'1110'`, but the code writes `110` (3 bits), which is correct.
- Delta-RLE-Rice is **not implemented**, even though the paper chooses it for low-precision timestamps. See [[tritandb-code-map]].

## Relevance to a lightweight TSDB
- **Adopt ΔΔ** as the default. It is trivial to implement, streaming, and about 1 bit per point for periodic data.
- **Add a "regular series" fast path**: if every delta in a block is equal, store `(start, delta, count)` and nothing else. This is what Rice plus RLE achieves adaptively.
- For block-oriented (not streaming) encoding, consider **delta + FastLanes/FOR bit-packing**. It is SIMD-friendly and decodes at GB/s, at some cost in ratio. Parquet's DELTA_BINARY_PACKED takes this route. See [[integer-encodings]] and [[fastlanes]].
- Detect precision at ingest. Many "ns" timestamps are really ms × 10⁶, so trailing zeros are free to drop: divide by the GCD of the block's deltas.

## See also
[[gorilla-xor-compression]] · [[integer-encodings]] · [[compression-landscape]] · [[iot-data-characteristics]] · [[pcodec]]

## References
- [[siow-2018-tritandb]], Section 4.2.1
- Pelkonen et al., *Gorilla*, VLDB 2015: https://www.vldb.org/pvldb/vol8/p1816-teller.pdf
- Malvar, *Adaptive Run-Length/Golomb-Rice Encoding*, DCC 2006
