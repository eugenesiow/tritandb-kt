---
title: Lossy and error-bounded time-series compression (PLA, Swing, Sim-Piece, SZ, quantisation, bit-rounding)
type: concept
tags: [compression, lossy, error-bounded, pla, iot, sim-piece, sz, quantization]
sources: [kitsios-2023-sim-piece, liakos-2022-chimp, li-2023-elf, https://www.vldb.org/pvldb/vol16/p1910-liakos.pdf, https://arxiv.org/abs/2111.02925]
updated: 2026-12-28
---

# Lossy / error-bounded compression

**TL;DR.** Lossy codecs trade a guaranteed maximum error ε for size. Four families exist: (1) **piecewise approximation** (PMC-MR constant, Swing/Slide linear, Sim-Piece/Mix-Piece grouped linear), (2) **quantise-then-lossless** (round to ε, then delta + bit-pack or entropy-code: Serf-Qt, Sprintz on quantised ints, BUFF at reduced precision, VictoriaMetrics `precisionBits`), (3) **prediction + quantisation of residuals** (SZ/SZ3, from HPC), and (4) **mantissa bit-rounding** (zero low mantissa bits, then any lossless codec). The evidence is consistent: at the small ε IoT users will accept, modern **lossless** codecs (Chimp128, ALP, Elf) already match PLA's size. So **a lightweight TSDB should be lossless by default**. Lossy belongs to opt-in **downsampled/rollup tiers** and to **declared sensor precision**, which is not really "loss".

## Methods
| Method | Idea | Reported | Source |
|---|---|---|---|
| PMC-MR | constant segments within ±ε | baseline | [[liakos-2022-chimp]] Table 6 |
| Swing / Slide | linear segments within ±ε, joint or disjoint knots | baseline | [[kitsios-2023-sim-piece]] |
| **Sim-Piece** (PVLDB 2023) | quantise segment start values to multiples of ε, then merge segments with compatible slopes into groups that share one origin | > **2×** average ratio over the best PLA; same ratio at < 37% of the competitor's ε; **55× / 6×** faster than the 2nd / 3rd best | [[kitsios-2023-sim-piece]] |
| **Mix-Piece** (VLDBJ 2024) | Sim-Piece plus multiple candidate segments and mixed joint/disjoint knots | > 2× over PLA; 35× faster than competitors | [Mix-Piece](https://cgi.di.uoa.gr/~p.liakos/files/mix-piece.pdf) |
| **SZ3** | modular pipeline: predictor → error-bounded quantiser → Huffman → zstd | up to 20% better ratio at equal distortion vs prior SZ | [arXiv 2111.02925](https://arxiv.org/abs/2111.02925) |
| **Serf** (SIGMOD 2025) | streaming error-bounded: Serf-Qt (quantise + Elias-gamma), Serf-XOR | IoT streaming; Serf-Qt error ≈ 0.58ε in a 3rd-party test | [DOI](https://doi.org/10.1145/3725353), [VIREL](https://arxiv.org/abs/2607.22433) |
| Quantise + lossless | v → round(v/ε) then delta + bit-pack / Sprintz | error ≤ ε/2; very fast | [[sprintz]], [[buff-compression]] |
| Mantissa bit-rounding | keep only k significant mantissa bits | widely used in climate data (bitround) | Klöwer et al. 2021, https://doi.org/10.1038/s43588-021-00156-2 |
| VictoriaMetrics `precisionBits` | the int64 encoder takes precisionBits 1–64; 64 = lossless | configurable lossy option | [encoding.go](https://github.com/VictoriaMetrics/VictoriaMetrics/blob/master/lib/encoding/encoding.go) |

## When is lossy justified? Evidence
- **Lossless is already competitive.** To match Chimp128's size, PMC-MR and Swing needed ε = ±4 on City-temp (°C), ±31.94 on Bitcoin prices and ±4° on POI coordinates. The authors call these "prohibitive", fit only for "always-on monitoring" ([[liakos-2022-chimp]], Table 6).
- Sim-Piece concedes that earlier PLA was "no longer competitive with lossless compression for small values of ε" and has to group segments to win ([[kitsios-2023-sim-piece]], Sec. 1).
- **Normalisation destroys lossless compressibility.** z-scoring City-temp raises DeXOR from 11.3 to 57.1 bits/value, and Elf+ from 18.4 to 53.5 ([[lv-2026-dexor]], Table 5). Never store normalised floats. Store raw values and normalise at query time.
- **Bandwidth-bound links.** Elf's break-even analysis: richer compression pays off when the link is < 60–200 Mbit/s ([[li-2023-elf]]). LoRa/NB-IoT/BLE links are orders of magnitude slower, so device-side quantisation plus Sprintz is justified there ([[blalock-2018-sprintz]] motivates this with BLE radio power).

## Guidance for a lightweight TSDB
1. **Default lossless.** Use ALP / Chimp / delta+bit-pack (see [[compression-landscape]]).
2. **"Declared precision" ≠ lossy.** If the schema says a sensor is 0.1 °C, store int16 tenths (BUFF/fixed-point). This is exact relative to the source (see [[buff-compression]], [[iot-data-characteristics]]).
3. **Opt-in lossy only on derived tiers.** Rollups and downsampling ([[downsampling-and-rollups]], [[m4-aggregation]]) are the principled "lossy" path for visualisation. If raw retention must shrink further, apply Sim-Piece/Mix-Piece with a per-series ε as an explicit retention policy ([[retention-and-ttl]]).
4. **Edge uplink:** quantise to sensor precision, then Sprintz or delta+bit-pack. It is cheap enough for MCUs (< 1 KB RAM).
5. Avoid SZ-class HPC compressors for 1-D IoT series. They are designed for multi-dimensional fields, and their dependency stack is heavy.

## See also
[[elf-compression]] · [[sprintz]] · [[buff-compression]] · [[downsampling-and-rollups]] · [[m4-aggregation]] · [[edge-cloud-sync]] · [[compression-landscape]]

## References
- [[kitsios-2023-sim-piece]]: https://www.vldb.org/pvldb/vol16/p1910-liakos.pdf
- Mix-Piece (VLDBJ 2024): https://doi.org/10.1007/s00778-024-00862-z
- [[liakos-2022-chimp]] Table 6: https://vldb.org/pvldb/vol15/p3058-liakos.pdf
- SZ3: https://arxiv.org/abs/2111.02925
- [[lv-2026-dexor]]: https://www.vldb.org/pvldb/vol19/p849-li.pdf
