---
title: Gorilla XOR float compression (and FPC, BTrDB delta-of-delta)
type: concept
tags: [compression, floating-point, xor, gorilla, fpc]
sources: [siow-2018-tritandb, pelkonen-2015-gorilla]
updated: 2026-12-28
---

# Gorilla XOR float compression

**TL;DR.** Gorilla (Facebook, VLDB 2015) XORs each double with the previous one and stores only the "meaningful" bits between the leading and trailing zeros. It reuses the previous leading/trailing window when the new bits fit inside it. It is streaming, branch-light, simple (under 100 lines), and in TritanDB's benchmarks it was the **fastest to encode and decode**, though not the smallest: FPC won on ratio for high-precision data. It became the industry default (Prometheus, InfluxDB TSM, VictoriaMetrics variants, ClickHouse `Gorilla`, IoTDB). Newer methods such as Chimp, Elf and ALP beat it substantially on both ratio and speed. See [[compression-landscape]].

## Algorithm
For each value `v`, let `r = v XOR prev`, with `p` the previous XOR window:

```
gor(r) = '0'                    if r == 0
       = '10' . meaningful(r)   if lead(r) >= lead(p) and trail(r) >= trail(p)   // reuse window
       = '11' . l(5b) . m(6b) . meaningful(r)   otherwise                          // new window
```

The leading-zero count is capped at 31 (5 bits). The meaningful length goes in 6 bits.

## The competitors in TritanDB's microbenchmark
- **FPC** (Burtscher & Ratanaworabhan, 2009): two hash-table predictors (FCM and DFCM) predict the next value. It XORs with the better prediction and stores a 3-bit count of leading zero *bytes* plus a 1-bit predictor selector.
- **BTrDB-style delta-of-delta on IEEE-754 parts** (Andersen & Culler, FAST 2016, as interpreted by TritanDB): the sign as is, ΔΔ of the 11-bit exponent (`0` / `1`+e), ΔΔ of the 53-bit mantissa with prefix buckets 6/31/47/53 bits.

### Results ([[siow-2018-tritandb]], Tables 5 and 6)
| Dataset | Gorilla (MB) | FPC | ΔΔ | Raw | Gorilla encode (s) | FPC encode | ΔΔ encode |
|---|---|---|---|---|---|---|---|
| SRBench | **8.2** | 23.8 | 21.9 | 33.9 | **2.10** | 3.25 | 3.10 |
| Shelburne | 440.8 | **419.3** | 426.6 | 597.4 | **30.68** | 42.02 | 40.91 |
| GreenTaxi | 342.1 | **317.1** | 318.8 | 710.9 | **28.85** | 32.11 | 32.94 |

Decode times favoured Gorilla even more: 0.97 s vs 1.61 s (FPC) and 1.36 s (ΔΔ) on SRBench.

## Block-size interaction
Gorilla's window state resets at each block boundary. **Smaller blocks compress better** because more blocks start "fresh" and later windows fit tighter. This is one reason TritanDB settled on **64 KB blocks**. See [[block-size-tradeoffs]].

## In this repo
`src/main/kotlin/com/tritandb/engine/tsc/CompressorFlatChunk.kt` (`compressValues`, `writeExistingLeadingRow`, `writeNewLeadingRow`) is a faithful Gorilla. It keeps **one window state per column**, and all columns of a row are interleaved in the same bitstream: row-major "flat chunks". So a single-column read must decode every column. See [[tritandb-code-map]].

## Relevance to a lightweight TSDB
- **Adapt.** Keep Gorilla as the simple, robust streaming baseline: it is what the WAL/head path can encode cheaply. For immutable blocks, evaluate **ALP** (best ratio and speed on decimal-origin doubles, SIMD-friendly) and **Chimp128**. Decimal-origin sensor data (e.g. `23.4` °C) is the common IoT case, and that is exactly where ALP and Elf shine. See [[alp-compression]], [[chimp-compression]] and [[elf-compression]].
- Store columns separately (columnar within a block), not interleaved. Deep-history single-column queries were the paper's own weak spot relative to columnar systems.

## See also
[[timestamp-compression]] · [[compression-landscape]] · [[alp-compression]] · [[chimp-compression]] · [[elf-compression]] · [[btrdb]] · [[prometheus-tsdb]]

## References
- Pelkonen et al., *Gorilla: A Fast, Scalable, In-Memory Time Series Database*, VLDB 2015: https://www.vldb.org/pvldb/vol8/p1816-teller.pdf
- Burtscher & Ratanaworabhan, *FPC: A High-Speed Compressor for Double-Precision Floating-Point Data*, IEEE TC 2009
- [[siow-2018-tritandb]], Section 4.2.2
