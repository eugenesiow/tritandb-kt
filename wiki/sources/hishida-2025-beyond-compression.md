---
title: "Hishida, Liu, Paparrizos & Elmore (2025): Beyond Compression — A Comprehensive Evaluation of Lossless Floating-Point Compression"
type: source
tags: [compression, floating-point, benchmark, query-on-compressed, paper]
sources: [https://www.vldb.org/pvldb/vol18/p4396-hishida.pdf]
updated: 2026-12-28
---

# Hishida et al. 2025: Beyond Compression (PVLDB 18(11): 4396–4409)

**TL;DR.** The authors implemented Gorilla, Chimp, Chimp128, Elf, BUFF, Sprintz (quantised), ALP, Gzip, Snappy and Zstd in Rust, in one columnar file format (EBI). They evaluate not just ratio and speed but **query operators on compressed data** (filter, materialise, sum) and ML queries (distance, k-NN). This is the most system-relevant float-codec benchmark as of 2025.

## Key findings
- Ratio ranking: **Gzip > Zstd > ALP > Elf**. "ALP also achieves the highest compression and decompression throughput."
- "ALP is the best choice when SIMD instructions are enabled". Zstd is a strong all-rounder, especially on non-time-series data. "For time-series data, Buff is a good choice" because of in-situ query support and data skipping.
- The XOR family (including Elf) has "relatively low throughput" and no random access, since decoding each value needs the previous one.
- On-disk, Snappy "is no longer faster than Zstd and Gzip due to poor compression ratio".
- On AVX-512, only ALP gains throughput (auto-vectorisation), and I/O masks the gain.
- Defines lossless as "no information on a defined precision given by the schema", which is wider than IEEE-bit exactness.
- Calls for evaluation on heterogeneous hardware, "from SIMD-less CPUs to GPU". Edge evaluation remains future work.

## Pages updated
[[alp-compression]] · [[buff-compression]] · [[elf-compression]] · [[general-purpose-compressors]] · [[compression-landscape]]

## References
- https://www.vldb.org/pvldb/vol18/p4396-hishida.pdf ; DOI 10.14778/3749646.3749701
- Code: https://github.com/lemolatoon/ebi
