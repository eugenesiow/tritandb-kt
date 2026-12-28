---
title: "Abadi, Madden, Ferreira 2006 — Integrating Compression and Execution in Column-Oriented Database Systems"
type: source
tags: [query-execution, compression, column-store, late-materialization]
sources: [https://15721.courses.cs.cmu.edu/spring2016/papers/abadi-sigmod2006.pdf]
updated: 2026-12-28
---

# Abadi, Madden, Ferreira (2006). *Integrating Compression and Execution in Column-Oriented Database Systems*. SIGMOD 2006

**TL;DR.** In C-Store, column storage makes adjacent values similar, which improves compression. The paper shows that operators can work **directly on compressed blocks** (RLE runs, dictionary codes, bit-vectors) through a common block interface that exposes properties such as "is one value", "is sorted" and "run length". This avoids decompression and processes many values per operation. Lightweight schemes such as RLE and dictionary pay off most when sorted. Heavyweight schemes (LZ) must be decompressed first.

## Key lessons
| Lesson | TS implication |
|---|---|
| Sorted columns → long RLE runs → operate on runs | Regular timestamps (Delta-RLE) become arithmetic; state/boolean fields compress to runs |
| Expose codec properties to operators | Block headers should advertise `regular_interval`, `constant`, `min/max` |
| Heavyweight codecs block compressed execution | XOR float codecs (Gorilla) must be decoded. Prefer ALP/FOR when possible ([[query-on-compressed-data]]) |
| Late materialisation | Decode only the needed columns and positions |

## See also
[[query-on-compressed-data]] · [[vectorized-execution]] · [[timestamp-compression]]

## References
- https://15721.courses.cs.cmu.edu/spring2016/papers/abadi-sigmod2006.pdf
