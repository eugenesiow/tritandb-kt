---
title: Query processing on compressed data and late materialization
type: concept
tags: [query-execution, compression, late-materialization, simd, fastlanes]
sources: [abadi-2006-compressed-execution, https://duckdb.org/docs/current/internals/vector, https://duckdb.org/science/fastlanes, https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrblocks.pdf]
updated: 2026-12-28
---

# Query processing on compressed data

**TL;DR.** Column stores learned (Abadi et al., SIGMOD 2006) that operators can run **directly on compressed representations**. Examples: aggregate an RLE run as `value × length`, compare a predicate against a dictionary once instead of per row, or skip a FOR-encoded block whose `base + max_delta` can't satisfy the filter. **Late materialisation** decodes only the columns and positions that survive filters. Modern engines formalise this as *encoded vectors* (DuckDB constant/dictionary/FSST vectors, Velox encodings) and *SIMD-friendly lightweight codecs* (FastLanes, BtrBlocks). For time series the opportunities differ by column. **Timestamps** (delta-of-delta) admit O(1) range pruning per block and often per *run* of regular intervals. **Values** encoded with XOR (Gorilla/Chimp) are **opaque**: you must decode them. So the biggest practical win in a TSDB is **not decoding at all**, using block summaries ([[zone-maps]]), followed by **decoding fewer columns**.

## Techniques and their TS applicability
| Technique | Works on | TS applicability |
|---|---|---|
| Summary short-circuit (aggregate from block stats) | Any codec | **Highest.** Middle blocks of a range are never decoded ([[siow-2018-tritandb]]) |
| Predicate on min/max (zone map) | Any codec | Value filters `v > x` skip blocks ([[zone-maps]]) |
| RLE: aggregate runs | RLE, Delta-RLE (TritanDB's timestamp codec) | Regular timestamps become one run, so `count` in a time range is arithmetic. Also boolean and state columns |
| Dictionary: evaluate the predicate on the dictionary | Dict-encoded tags and strings | Tag columns in a wide table ([[high-cardinality]]) |
| FOR / bit-packing: compare in the packed domain | Integers, ALP-encoded decimals | ALP converts doubles to integers plus exponent, so filters and sums can run on integers ([[alp-compression]]) |
| XOR codecs (Gorilla, Chimp) | Floats | **No** direct operation; decode is sequential (Gorilla) or block-parallel (Chimp128 less so) |
| Late materialisation | Columnar blocks | Decode `ts`, find positions in [t1,t2], decode value columns only for those positions (or just the edge blocks) |
| Partial decompression (FastLanes) | 1024-value vectors | Decode only vectors overlapping the range ([FastLanes](https://duckdb.org/science/fastlanes)) |

## Evidence
- Abadi, Madden, Ferreira: column-wise compression improves locality, and operating on compressed data removes decompression cost for RLE and dictionary columns ([SIGMOD 2006 PDF](https://15721.courses.cs.cmu.edu/spring2016/papers/abadi-sigmod2006.pdf); [[abadi-2006-compressed-execution]]).
- DuckDB executes on constant, dictionary and FSST vectors. A DICT vector of 1024 values is a `uint8` array plus a dictionary pointer ([DuckDB vectors](https://duckdb.org/docs/current/internals/vector); [CWI](https://ir.cwi.nl/pub/35881/35881.pdf)).
- FastLanes reports up to ~20× faster decompression at similar ratio in early results, with compressed execution after SIMD bit-unpacking (preliminary, [DBDBD 2021](https://www.wis.ewi.tudelft.nl/assets/DBDBD2021_submissions/DBDBD2021_paper_10.pdf)).
- BtrBlocks cascades lightweight schemes (RLE, dictionary, FOR/bit-packing, FSST, Roaring) for fast decompression from data lakes ([BtrBlocks](https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrblocks.pdf)).

## Codec choice shapes query speed
This argues for a **codec-aware query layer**. The codec agents' choices ([[compression-landscape]]) should weigh "queryable without decode" alongside ratio:
- Timestamps: delta-of-delta or Delta-RLE with a block header `(t_first, t_last, count, regular_interval?)`. If `regular_interval` is set, the position of any `t` is `(t − t_first)/Δ`, a perfect "learned index" ([[learned-indexes]]).
- Values: ALP or FOR when the data is decimal-like (most IoT sensors, [[iot-data-characteristics]]). It is SIMD-decodable and integer-comparable. Gorilla/Chimp only when ALP fails.

## Relevance to a lightweight TSDB
**Adopt:** summary short-circuit, per-column decoding (late materialisation), RLE-aware timestamp handling, and dictionary-encoded tags. **Adapt:** pick vector-friendly value codecs so that decode feeds [[vectorized-execution]]. **Avoid:** complex compressed-domain operator zoos. A TSDB's query mix is too narrow to repay them beyond the cases above.

## See also
[[vectorized-execution]] · [[zone-maps]] · [[alp-compression]] · [[chimp-compression]] · [[gorilla-xor-compression]] · [[fastlanes]] · [[timestamp-compression]] · [[compression-landscape]] · [[abadi-2006-compressed-execution]]

## References
- Abadi, Madden, Ferreira, *Integrating Compression and Execution in Column-Oriented Database Systems*, SIGMOD 2006: https://15721.courses.cs.cmu.edu/spring2016/papers/abadi-sigmod2006.pdf
- DuckDB vectors: https://duckdb.org/docs/current/internals/vector
- FastLanes: https://duckdb.org/science/fastlanes
- BtrBlocks (SIGMOD 2023): https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrblocks.pdf
