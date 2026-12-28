---
title: Columnar file formats beyond Parquet (Arrow IPC, TsFile, Lance, Vortex, BtrBlocks, Nimble)
type: concept
tags: [file-format, columnar, arrow, lance, vortex, btrblocks, nimble, tsfile]
sources: [zhao-2024-tsfile, pace-2025-lance, https://vortex.dev, https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrblocks.pdf, https://github.com/facebookexternal/nimble, https://arxiv.org/abs/2304.05028]
updated: 2026-12-28
---

# Columnar file formats (2018–2026)

**TL;DR.** After a decade of Parquet/ORC, 2022–2026 brought a wave of new formats. Each targets a Parquet weakness: **random access** (Lance, Vortex), **decode speed and cascaded lightweight encodings** (BtrBlocks, Vortex, FastLanes), **very wide schemas** (Nimble), or **IoT device/series structure** (TsFile). Arrow IPC/Feather is the zero-copy in-memory/IPC layout, not a compressed storage format. For a lightweight TSDB, the lesson is in the *ideas* (cascaded encodings, small decode units, per-series grouping, stats everywhere) more than in adopting any one format. Most are Rust/C++ and pre-1.0.

## Comparison
| Format | Origin | Core idea | Relevance to TS | Maturity |
|---|---|---|---|---|
| [[parquet]] | Apache (2013) | Row groups → column chunks → pages. Thrift footer | Universal cold/exchange format | Mature |
| **Arrow IPC / Feather v2** | Apache Arrow | Arrow buffers on disk, optional LZ4/ZSTD per buffer. mmap-able, zero-copy | Great for hot-path IPC and Flight. No file-level index, so reads deserialize whole batches ([[zhao-2024-tsfile]]) | Mature |
| **TsFile** | Tsinghua / Apache (TLP 2024) | Device chunk groups → series chunks → pages with stats. 2-level B-tree series index. Bloom filter | Built for IoT. Aligned (shared-time) series. Copy-without-decode compaction | Production in IoTDB ([[zhao-2024-tsfile]]) |
| **BtrBlocks** | TUM, SIGMOD 2023 | Per-block **cascaded** lightweight encodings (RLE, dict, FOR, bit-packing, Pseudodecimal for floats) chosen by sampling, no heavyweight codec | ~2.2× faster scans and ~1.8× cheaper than Parquet on Public BI data (authors) ([paper](https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrblocks.pdf)) | Research. Ideas absorbed into Vortex (`vortex-btrblocks`, cascade ≤3 levels, [docs.rs](https://docs.rs/vortex-btrblocks)) |
| **Lance** (v2.1) | LanceDB | Structural encodings: mini-block (4–8 KiB) and full-zip. No row groups. Versioned datasets | Fast point lookups (latest value, sample at t) without a big page-offset cache ([[pace-2025-lance]]) | Production for ML/vector |
| **Vortex** | Spiral → Linux Foundation (LF AI & Data) | Extensible encodings incl. BtrBlocks-style cascades and FastLanes. Compute on compressed arrays. Pluggable layouts | Vendor claims (vortex.dev, as of 2026-12-28): 6.4× faster scans, 2.5× faster writes, 38× faster random access, 12% smaller than Parquet. Integrations: DuckDB, DataFusion, Spark | Pre-1.0 (0.9x) |
| **Nimble** | Meta | Replacement for ORC/DWRF for **very wide** ML tables (thousands of streams). Decouples stream encoding from layout. Cascading encodings, pluggable selection. Optional cluster index in footer | Low relevance (TS tables are narrow), but cascading-encoding API is instructive ([repo](https://github.com/facebookexternal/nimble)) | Tied to Velox ([[pedreira-2022-velox]]) |

## Cross-cutting findings
- Zeng et al. (VLDB 2023): no clear size winner between Parquet and ORC. Dictionary encoding is broadly effective. Parquet decodes faster thanks to simpler integer encodings. Both under-use CPU due to oversized chunks. Future formats need metadata laid out for random access to per-column info ([arXiv 2304.05028](https://arxiv.org/abs/2304.05028)).
- **Small decode units win** for selective access: Lance mini-blocks 4–8 KiB, PromTCS 4 KB slabs, TrTable 64 KB blocks, Prometheus ~1–2 KB chunks ([[block-size-tradeoffs]]).
- **Lightweight cascades beat heavyweight codecs on decode speed** (BtrBlocks, FastLanes, ALP: see [[alp-compression]]), which matters on a Pi's weak cores.

## Relevance to a lightweight TSDB
- **Adopt** ideas: per-block encoding chosen by sampling (BtrBlocks), stats in every block header, per-device grouping with shared timestamps (TsFile aligned series), and small fixed-size decode units.
- **Adapt:** keep a simple native per-series block format for hot data. Export closed partitions to **Parquet** for interoperability. Watch **Vortex** as a future cold format once it reaches 1.0 and has a JVM reader.
- **Avoid:** making a pre-1.0 Rust format a hard dependency of a JVM/Kotlin engine ([[implementation-language-choice]]).

## See also
[[parquet]] · [[pace-2025-lance]] · [[zhao-2024-tsfile]] · [[chimp-compression]] · [[alp-compression]] · [[vectorized-execution]] · [[query-on-compressed-data]] · [[storage-engine-landscape]]

## References
- BtrBlocks (Kuschewski et al., SIGMOD 2023): https://www.cs.cit.tum.de/fileadmin/w00cfj/dis/papers/btrblocks.pdf
- Vortex: https://vortex.dev ; LF press release: https://www.linuxfoundation.org/press/lf-ai-data-foundation-hosts-vortex-project-to-power-high-performance-data-access-for-ai-and-analytics
- vortex-btrblocks crate: https://docs.rs/vortex-btrblocks
- Nimble: https://github.com/facebookexternal/nimble
- Zeng et al., PVLDB 17(2) 2023: https://arxiv.org/abs/2304.05028
- [[pace-2025-lance]], [[zhao-2024-tsfile]]
