---
title: mmap pitfalls for database I/O
type: concept
tags: [io, mmap, buffer-pool, page-cache, storage-engine]
sources: [crotty-2022-mmap, https://yazeed1s.github.io/posts/mmap-databases/, https://www.symas.com/post/are-you-sure-you-want-to-use-mmap-in-your-dbms]
updated: 2026-12-28
---

# mmap pitfalls

**TL;DR.** Mapping data files with `mmap` and letting the OS page cache act as the buffer pool is tempting: no buffer manager code, zero-copy reads. Crotty, Leis and Pavlo (CIDR 2022) argue it is the wrong default. It breaks write ordering for transactions, page faults are blocking stalls the DB can't schedule, I/O errors arrive as `SIGBUS`, and eviction under memory pressure collapses throughput (TLB shootdowns, single kswapd). For a TSDB the picture is more nuanced. Immutable, read-mostly, compressed blocks are close to the paper's own "mmap is OK" case. Writes and durability must never go through mmap.

## The four problems ([[crotty-2022-mmap]])
| Problem | Why | TSDB impact |
|---|---|---|
| Transactional safety | The kernel may write back a dirty mapped page any time, even before the WAL record. Workarounds: MAP_PRIVATE CoW (2× memory, MongoDB MMAPv1), copy into user buffers (SQLite), shadow paging (LMDB, single writer) | **Avoid** mmap for the mutable head. Write immutable blocks with `write()` + fsync |
| I/O stalls | A page fault blocks the thread; no async fault. `madvise` is only a hint | A cold-scan query on a Pi with an SD card stalls unpredictably |
| Error handling | Media errors on page-in become `SIGBUS`, and must be handled in a signal handler. Checksums must be verified on every access | Hard in JVM, Go and Rust alike |
| Performance under eviction | TLB shootdown IPIs to all cores, page-table contention, one kswapd per NUMA node | Random reads on a larger-than-RAM set fell to near zero, then about half of O_DIRECT. Sequential scan stayed ~3 GB/s vs ~60 GB/s with direct I/O on 10 NVMe drives (as summarised by [this write-up](https://yazeed1s.github.io/posts/mmap-databases/)) |

**Rebuttal.** Symas (LMDB) argues the paper benchmarks raw access, not DBMS implementations, and ignores the complexity cost of a buffer pool. It maintains that LMDB's shadow-paged ACID is safe ([Symas](https://www.symas.com/post/are-you-sure-you-want-to-use-mmap-in-your-dbms)).

**Who moved off mmap:** MongoDB (MMAPv1 removed in 2019), InfluxDB (I/O spikes past a few GB) and RocksDB (forked partly to escape LevelDB's mmap). Prometheus TSDB still mmaps immutable chunks and blocks; see [[prometheus-tsdb]]. QuestDB uses mmap heavily for column files; see [[questdb]].

## When mmap is acceptable in a TSDB
- Read-only, immutable, checksummed segment files, **when the working set fits in RAM**. This is the paper's stated safe zone and also Prometheus' pattern for persisted blocks.
- Small metadata or index files.
- Not for: the WAL, the mutable head, anything needing write ordering, or larger-than-RAM scans on a Pi with 1–4 GB RAM.

On a Raspberry Pi the eviction pathology appears early: RAM is small, the SD card is slow, and a long-range query can evict the head's hot pages. An explicit, small block cache (LRU of decompressed blocks) plus `pread` gives predictable memory, which is a key footprint property.

## Relevance to a lightweight TSDB
**Default: explicit `pread`/`pwrite` with a bounded block cache.** Optional: mmap for immutable blocks behind a feature flag, cloud only. Verify checksums on decompress (cheap, since blocks are decompressed anyway). **Avoid** mmap-based writes entirely. TritanDB's immutable per-series files ([[trtable]]) suit the read-only pattern if they are ever mmapped.

## See also
[[io-uring]] · [[fsync-and-durability]] · [[crotty-2022-mmap]] · [[prometheus-tsdb]] · [[questdb]] · [[trtable]] · [[lightweight-systems-landscape]]

## References
- [[crotty-2022-mmap]]: https://db.cs.cmu.edu/mmap-cidr2022/
- Secondary summary with numbers: https://yazeed1s.github.io/posts/mmap-databases/
- Symas rebuttal: https://www.symas.com/post/are-you-sure-you-want-to-use-mmap-in-your-dbms
