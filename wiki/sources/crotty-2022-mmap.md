---
title: "Crotty, Leis, Pavlo (CIDR 2022): Are You Sure You Want to Use MMAP in Your DBMS?"
type: source
tags: [io, mmap, buffer-pool, page-cache]
sources: [https://db.cs.cmu.edu/mmap-cidr2022/, https://www.pdl.cmu.edu/ftp/Database/p13-crotty.pdf, https://vldb.org/cidrdb/2022/are-you-sure-you-want-to-use-mmap-in-your-database-management-system.html]
updated: 2026-12-28
---

# Crotty et al. 2022: mmap in DBMSs

**TL;DR.** A CIDR 2022 position-plus-experiments paper (CMU and TUM). It argues that file-backed `mmap` is not a suitable replacement for a DBMS buffer pool. It lists correctness problems (write ordering, error handling) and performance problems (TLB shootdowns, page-table contention, single-threaded eviction) that appear once the data exceeds memory. For a lightweight TSDB, it is the main argument for explicit `pread` + a bounded cache instead of mmap ([[mmap-pitfalls]]).

## Key claims
- **Transactional safety.** The OS can flush dirty pages at any time, so the DBMS must use CoW (MongoDB MMAPv1, 2× memory), user-space copies (SQLite) or shadow paging (LMDB, single writer).
- **I/O stalls.** Page faults are synchronous and unschedulable. There is no async prefetch beyond `madvise` hints.
- **Error handling.** I/O errors arrive as `SIGBUS`. Checksums must be validated on each access because pages can be silently evicted and reloaded.
- **Performance.** With a working set beyond RAM, random-read throughput collapsed once eviction started. Sequential scans across 10 NVMe SSDs stayed around 3 GB/s with mmap vs about 60 GB/s with direct I/O (figures as summarised by a [secondary write-up](https://yazeed1s.github.io/posts/mmap-databases/); verify against the PDF). Root causes: TLB shootdowns, page-table lock contention, single kswapd per NUMA node.
- **History.** MonetDB, MongoDB, LevelDB, LMDB, InfluxDB and others used mmap and later worked around it or abandoned it.
- **Guidance.** mmap may be acceptable when the data fits in memory and is read-mostly.

## Criticism
Symas (LMDB authors) argue that the paper compares raw access paths, not DBMS implementations, and ignores the cost of building a buffer pool ([Symas](https://www.symas.com/post/are-you-sure-you-want-to-use-mmap-in-your-dbms)).

## Relevance to a lightweight TSDB
**Adopt** the conclusion for writes and larger-than-RAM reads. **Adapt**: read-only mmap of immutable blocks is in the paper's safe zone when the data fits RAM (cloud). On a 1 GB Pi, prefer explicit I/O.

## See also
[[mmap-pitfalls]] · [[io-uring]] · [[fsync-and-durability]] · [[jasny-2025-io-uring]]

## References
- Paper and code: https://db.cs.cmu.edu/mmap-cidr2022/ ; PDF: https://www.pdl.cmu.edu/ftp/Database/p13-crotty.pdf
- Symas rebuttal: https://www.symas.com/post/are-you-sure-you-want-to-use-mmap-in-your-dbms
- Secondary summary: https://yazeed1s.github.io/posts/mmap-databases/
