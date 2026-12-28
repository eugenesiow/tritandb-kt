---
title: io_uring and direct I/O
type: concept
tags: [io, io-uring, direct-io, linux, async]
sources: [jasny-2025-io-uring, https://arxiv.org/abs/2512.04859, https://vldb.org/pvldb/vol16/p2090-haas.pdf, https://mail.phoronix.com/news/Google-Restricting-IO_uring]
updated: 2026-12-28
---

# io_uring and direct I/O

**TL;DR.** io_uring (Linux 5.1+) is a pair of shared-memory ring buffers for submitting and completing batched async syscalls (storage and network). Combined with `O_DIRECT`, it lets a DB bypass the page cache and saturate NVMe. The 2025 PVLDB study by Jasny, Leis, Binnig et al. finds that **drop-in use gives almost nothing** (about 1.06–1.10×). Redesigning around it (batching, registered buffers, passthrough) gives about 2×. For a Pi-class TSDB, whose bottleneck is an SD card or USB SSD and a 4-core ARM CPU, io_uring is a **later optimisation, not a foundation**. It also carries security and portability baggage.

## Evidence
| Finding | Number | Source |
|---|---|---|
| Drop-in io_uring in a buffer manager / network shuffle | 1.06× / 1.10× | [[jasny-2025-io-uring]] |
| Designed around io_uring (batching, registered buffers) | 2.05× (storage case) | [[jasny-2025-io-uring]] |
| Guidelines applied to PostgreSQL's io_uring backend | +14% | [arXiv 2512.04859](https://arxiv.org/abs/2512.04859) |
| Modern NVMe needs co-designed engines to reach device bandwidth | — | [Haas & Leis, PVLDB 16 (2023)](https://vldb.org/pvldb/vol16/p2090-haas.pdf) |

## Caveats
- **Security.** In 2022, io_uring accounted for about 60% of the kernel exploits submitted to Google's kCTF bug bounty. Google disabled it on ChromeOS and production servers and restricted it on Android. **Docker's default seccomp profile blocks it** ([Phoronix](https://mail.phoronix.com/news/Google-Restricting-IO_uring), [Wikipedia](https://en.wikipedia.org/wiki/Io_uring)). A containerised edge deployment may not have it, so a fallback path is mandatory.
- **Kernel versions.** Edge devices run old vendor kernels, and many features need 5.19–6.x.
- **Direct I/O** needs aligned buffers (typically 4 KiB), its own caching, and gives up kernel readahead. On a 1 GB Pi, the page cache is often a *useful* shared cache for compressed blocks.
- **Language support.** Rust (`io-uring`, `tokio-uring`, `glommio`, `monoio`) is the most mature. Go's runtime doesn't use it natively. On the JVM it needs JNI or Panama (Netty has an incubator transport).

## Design guidance
1. Build the storage layer around **batched, positional I/O** (`pread`/`pwrite`, vectored `preadv`). That maps one-to-one onto io_uring later.
2. Keep one I/O abstraction (trait or interface) with `sync` and `io_uring` backends. Choose at runtime and fall back if setup returns EPERM or ENOSYS.
3. The WAL benefits most from simple sequential `write` + `fdatasync` with group commit. io_uring's linked `write→fsync` SQEs are a modest win.
4. Use io_uring for **parallel block prefetch during scans** in the cloud tier, where NVMe parallelism matters.

## Relevance to a lightweight TSDB
**Adapt later.** Design the I/O API to be batch-friendly, ship with portable sync I/O, and add io_uring as an opt-in backend for cloud NVMe. **Avoid** depending on it for correctness or as the only path.

## See also
[[mmap-pitfalls]] · [[write-ahead-log]] · [[flash-and-sd-card-wear]] · [[implementation-language-choice]] · [[jasny-2025-io-uring]]

## References
- [[jasny-2025-io-uring]]: https://arxiv.org/abs/2512.04859
- Haas & Leis, What Modern NVMe Storage Can Do: https://vldb.org/pvldb/vol16/p2090-haas.pdf
- Google restricting io_uring: https://mail.phoronix.com/news/Google-Restricting-IO_uring ; https://en.wikipedia.org/wiki/Io_uring
