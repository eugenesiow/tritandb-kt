---
title: fsync semantics, failures and durability
type: concept
tags: [durability, fsync, crash-consistency, linux, filesystems]
sources: [fsyncgate-2018, rebello-2020-fsync, https://wiki.postgresql.org/wiki/Fsync_Errors, https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai]
updated: 2026-12-28
---

# fsync and durability

**TL;DR.** `fsync()` is the only portable way to know data reached stable storage, and it is both **slow** (milliseconds on flash, worse on SD cards) and **subtly unreliable on error**. Since 2018 ("fsyncgate"), the accepted rule is: **if fsync fails, assume the dirty pages are gone. Do not retry. Crash and recover from the WAL.** The ATC'20 study showed that ext4, XFS and Btrfs all mark pages clean after a failed write-back, and that none of PostgreSQL, LMDB, LevelDB, SQLite or Redis handled fsync failure correctly. A lightweight TSDB should be designed so that "panic and replay" is cheap.

## What goes wrong
| Pitfall | Detail | Source |
|---|---|---|
| Error reported once, then cleared | Linux reports EIO to one fsync caller, then clears the flag. A retry "succeeds" and data is silently lost | [fsyncgate thread](https://danluu.com/fsyncgate/), [LWN](https://lwn.net/Articles/752063/) |
| Pages marked clean after failure | ext4 keeps the *new* contents in cache marked clean, so reads look fine until eviction. Then the old data reappears | [Rebello et al. ATC'20](https://www.usenix.org/conference/atc20/presentation/rebello) |
| Error lost across fds | Before Linux 4.13, an error could be consumed by another process or fd. 4.13 improved this (errseq) | [PG wiki](https://wiki.postgresql.org/wiki/Fsync_Errors) |
| New file not durable | fsync on a file doesn't persist its directory entry. You must fsync the parent dir after create or rename | [Pillai OSDI'14](https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai) |
| `fdatasync` vs `fsync` | fdatasync skips non-essential metadata (mtime). It is safe for pre-allocated WAL segments, but not if the file size changed | man fdatasync |
| Lying devices | Consumer SSDs and SD cards may ack flushes from volatile cache. Power-loss tests are the only proof | [Percona: consumer SSD fsync](https://www.percona.com/blog/why-consumer-ssd-reviews-are-useless-for-database-performance-use-case/) |
| macOS | `fsync` doesn't flush the drive cache. You need `F_FULLFSYNC` | Apple man page |

**PostgreSQL's fix** (Nov 2018, backpatched to 9.4 through 11): PANIC on fsync failure and recover from the last checkpoint and WAL ([commit](https://www.postgresql.org/message-id/E1gObR6-00023g-5u@gemulon.postgresql.org), [Percona](https://www.percona.com/blog/2019/02/22/postgresql-fsync-failure-fixed-minor-versions-released-feb-14-2019/)).

## Cost of fsync (reported)
- A consumer SSD: ~3.5 ms per single-thread fsync, about 300/s ([Percona](https://www.percona.com/blog/why-consumer-ssd-reviews-are-useless-for-database-performance-use-case/)).
- Spinning disks: 10–50 ms. SD cards: no rigorous public numbers found. **Measure on target hardware** with `fio --fsync=1` (p50 and p99).
- Implication: per-write fsync caps a Pi at a few hundred acks/s. **Group commit** ([[write-ahead-log]]) is mandatory.

## Durability contract for a TSDB
1. Ack means "in WAL and fsynced", unless the client opted into async mode.
2. On any fsync or write-back error: log, **abort the process**, replay the WAL on restart. A supervisor (systemd) restarts it.
3. Immutable blocks are written to a temp file → fsync the file → rename → fsync the dir. A torn block is never visible.
4. Checksum blocks as well as WAL records, so silent media corruption is caught on read ([[flash-and-sd-card-wear]]).
5. Test it with fault injection: a simulated disk that drops unsynced writes and fails fsync ([[deterministic-simulation-testing]]). Also real power-pull tests on the Pi.

## Relevance to a lightweight TSDB
**Adopt** panic-on-fsync-error, dir-fsync, temp+rename for immutable files, and explicit durability modes. **Avoid** relying on mmap writes for durability ([[mmap-pitfalls]]), and avoid any retry loop around fsync.

## See also
[[write-ahead-log]] · [[mmap-pitfalls]] · [[flash-and-sd-card-wear]] · [[deterministic-simulation-testing]] · [[rebello-2020-fsync]] · [[fsyncgate-2018]]

## References
- [[fsyncgate-2018]]; https://wiki.postgresql.org/wiki/Fsync_Errors
- [[rebello-2020-fsync]]; https://www.usenix.org/conference/atc20/presentation/rebello
- Pillai et al., OSDI 2014: https://www.usenix.org/conference/osdi14/technical-sessions/presentation/pillai
- Percona, consumer SSD fsync: https://www.percona.com/blog/why-consumer-ssd-reviews-are-useless-for-database-performance-use-case/
