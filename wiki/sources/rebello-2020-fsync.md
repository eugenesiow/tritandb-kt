---
title: "Rebello et al. (USENIX ATC 2020): Can Applications Recover from fsync Failures?"
type: source
tags: [durability, fsync, filesystems, crash-consistency]
sources: [https://www.usenix.org/conference/atc20/presentation/rebello, https://dassl-uiuc.github.io/pdfs/papers/cuttlefs-tos.pdf]
updated: 2026-12-28
---

# Rebello et al. 2020: fsync failures

**TL;DR.** Anthony Rebello, Yuvraj Patel, Ramnatthan Alagappan, Andrea and Remzi Arpaci-Dusseau (Wisconsin), ATC 2020, pp. 753–767; extended in ACM TOS 2021. They inject write-back failures beneath ext4, XFS and Btrfs, then study PostgreSQL, LMDB, LevelDB, SQLite and Redis. Findings: file systems **mark pages clean after a failed write-back** (in-memory content and error reporting differ by FS), and **none of the five applications recovers correctly**. Outcomes include data loss, corruption and wrong results. It formalises the 2018 [[fsyncgate-2018]] lesson. (Note: sometimes mis-cited as "Rajan 2020"; the first author is Rebello.)

## Key claims
- All three filesystems mark pages clean after a failure, and certain block-write failures make the FS unavailable (remount read-only).
- Page content after failure differs: some keep the new (unpersisted) data in cache, so reads lie until eviction.
- Application strategies (retry, ignore, crash) are each insufficient alone. Recovery needs the app to keep its own copy of unpersisted data (i.e. a WAL it can replay) and to treat fsync failure as fatal for the affected state.
- The authors built CuttleFS, a FUSE FS that emulates the different post-failure behaviours, for testing ([TOS PDF](https://dassl-uiuc.github.io/pdfs/papers/cuttlefs-tos.pdf)).

## Relevance to a lightweight TSDB
**Adopt** panic-and-replay on fsync error. Include a CuttleFS-like failure mode in the simulated disk ([[deterministic-simulation-testing]]).

## See also
[[fsync-and-durability]] · [[fsyncgate-2018]] · [[write-ahead-log]] · [[deterministic-simulation-testing]]

## References
- https://www.usenix.org/conference/atc20/presentation/rebello
- TOS extended version: https://dassl-uiuc.github.io/pdfs/papers/cuttlefs-tos.pdf
