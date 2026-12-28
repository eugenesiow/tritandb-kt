---
title: "fsyncgate (2018): PostgreSQL and Linux fsync error semantics"
type: source
tags: [durability, fsync, postgresql, linux]
sources: [https://wiki.postgresql.org/wiki/Fsync_Errors, https://danluu.com/fsyncgate/, https://lwn.net/Articles/752063/, https://www.percona.com/blog/2019/02/22/postgresql-fsync-failure-fixed-minor-versions-released-feb-14-2019/]
updated: 2026-12-28
---

# fsyncgate (2018)

**TL;DR.** In March 2018, Craig Ringer reported on pgsql-hackers that PostgreSQL could silently lose data. A checkpoint's fsync returned EIO, PostgreSQL retried, and the retry *succeeded* because Linux had cleared the error flag and marked the failed dirty pages clean. The fix (November 2018, backpatched to 9.4–11; released 2019-02-14) makes PostgreSQL **PANIC on fsync failure** and recover from the WAL. This is the origin of the now-standard rule "never retry fsync" ([[fsync-and-durability]]).

## Key facts
- Linux reports a write-back error to one fsync caller, then clears it (AS_EIO). ext4 may keep the new contents in cache marked clean ([Andres Freund](https://www.postgresql.org/message-id/20180427222842.in2e4mibx45zdth5@alap3.anarazel.de)).
- Linux 4.13 improved error reporting (errseq_t), but buffers may still be discarded and old data read back ([PG wiki](https://wiki.postgresql.org/wiki/Fsync_Errors)).
- Fix commit by Thomas Munro: [message](https://www.postgresql.org/message-id/E1gObR6-00023g-5u@gemulon.postgresql.org); release notes summary by [Percona](https://www.percona.com/blog/2019/02/22/postgresql-fsync-failure-fixed-minor-versions-released-feb-14-2019/).
- Coverage: [LWN "PostgreSQL's fsync() surprise"](https://lwn.net/Articles/752063/); thread archive at [danluu.com/fsyncgate](https://danluu.com/fsyncgate/).
- Led to [[rebello-2020-fsync]], which showed other DBs were affected too.

## Relevance to a lightweight TSDB
**Adopt** crash-on-fsync-error with WAL replay. A TSDB's WAL must contain everything needed to rebuild what was lost from the page cache.

## See also
[[fsync-and-durability]] · [[rebello-2020-fsync]] · [[write-ahead-log]]

## References
- https://wiki.postgresql.org/wiki/Fsync_Errors
- https://danluu.com/fsyncgate/
- https://lwn.net/Articles/752063/
