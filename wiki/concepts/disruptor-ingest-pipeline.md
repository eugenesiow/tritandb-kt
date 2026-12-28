---
title: TritanDB ingest pipeline (ZeroMQ broker + Disruptor ring buffer)
type: concept
tags: [ingestion, disruptor, zeromq, ring-buffer, tritandb, architecture]
sources: [siow-2018-tritandb]
updated: 2026-12-28
---

# TritanDB ingest pipeline: request-reply broker + Disruptor

**TL;DR.** TritanDB puts a protocol-agnostic **ZeroMQ Router/Dealer broker** in front of an **LMAX Disruptor ring buffer**. Ingest and query requests become events in the ring. Independent consumers (a **journaler** for crash recovery, the **QRB** for ingest, and a **query processor**) read slots without locks, using sequence barriers. Messages are protobuf. The single-writer, pre-allocated ring avoids contention and GC churn. That gave ingest rates 1.5× to 1000× higher than 2017-era competitors, on servers and on a Raspberry Pi.

## Design ([[siow-2018-tritandb]], Section 6.1, Fig. 12)
```
client ─Req→ [Router | Dealer] ──event──► Ring Buffer ──► slot 19: Journaler (WAL; can shard odd/even slots)
        ←Rep─ (WS / Comet)                 ▲               ├► slot 6:  QRB (deserialise row → reorder → memtable)
                     ▲                     │               └► slot 5:  Query Processor ──result──► Dealer → Router → client
                     └─────────────────────┘
```
- **Broker.** A ZeroMQ Router (frontend, for clients) and Dealer (backend, for the worker). Any protocol (CoAP, MQTT, HTTP) can sit in front of it. Replies are asynchronous and carry the client address. Over HTTP they are chunked through Comet long-polling or WebSockets.
- **Disruptor.** The producer claims a slot with a *write counter*, fills it, and publishes by advancing the *read counter* (cursor). Consumers wait on a memory barrier and never overtake the cursor. Entries are pre-allocated, so the hot path does no allocation and stays cache-friendly.
- **Journaler.** It records ring entries for recovery, so it acts as a [[write-ahead-log]]. Two journalers can split even and odd slots. Fsync policy, group commit, checksums and replay are **not described**.
- The QRB consumer has to **copy and deserialise** each row, which the paper notes as a cost.

## In this repo
- `src/main/kotlin/com/tritandb/engine/server/ZmqServer.kt` and `ZmqReqRepServer.kt`: the ZeroMQ servers (jeromq 0.4).
- `src/main/kotlin/com/tritandb/engine/tsc/testDisruptor.kt`: a Disruptor experiment.
- `protobuf/EventProtos.proto` and `tsc/data/DisruptorEvent.kt`: the message and event types.
- The journaler is not present as a separate component. See [[tritandb-code-map]].

## Assessment
| Good | Questionable today |
|---|---|
| The single-writer principle and pre-allocation are still best practice ([[ring-buffer-ingestion]]) | Routing *queries* through the ingest ring couples query latency to ingest load |
| Protocol-agnostic core | ZeroMQ adds a dependency and a non-standard client protocol. Users expect HTTP plus line protocol, Prometheus remote-write, OTLP or MQTT ([[ingestion-protocols]]). |
| Journal as a ring consumer, off the critical path | Durability semantics (when is an ack safe?) are undefined. See [[fsync-and-durability]]. |

## Relevance to a lightweight TSDB
**Adapt.** Keep a lock-free single-writer ingest queue with **batching** and **group-commit WAL**. Acknowledge writes only after the WAL fsync, or offer an explicit async mode. Serve queries on a separate path that reads an immutable snapshot (head + blocks). Replace ZeroMQ with standard protocols over HTTP, plus optionally MQTT or Arrow Flight.

## See also
[[ring-buffer-ingestion]] · [[write-ahead-log]] · [[ingestion-protocols]] · [[quantum-reordering-buffer]] · [[lightweight-systems-landscape]] · [[tritandb]]

## References
- [[siow-2018-tritandb]], Section 6.1
- LMAX Disruptor: https://lmax-exchange.github.io/disruptor/
- ZeroMQ guide (Router/Dealer): https://zguide.zeromq.org/
