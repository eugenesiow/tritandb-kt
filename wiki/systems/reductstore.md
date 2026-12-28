---
title: ReductStore
type: system
tags: [edge, blob-storage, time-indexed, rust, robotics, iiot, retention, replication]
sources: [https://github.com/reductstore/reductstore, https://dev.to/anthonycvn/the-minio-alternative-for-time-series-based-data-5a1e, https://dev.to/reductstore/reductstore-vs-minio-influxdb-on-lte-network-who-really-wins-the-speed-race-5c0g, https://azuremarketplace.microsoft.com/en-US/marketplace/apps/reductstorellc1689939980623.reductstore]
updated: 2026-12-28
---

# ReductStore

**TL;DR.** ReductStore is an Apache-2.0, Rust, **time-indexed object (blob) store** for robotics and industrial IoT. Records are binary payloads (images, vibration windows, ROS bags, logs) with a timestamp and labels, in `bucket → entry → record`. Its distinctive edge features are **capacity-based FIFO quotas** (the disk becomes a ring buffer) and **label-filtered append-only replication** to a cloud instance. It is not a numeric TSDB (no compression codecs for floats, no aggregation engine), but it is the best reference design for *edge retention + selective sync*.

## Features
| Feature | Detail | Source |
|---|---|---|
| Data model | Buckets → entries (e.g. `camera-1`) → timestamped records with payload + labels | [GitHub](https://github.com/reductstore/reductstore) |
| Query | Time range + label conditions (`when` filter, `$eq` etc.) | same |
| Retention | FIFO quota per bucket: delete oldest only when the quota is reached; lifecycle policies | same; [dev.to (vendor)](https://dev.to/anthonycvn/the-minio-alternative-for-time-series-based-data-5a1e) |
| Replication | To another ReductStore by entry and label conditions (e.g. only error-labelled frames) | [GitHub](https://github.com/reductstore/reductstore) |
| Deployment | Docker `reduct/store`, Linux binary, snap, Azure IoT Edge module | GitHub; [Azure Marketplace](https://azuremarketplace.microsoft.com/en-US/marketplace/apps/reductstorellc1689939980623.reductstore) |
| Performance | Vendor claims vs MinIO and InfluxDB over LTE | [dev.to (vendor)](https://dev.to/reductstore/reductstore-vs-minio-influxdb-on-lte-network-who-really-wins-the-speed-race-5c0g) |

## Relevance to a lightweight TSDB
**Adopt the ideas**: FIFO quota as the edge's last-resort retention ([[retention-and-ttl]]) and label-filtered replication ([[edge-cloud-sync]]). It is complementary: a numeric TSDB for scalars and ReductStore-style blob records for high-rate waveforms or images. Supporting "blob series" (opaque payload per timestamp) is a cheap feature that widens the IoT use cases.

## See also
[[retention-and-ttl]] · [[edge-cloud-sync]] · [[implementation-language-choice]] · [[lightweight-systems-landscape]]

## References
- https://github.com/reductstore/reductstore
- Vendor articles: https://dev.to/anthonycvn/the-minio-alternative-for-time-series-based-data-5a1e ; https://dev.to/reductstore/reductstore-vs-minio-influxdb-on-lte-network-who-really-wins-the-speed-race-5c0g
