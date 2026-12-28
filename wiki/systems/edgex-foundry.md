---
title: EdgeX Foundry (LF Edge IoT platform)
type: system
tags: [edge, iot, platform, go, retention]
sources: [https://www.edgexfoundry.org/software/releases/, https://hub.docker.com/r/edgexfoundry/core-data, https://lf-edgexfoundry.atlassian.net/wiki/x/1S2y]
updated: 2026-12-28
---

# EdgeX Foundry

**TL;DR.** EdgeX Foundry is a Linux Foundation (LF Edge) vendor-neutral **edge IoT middleware**: Go microservices for device connectivity (MQTT, Modbus, BACnet, …), Core Data, rules and export. It is not a TSDB. **Core Data** persists readings in Redis (historical default) and, since the **Odessa (4.0)** release, **PostgreSQL by default**, citing integrity, backup and restore. Napa (3.1) added count-based retention with automatic purge ([releases](https://www.edgexfoundry.org/software/releases/), [Odessa wiki](https://lf-edgexfoundry.atlassian.net/wiki/x/1S2y)).

## Relevance to a lightweight TSDB
It is an **integration target**, not a competitor. EdgeX deployments need a compact time-series store more than Redis or Postgres. Offer an EdgeX application-service export (or MQTT subscription on the EdgeX message bus) so our TSDB can replace Core Data persistence on Pi-class gateways. The move to Postgres shows that integrity and backup matter more to industrial users than raw speed ([[edge-cloud-sync]]).

## See also
[[ingestion-protocols]] · [[retention-and-ttl]] · [[edge-cloud-sync]] · [[lightweight-systems-landscape]]

## References
- https://www.edgexfoundry.org/software/releases/
- https://hub.docker.com/r/edgexfoundry/core-data (note: still says Redis default; possibly stale)
