---
title: Characteristics of IoT time-series data
type: concept
tags: [iot, workload, data-model, design-input]
sources: [siow-2018-tritandb]
updated: 2026-12-28
---

# Characteristics of IoT time-series data

**TL;DR.** In surveys of more than 30k public IoT schemata (Dweet.io, Sparkfun, Array of Things, LSD, OpenEnergy Monitor, ThingSpeak), IoT data is **flat** (99%+), **wide** (80% have ≥2 fields and 57% have ≥5, but rarely more than 8), and **numerical** (83–100% of fields). It is a **mix of evenly and unevenly spaced** series (62% unevenly spaced on Dweet.io). These four facts are the main design inputs for a lightweight TSDB. They differ from DevOps telemetry, which is narrow (one value per series), has very many series, and is regularly scraped.

## Findings ([[siow-2018-tritandb]], Section 3, Table 2)

| Study | # schemata | Flat | Wide | Numeric | Periodic | MAD=0 (≈evenly spaced) |
|---|---|---|---|---|---|---|
| Dweet.io | 11,560 | 99.2% | 80.0% | 87.2% | — | 37.9% even |
| SparkFun | 614 | 100 | 76.3 | 93.5 | 0.0 | 27.6 |
| Array of Things | 18 | 100 | 50.0 | 100 | 0.0 | 100 |
| LSD Blizzard | 4,702 | 100 | 98.8 | 97.0 | 0.004 | 91.8 |
| OpenEnergy Monitor | 9,033 | 100 | 52.5 | 100 | — | — |
| ThingSpeak | 9,007 | 100 | 84.1 | 83.2 | 0.004 | 46.9 |

- Common field sets: inertial `tilt_x/y/z` (31.3% of Dweet.io), system metrics (9.8%), temperature and humidity (1.1%).
- String fields are rare (4.7%). The most common are `name`, `message` and `raw`.
- **Spacing is measured** by the Median Absolute Deviation of timestamp deltas: `MAD = median(|X − median(X)|)`. MAD=0 means the series is roughly evenly spaced, even when there is jitter. The IQR of deltas is a second signal.
- Event-triggered sensors (a smart bulb that reports only on state change) produce **unevenly spaced** series. They save energy and time precision, but need heartbeats to bound the error from missed signals.

## Semantic / RDF IoT data
- RDF sensor data splits into three parts: *device metadata* (0.17%), *observation metadata* (87.3%) and *observation data* (12.5%), measured on LSD Blizzard with 108M triples.
- Observation metadata is mostly UUID identifiers (`obs1`, `data1`, `time1`) that link value to time. **None of the 21 benchmark queries project them.** That is why they can be *virtualised* by a mapping instead of stored. See [[map-match-operate]] and [[semantic-iot-models]].

## Design implications
| Fact | Implication |
|---|---|
| Wide, flat rows | Store a **row group per device** (many columns sharing one timestamp column) rather than one series per field. This amortises timestamp cost. TritanDB's "flat chunk" interleaves all columns of a row. |
| Numerical | Specialised float and int codecs pay off ([[compression-landscape]]). Strings can use a simple dictionary. |
| Uneven spacing | No fixed-interval ring buffers (RRDTool or Whisper style). Timestamp codecs must adapt ([[timestamp-compression]]). Analytics must handle irregular data ([[unevenly-spaced-time-series]]). |
| Even spacing common too | Delta-of-delta collapses to about 1 bit per timestamp. Run-length or "regular" timestamp detection is a big win. |
| Few fields (≤8 usually) | Row-oriented block encoding is viable. A columnar layout still wins for deep-history single-column queries. |
| Out-of-order arrival (wireless, buffering) | Need a reorder window or LSM-style merge ([[quantum-reordering-buffer]], [[out-of-order-ingestion]]). |

## Relevance to a lightweight TSDB
**Adopt** this as the workload model, then *re-validate it*. The surveys date from 2016–17. Modern IoT pipelines (MQTT with Sparkplug B, OPC-UA, OTel) add more metadata, tags and higher cardinality, so check against current datasets before you lock in the design (see [[benchmarking-methodology]]). Also support the DevOps shape (narrow, high-cardinality), because users will bring it.

## See also
[[siow-2018-tritandb]] · [[timestamp-compression]] · [[trtable]] · [[high-cardinality]] · [[lightweight-tsdb-blueprint]]

## References
- [[siow-2018-tritandb]], Sections 3.1–3.3
- Schemata: http://dx.doi.org/10.5258/SOTON/D0076 and http://dx.doi.org/10.5258/SOTON/D0202
