---
title: Semantic IoT models today (RDF, SSN/SOSA, Brick, Haystack)
type: concept
tags: [semantic-web, rdf, sparql, ssn, sosa, brick, haystack, metadata, query-language]
sources: [siow-2018-tritandb, https://www.w3.org/TR/vocab-ssn/, https://arxiv.org/abs/1805.09979, https://content.iospress.com/articles/semantic-web/sw200379, https://groups.google.com/g/brickschema/c/q3kyk-PRq38, https://www.ashrae.org/about/news/2018/ashrae-s-bacnet-committee-project-haystack-and-brick-schema-collaborating-to-provide-unified-data-semantic-modeling-solution]
updated: 2026-12-28
---

# Semantic IoT models today

**TL;DR.** TritanDB's premise was that rich **graph models** (RDF with the W3C/OGC **SSN/SOSA** ontology) are valuable for IoT, but that storing observations as triples is wasteful. In its datasets **81.7–87.3% of triples were observation metadata**, mere IDs linking observation, time and value ([[siow-2018-tritandb]]). Its answer was to keep the *model* in a graph and the *observations* in a TSDB, and translate SPARQL into time-series operators ([[map-match-operate]]). In 2026 that **split architecture has become the norm where semantics are used at all**. Brick, Project Haystack and ASHRAE 223P in buildings, and OPC UA / Asset Administration Shell in industry, model *metadata* (equipment, points, locations, units) and point to a TSDB via a foreign key such as `brick:timeseries`. **Nobody stores high-rate observations as RDF, and SPARQL is not a mainstream TSDB query language.** SSN/SOSA adoption remains mostly academic and research data.

## Where semantic models are used (2024–2026)
| Domain | Model | How it touches time series | Adoption signal |
|---|---|---|---|
| Buildings | **Brick** (RDF/OWL) | `brick:timeseries` with `brick:hasTimeseriesId` is a foreign key into the TSDB; tooling keeps IDs consistent ([Brick forum](https://groups.google.com/g/brickschema/c/q3kyk-PRq38)) | Research and DOE projects; "limited commercial adoption" as of 2020 ([arXiv 2003.07690](https://arxiv.org/abs/2003.07690)) |
| Buildings | **Project Haystack** (tags, no formal class system) | Tags on points; values in historian | Widespread in BAS vendors |
| Buildings | **ASHRAE 223P** | Joint Brick + Haystack + BACnet semantic standard ([ASHRAE 2018](https://www.ashrae.org/about/news/2018/ashrae-s-bacnet-committee-project-haystack-and-brick-schema-collaborating-to-provide-unified-data-semantic-modeling-solution)) | Standardisation ongoing (status for 2026 unverified) |
| Sensors (generic) | **SSN/SOSA** (W3C/OGC Rec 2017) | `sosa:Observation` with `hasSimpleResult` and `resultTime` | Used in Linked Data datasets; "lacks adoption in industry similar to schema.org" ([SWJ 2020](https://content.iospress.com/articles/semantic-web/sw200379)) |
| Industrial | OPC UA information models, AAS (Industry 4.0) | Node or submodel references historian tags | Strong industrial adoption; not RDF-native |
| Research testbeds | **Mortar** (Brick + TSDB) | 90 buildings, >9.1 B points; UUID per stream written into the Brick model ([forum](https://groups.google.com/g/brickschema/c/q3kyk-PRq38)) | Academic |
| LLM era | LLMs generate SPARQL over Brick to find stream IDs, then fetch data (2025 ASHRAE paper, per [search summary](https://groups.google.com/g/brickschema/c/8Ui5yMB7U0E)) | Emerging |

## What this means for the TritanDB idea
- **Right:** separating the metadata graph from the observation store, and translating graph patterns into series selection plus time-series operators. The "map" step of [[map-match-operate]] is essentially what Brick's `timeseries` foreign key does, done by hand.
- **Dated:** SPARQL as the *user-facing* query language for observations. Users and tools (Grafana, notebooks, LLM agents) speak SQL or PromQL. Graph queries are used to *find* series (metadata discovery), not to aggregate them.
- **Still useful:** a tiny, optional **metadata layer**. Store per-series properties (unit, location, equipment, ontology class IRIs) as tags, and allow `JOIN` of series selection against an RDF/JSON-LD model or a Brick TTL file. This keeps semantic interoperability without a triple store in the hot path.

## Relevance to a lightweight TSDB
**Adapt.** Model series metadata as **tags plus optional IRIs** (e.g. `class=brick:Air_Temperature_Sensor`, `unit=qudt:DEG_C`) so that an external graph can reference series by ID. Optionally accept a Brick/SOSA TTL file and resolve **basic graph patterns to series ID sets**: the "map/match" half of map-match-operate, compiled onto the [[inverted-index]]. **Avoid** RDF storage of observations and SPARQL as the primary query language.

## See also
[[map-match-operate]] · [[siow-2018-tritandb]] · [[tritandb]] · [[inverted-index]] · [[time-series-sql-extensions]] · [[iot-data-characteristics]] · [[query-and-indexing-landscape]]

## References
- W3C SSN/SOSA Recommendation: https://www.w3.org/TR/vocab-ssn/
- Janowicz et al., *SOSA: A lightweight ontology for sensors, observations, samples, and actuators*: https://arxiv.org/abs/1805.09979
- *Semantics in the Edge* (Semantic Web journal, 2020): https://content.iospress.com/articles/semantic-web/sw200379
- SSN usage analysis (W3C note): https://w3c.github.io/sdw-sosa-ssn/ssn/usage/
- Brick `timeseries` as a foreign key, Mortar: https://groups.google.com/g/brickschema/c/q3kyk-PRq38
- ASHRAE 223P announcement: https://www.ashrae.org/about/news/2018/ashrae-s-bacnet-committee-project-haystack-and-brick-schema-collaborating-to-provide-unified-data-semantic-modeling-solution
