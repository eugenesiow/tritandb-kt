# TritanDB LLM-Wiki — Schema & Maintenance Rules

This directory is an **LLM-maintained knowledge base** (the "LLM wiki" pattern): raw sources are
immutable; an LLM reads them and writes and maintains a set of interlinked markdown pages that
build up over time. Humans curate sources and ask questions. The LLM does the summarising,
cross-linking and bookkeeping.

**Goal of this wiki:** gather the research and industry knowledge needed to design and build a
**minimal, fast and efficient time-series database** built on state-of-the-art algorithms, which runs
anywhere on ARM or x86 as a library or a server (repositioned 2026-12-28; it was edge-first before).
It starts from the TritanDB paper (`../paper/1801.07947v1.pdf`) and this repo's code.

## Layout

```
wiki/
  CLAUDE.md        this file: schema and workflows (read first)
  index.md         catalogue of every page, with a one-line hook each (keep it current)
  log.md           append-only chronological log of ingests, queries and lint passes
  sources/         one page per raw source (paper, article, docs, talk): summary + key claims
  concepts/        one page per idea, algorithm or data structure (e.g. gorilla-xor-compression)
  systems/         one page per database or system (e.g. prometheus-tsdb, influxdb-3)
  synthesis/       cross-cutting analyses, comparisons, design decisions, the blueprint
```

Raw sources live outside the wiki: `../paper/` for PDFs. Web sources are cited by URL.

## Page format

Every page starts with YAML frontmatter:

```yaml
---
title: Human-readable title
type: source | concept | system | synthesis
tags: [compression, timestamps, ...]
sources: [siow-2018-tritandb, https://arxiv.org/abs/...]   # wiki source pages or URLs
updated: YYYY-MM-DD
---
```

Then the body:
1. **One-paragraph TL;DR** at the top: what it is and why it matters for a lightweight TSDB.
2. Body sections. Use tables for numbers and comparisons. Prefer concrete numbers (ratios, ns/value, MB/s) with their source.
3. **"Relevance to a lightweight TSDB"** section: adopt / adapt / avoid, and why.
4. **"See also"**: wikilinks to related pages.
5. **"References"**: URLs or `[[source-page]]` for every non-obvious claim.

## Conventions

- **Filenames**: `kebab-case.md`, unique across the whole wiki, so links never need a folder.
- **Links**: Obsidian-style `[[page-name]]` (no `.md`, no folder). A link to a page that does not exist yet is allowed: it marks a page worth writing.
- **Systems** pages use the product name: `prometheus-tsdb`, `influxdb-3`, `questdb`.
- **Sources** pages use `author-year-shortname`, e.g. `pelkonen-2015-gorilla`.
- **Claims**: separate *reported* numbers (from a paper or vendor) from *our* measurements. Mark vendor benchmarks as such.
- **Dates**: absolute (`2026-12-28`), never relative.
- **Code references**: repo-relative paths, e.g. `src/main/kotlin/com/tritandb/engine/tsc/QRB.kt`.
- Keep pages focused. Split a page once it covers two separable ideas.

## Workflows

### Ingest a new source
1. Read the source in full.
2. Create `sources/<author-year-short>.md` with a summary, key claims and numbers.
3. Update or create every concept and system page it touches. Add the new facts, and note any contradictions with existing claims inline (`> **Conflict:** ...`).
4. Add new pages to `index.md`, then append an entry to `log.md`.

### Answer a question
1. Read `index.md` first, then the relevant pages, and follow their links.
2. Answer with citations to wiki pages.
3. If the answer is a reusable analysis, file it as a `synthesis/` page and index it.

### Lint (periodically)
- Find broken `[[links]]` and orphan pages (no inbound links). Run `python3 wiki/tools/lint.py`.
- Find stale claims (newer sources supersede older ones) and contradictions.
- List missing pages that are linked often: these are the next research targets.
- Log the pass in `log.md`.
