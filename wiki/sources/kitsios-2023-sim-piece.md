---
title: "Kitsios, Liakos, Papakonstantinopoulou & Kotidis (2023): Sim-Piece — Highly Accurate Piecewise Linear Approximation through Similar Segment Merging"
type: source
tags: [compression, lossy, pla, error-bounded, paper]
sources: [https://www.vldb.org/pvldb/vol16/p1910-liakos.pdf]
updated: 2026-12-28
---

# Kitsios et al. 2023: Sim-Piece (PVLDB 16(8): 1910–1922)

**TL;DR.** This is error-bounded PLA (each point within ±ε). Segment start values are quantised to multiples of ε, and segments whose feasible slope intervals intersect are merged into groups that share one origin value. This minimises the number of stored (origin, slope) pairs. Same group as Chimp.

## Key claims and numbers
- More than 2× average compression-ratio improvement over the best PLA algorithms (PMC-MR, Swing, Slide, Mixed-PLA), for ε from 0.5% to 5% of range and up to 30%.
- Equal ratio to the second-best method at < 37% of its ε, on average.
- 55× and 6× faster on average than the second- and third-best methods.
- Motivation: earlier PLA "no longer competitive with lossless compression for small values of ε".
- Follow-up **Mix-Piece** (VLDB Journal 2024, DOI 10.1007/s00778-024-00862-z) adds multiple candidate segments and mixed knots: > 2× over PLA, ≈35× faster.

## Caveats
- The error is relative to the series range, so the absolute error depends on the data. You must choose a per-series ε.

## Pages updated
[[lossy-compression]] · [[compression-landscape]]

## References
- https://www.vldb.org/pvldb/vol16/p1910-liakos.pdf ; DOI 10.14778/3594512.3594521
- Code: https://github.com/xkitsios/sim-piece
- Mix-Piece: https://cgi.di.uoa.gr/~p.liakos/files/mix-piece.pdf
