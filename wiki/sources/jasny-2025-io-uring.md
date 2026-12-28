---
title: "Jasny et al. (PVLDB 19, 2025): High-Performance DBMSs with io_uring, When and How to Use It"
type: source
tags: [io, io-uring, buffer-manager, networking]
sources: [https://arxiv.org/abs/2512.04859, https://www.informatik.tu-darmstadt.de/systems/systems_tuda/news/newsdetails_328832.en.jsp]
updated: 2026-12-28
---

# Jasny et al. 2025: io_uring for DBMSs

**TL;DR.** Matthias Jasny, Muhammad El-Hindi, Tobias Ziegler, Viktor Leis and Carsten Binnig (TU Darmstadt and TUM), PVLDB 19(1); arXiv 2512.04859. A systematic study of io_uring in a buffer manager (storage-bound) and a network shuffle (network-bound). **Drop-in replacement of existing I/O gives only ~1.06× (storage) and ~1.10× (network).** Designing around io_uring's capabilities (batching, registered buffers, passthrough, appropriate polling) gives **2.05×** end-to-end on storage. Applying the guidelines to PostgreSQL's io_uring backend gave a further ~14% (">10%").

## Relevance to a lightweight TSDB
On a Pi, I/O is bounded by the SD card or USB SSD, so io_uring's syscall amortisation matters little. In the cloud tier on NVMe it can matter, but only if the storage layer is *designed* for batched async I/O. **Adapt**: design batch-friendly I/O APIs now; implement io_uring later ([[io-uring]]).

## See also
[[io-uring]] · [[mmap-pitfalls]] · [[crotty-2022-mmap]]

## References
- https://arxiv.org/abs/2512.04859
- TU Darmstadt news: https://www.informatik.tu-darmstadt.de/systems/systems_tuda/news/newsdetails_328832.en.jsp
