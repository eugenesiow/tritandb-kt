---
title: Benchmark environment and campaign runbook (AWS)
type: synthesis
tags: [benchmarking, aws, hardware, reproducibility, runbook, plan]
sources: [benchmarking-methodology, rebuild-plan, clickbench, https://runs-on.com/benchmarks/aws-ec2-instances/, https://go.runs-on.com/instances/ec2/m8id, https://ec2pricing.net/, https://aws.amazon.com/about-aws/whats-new/2022/12/amazon-ec2-c6id-m6id-r6id-instances-available-additional-regions, https://bex.co/blog/2026/09/17/hetzner-server-auction-dedicated-vs-cloud-fleet-nodes]
updated: 2026-12-31
---

# Benchmark environment and campaign runbook

**TL;DR.** TritanDB is benchmarked on **AWS EC2 instances that have local NVMe, rented by the hour** (owner's decision, 2026-12-30).
- **x86:** the database runs on an **m6id.4xlarge** (16 vCPU = 8 cores Intel Ice Lake, 64 GiB, 950 GB local NVMe). A **c6id.2xlarge** in the same cluster placement group drives the load.
- **ARM:** the same-family Graviton machine, **m6gd.4xlarge**, so ARM and x86 numbers come from like-for-like machines.
- **Spot vs on-demand:** development and exploratory runs use **spot** (~$0.45/h for the pair). Every number that is **published**, or that closes a gate, is rerun **on-demand** (~$1.35/h), so a spot interruption can't shape the result.
- **Cost:** a campaign of a few hours costs single-digit dollars.
- **Why AWS:** anyone can rent the same instance type and reproduce the numbers, which answers the "vendor benchmark" objection ([[benchmarking-methodology]], [[clickbench]]).
- **When to revisit:** a monthly bare-metal box only pays off above about 220 hours a month, that is, if benchmarks become a nightly job.

## 0. Account setup (2026-12-31)
- **Region: `us-east-1`** (owner's decision). It had spot capacity and quotas on hand (32 spot vCPUs; on-demand raised from 16 to 32, requested 2026-12-31), five zones offering all four instance types, and it is where most published database benchmarks run. ap-southeast-1 had 5-vCPU quotas.
- **Load client: c6gd.2xlarge (ARM) for both x86 and ARM runs.** It cost $0.06–0.15/h spot in us-east-1 against $0.40/h for c6id.2xlarge, and the client's architecture does not affect the server's numbers. Disclosed with each result.
- **Access:** a `tritandb-bench` CLI profile assumes a role limited to tagged resources in `us-east-1`; machines are reached through SSM, with no SSH keys or inbound ports. Setup and policies: `bench/aws/README.md`.
- **Spend:** a `tritandb-bench` budget of $25 a month, and every machine terminates itself on a shutdown timer.

## 1. Machines
| Role | Instance | vCPU / cores | RAM | Local storage | Spot (approx.) | On-demand (approx.) |
|---|---|---|---|---|---|---|
| Database host, x86 | **m6id.4xlarge** | 16 / 8 (Ice Lake, SMT) | 64 GiB | 1 × 950 GB NVMe | ~$0.30/h | ~$0.95/h |
| Database host, ARM | **m6gd.4xlarge** | 16 / 16 (Graviton2) | 64 GiB | 1 × 950 GB NVMe | — | — |
| Load client | **c6id.2xlarge** (or c6gd for ARM runs) | 8 | 16 GiB | 474 GB NVMe | ~$0.14/h | ~$0.40/h |

Prices are third-party snapshots, scaled from the per-size rates of the `large` sizes ([RunsOn](https://runs-on.com/benchmarks/aws-ec2-instances/), [ec2pricing.net](https://ec2pricing.net/)), and vary by region. **Check the AWS pricing calculator for the chosen region before each campaign.** ARM prices were not checked.

**Why this size:**
- **64 GiB of RAM** fits every baseline with TSBS devops data at the 4k-host scale, including QuestDB's JVM and InfluxDB 3 Core. That leaves page cache to spare, so "warm" means warm.
- **8 physical cores** expose multi-core scaling differences between systems. A 2xlarge (4 cores) cannot separate them on parallel queries.
- **Local NVMe** is required for comparisons at **equal durability** (fsync on). Cloud network block storage (EBS) has fsync latencies that would dominate the results. EBS is measured separately (§4) because it matters for open decision 7.
- **The load client is a separate machine,** which is item 1 of the credibility checklist: TSBS loaders can otherwise saturate the database host's CPU. If a run deliberately uses one host to save money, it must pin each process to its own cores with `taskset` and disclose it.

**Disclose the core-count asymmetry.** An x86 vCPU is a hyperthread, while a Graviton vCPU is a whole core. With 16 vCPU each, the ARM machine therefore has twice the physical cores. Report results per machine and do not normalise silently.

**Considered and not chosen:**
- **m8id (Xeon 6):** newer, but about $1.16/h on-demand at the 4xlarge size ([RunsOn](https://go.runs-on.com/instances/ec2/m8id)), and the spot listings found looked unreliable. Use it if a reviewer asks for current-generation x86.
- **Hetzner AX42** (8-core Ryzen, 64 GB ECC, 2 × NVMe; bare metal): about €97–99 a month plus a €49 setup fee after the 2026 price rises ([bex.co](https://bex.co/blog/2026/09/17/hetzner-server-auction-dedicated-vs-cloud-fleet-nodes)). It wins only for nightly regression runs, or if CPU frequency must be pinned.

## 2. Spot vs on-demand policy
| Run type | Pricing | Why |
|---|---|---|
| Development, tuning, smoke tests, exploratory sweeps | **Spot** | About 70% cheaper. An interruption only costs a rerun |
| Numbers that are published, put in the wiki as *our measurement*, or that close a milestone gate | **On-demand** | No interruptions in long runs (hours, per the methodology checklist item 7), and capacity is the same on every rerun |

- **Interruptions:** spot gives two minutes' notice. Every run writes its results as it goes (§5), so an interruption loses at most the run in progress, never the campaign. A run that was interrupted is discarded, never stitched together with a later one.
- **Instance store is ephemeral.** Data on local NVMe is lost when the instance stops or terminates. Datasets must regenerate deterministically (fixed seeds) or come from an S3 bucket; results leave the machine after every run.

## 3. Setup (both hosts)
1. **Region:** pick one where both instance types have spot capacity, and keep it for every campaign so results stay comparable. Create a **cluster placement group** and launch both hosts into it.
2. **Image:** Ubuntu 24.04 LTS (x86_64 or arm64, matching the host), with the same image ID for every system under test.
3. **Disk:**
   - Format the instance-store NVMe (`mkfs.ext4`, default options) and mount it at `/data`. Every database's data directory lives there.
   - Record the filesystem and mount options. Use the same mount for all systems, and never tune it for one of them.
4. **Host:**
   - No swap.
   - `ulimit -n 1048576` for every server.
   - Time sync on (chrony, as the image ships it).
   - Nothing else running.
   - CPU frequency cannot be pinned in a VM; this is disclosed, not hidden.
5. **Systems under test:** use pinned release versions, fetch official binaries and check their published SHA-256. Use each system's documented production configuration with **the same fsync policy for all**, and record every configuration file. Build TritanDB with `--release` from a recorded commit.

## 4. Baseline measurements (once per campaign, before any database)
- **Machine fingerprint:** `lscpu`, `uname -a`, `nvme list`, `free -g`, the image ID, the instance type and the availability zone.
- **fsync latency on local NVMe:** `fio --name=fsync --rw=write --bs=4k --size=256m --fsync=1 --ioengine=sync --directory=/data`, reporting p50/p99 latency.
- **fsync latency on cloud block storage:** attach an **EBS gp3** volume (3,000 IOPS and 125 MB/s baseline), repeat the same fio run, and record both. Together these give the measurement that **open decision 7** (the WAL batch default) in [[rebuild-plan]] asks for.
- **Disk throughput:** sequential read and write throughput on `/data`, for context.

## 5. Run protocol
- **Repetitions:** each configuration runs at least **3 times**. Report p50, p95, p99 and max per query type, plus the spread between runs. Never report a single mean ([[benchmarking-methodology]]).
- **Cold vs warm:** a cold run starts after a server restart and `sync; echo 3 > /proc/sys/vm/drop_caches`. A warm run repeats immediately. Both are reported and labelled.
- **Durability parity:** every system runs at the same fsync policy, stated in each result table.
- **Resources:** sample RSS and CPU time of the server process (`pidstat -r -u 1`). Report bytes on disk and bytes written per point (`/proc/<pid>/io` `write_bytes`).
- **Long runs:** before any steady-state claim, one long mixed run (several hours of ingest plus queries), on-demand.
- **Results layout:** one directory per campaign, `results/<YYYY-MM-DD>-<instance>-<region>/`, holding the fingerprint, configs, versions, commands, raw outputs and a summary. It is copied off the host (S3 or `scp`) after every run.

## 6. Teardown
- Terminate both instances.
- Delete the EBS test volume and any snapshots.
- Remove the placement group if it won't be reused.
- Check that no spot requests remain open.

The billing dashboard should show nothing left running after a campaign.

## 7. Campaign log

### 2026-12-31, x86 spot pilot (m6id.4xlarge host, c6gd.2xlarge client, us-east-1d)
Scripts: `bench/aws/tsbs-devops.sh`. Results in `s3://tritandb-bench-806152332119/results/2026-12-31-m6id.4xlarge-us-east-1-spot/`. One run per system, spot, so these numbers are indicative only and not for publication.

- Baseline: fsync (4 KiB) p50 129 µs, p99 782 µs; sequential write 656 MB/s on the instance NVMe.
- TSBS devops scale 100, one day, 87.3M values, 8 load workers, 50 queries per type (median):

| | tritan musl (release) | tritan glibc | VictoriaMetrics 1.159 |
|---|---|---|---|
| load, values/s | 2.77M | 4.32M | 3.80M |
| peak RSS | 226 MB | 488 MB | 1805 MB |
| disk after compaction | 58.7 MB | 58.7 MB | 56.6 MB |
| cpu-max-all-8 | 7.09 ms | 3.53 ms | 1.51 ms |
| double-groupby-1 | 22.05 ms | 10.44 ms | 2.54 ms |
| double-groupby-all | 183.89 ms | 97.30 ms | 14.70 ms |
| single-groupby-1-1-1 | 0.64 ms | 0.55 ms | 0.64 ms |
| single-groupby-5-1-12 | 4.35 ms | 2.14 ms | 2.22 ms |

- **musl's allocator costs about half the throughput.** The same commit built for glibc loads 56% faster and runs the heavy queries in about half the time. Caveat: the musl run went first, so the client read the 3.1 GB data file cold; the query gap does not depend on that.
- Small queries are on par with VictoriaMetrics. Wide group-bys over all hosts are 4–7× slower: the next thing to profile.
- TritanDB uses far less memory than VictoriaMetrics; disk sizes match.

### 2026-12-31, allocator A/B (m6id.4xlarge spot host, c6gd.2xlarge on-demand client, us-east-1c)
`SRC_REF=perf/mimalloc ROUNDS=2 CLIENT_MARKET=on-demand tsbs-devops.sh`: four builds of the same commit (dist profile), two interleaved rounds. Results in `results/2026-12-31-alloc-ab-m6id.4xlarge/`. Mean of the two rounds:

| | load, values/s | peak RSS | compaction | cpu-max-all-8 | double-groupby-all | single-groupby-5-1-12 |
|---|---|---|---|---|---|---|
| musl, system malloc (= the 0.2.3 release) | 2.80M | 232 MB | 9.3 s | 6.9 ms | 196 ms | 4.0 ms |
| musl + mimalloc | 4.42M | 450 MB | 2.7 s | 3.3 ms | 99 ms | 2.8 ms |
| glibc, system malloc | 4.22M | 473 MB | 3.0 s | 3.3 ms | 97 ms | 1.8 ms |
| glibc + mimalloc | 5.41M | 480 MB | 2.7 s | 3.1 ms | 90 ms | 1.6 ms |

- Round-to-round spread is within about 5%, except glibc-sys's double-groupby-5/all in round 2 (+20–40%).
- mimalloc makes the musl build as fast as glibc's own malloc and halves heavy-query times; it also lifts glibc load by 28%. Adopted for 0.2.4 as a default feature of `tritan-server` (DEPENDENCIES.md).
- Peak memory doubles against musl's malloc but matches glibc's.
- musl + mimalloc still trails glibc + mimalloc by about 20% on load and on the light queries, probably musl's slower `memcpy` and friends. Shipping glibc Linux builds as well is an option, not decided.

### 2026-12-31, query work against VictoriaMetrics (m6id.4xlarge spot host, us-east-1c)
Branch `perf/query`, built from source (`SRC_REF=perf/query VARIANTS="musl-mi musl-mi-prof" PROFILE=tritan-musl-mi ROUNDS=2`), against the 0.2.4 release and VictoriaMetrics 1.159 in the same session. Results in `results/2026-12-31-query{,2,3,4}-m6id.4xlarge/`; perf reports beside them.

| Query (median ms) | 0.2.4 | first pass | final | VictoriaMetrics |
|---|---|---|---|---|
| double-groupby-all | 83.5 | 21.8 | **12.0** | 14.8 |
| double-groupby-5 | 34.0 | 11.0 | **7.7** | 7.7 |
| double-groupby-1 | 9.2 | 3.9 | 2.6 | 2.2 |
| cpu-max-all-8 | 3.0 | 2.1 | 1.6 | 1.2 |
| single-groupby-1-8-1 | 0.49 | 0.70 | 0.46 | 0.46 |
| single-groupby-5-1-12 | 2.7 | 2.6 | **1.4** | 1.8 |

Load 4.6M values/s against 4.0M; peak memory 375 MB against 1.74 GB.

What each step did (perf on the host, and per-thread `sample` profiles on a Mac):
1. Parallel series scan in `tritan-query` (`std::thread::scope`; the calling thread alone polls cancel) and columns sized from the index: the first pass. It slowed the 8-host queries (0.49 → 0.70 ms) until threads were sized by estimated work (64k values each) instead of series count.
2. Sharded block cache: threads had queued on its one mutex.
3. Columnar PromQL samples (shared time column, values moved from the decoded batch): pair building had been a third of CPU time.
4. JSON range output written into per-series buffers in parallel, aggregation without per-step allocations, and `par_map` with dynamic chunks: 20.5 → 12.0 ms. Once the scan was parallel, the serial formatting (4+ allocations per point) set the wall time; a profile summed over threads hid it, a per-thread one showed it.

5. `Db::query_map`: PromQL converts and windows each series on the scan thread that read it (one round of threads instead of three, no materialized intermediate). Campaign `query5`: double-groupby-all 10.0 ms, -5 6.2, -1 2.04, cpu-max-all-8 1.14; every TSBS type at or ahead of VictoriaMetrics' best run of the day (its runs in `query5` varied ±15–57%, so compare against earlier sessions: 13.7 / 7.2 / 2.17 / 1.15).

A 512 MB block cache instead of 64 MB gained only 7%, so the default stays. The local harness (a curl process per query) adds about 1.3 ms, so locally only the large queries compare; TSBS on AWS keeps connections open. What is left in the profile: integer decoding 22%, the compensated (Kahan) mean 18%, the window loop 18%.

## Relevance to a lightweight TSDB
- **Adopt:** reproducible cloud hardware with local NVMe, spot for iteration and on-demand for anything published, and same-family ARM and x86 machines.
- **Avoid:** comparisons on EBS-only machines (fsync dominates), burstable instances (`t3`/`t4g`: CPU credits make runs non-repeatable), and putting the load client on the database host without pinning and disclosure.

## See also
[[benchmarking-methodology]] · [[tsbs]] · [[clickbench]] · [[rebuild-plan]] · [[fsync-and-durability]] · [[victoriametrics]]

## References
- EC2 instance prices and spot snapshots (third-party): https://runs-on.com/benchmarks/aws-ec2-instances/ , https://ec2pricing.net/ , https://go.runs-on.com/instances/ec2/m8id
- C6id/M6id/R6id (Ice Lake, local NVMe up to 7.6 TB): https://aws.amazon.com/about-aws/whats-new/2022/12/amazon-ec2-c6id-m6id-r6id-instances-available-additional-regions
- Hetzner pricing after the 2026 rises (third-party): https://bex.co/blog/2026/09/17/hetzner-server-auction-dedicated-vs-cloud-fleet-nodes
