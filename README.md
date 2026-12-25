# Blood 0.0.22 vs Production Data Infrastructure

Reproducible, independently audited benchmarks comparing three zero-`unsafe`, zero-FFI **[Blood 0.0.22](https://blood-lang.org/)** rewrites against unmodified upstream releases on a quiet 4-core Intel Xeon (Skylake-X, 2.00 GHz, 15 GiB RAM, Ubuntu 24.04, Linux 6.18.65):

1. **[`cdc-blood/`](./cdc-blood/) vs Redpanda Connect `v4.125.0`** (Go, formerly Benthos): 100% runtime config-driven Debezium CDC JSON streaming ETL.
2. **[`kafka-blood/`](./kafka-blood/) vs Apache Kafka `4.4.0`** (OpenJDK 21, KRaft): 14-API wire-compatible broker + Kafka v2 `.log`/`.index` storage & compaction engine.
3. **[`tsdb-blood/`](./tsdb-blood/) vs Prometheus TSDB `v3.17.0`** (`prometheus@v0.317.0`, Go 1.26.10): unified 64-stripe concurrent Head, 4-core wave-parallel WAL replay, bit-exact Gorilla XOR chunks, and runtime `pkg/regex` queries across 100k to 500k series.

Read the full write-up at **[sangeetmishra.in/posts/benchmarking-blood-data-infra/](https://sangeetmishra.in/posts/benchmarking-blood-data-infra/)** and inspect every raw audit receipt in [`results/FINAL_AUDIT_AND_RESULTS.md`](./results/FINAL_AUDIT_AND_RESULTS.md).

![Blood 0.0.22 vs Production Data Infrastructure Summary](./charts/hero_summary.png)

## Ground Rules & Fairness

- **Fair ISA:** Every primary Blood binary is compiled with default `blood build --release` targeting `x86-64-v3` (`0 %zmm` / no AVX-512). Blood 0.0.22's `std.hash.crc32c` emits pure software CRC32C (`0` hardware `crc32` instructions), whereas both OpenJDK 21 and Go 1.26.10 emit SSE4.2 hardware `crc32`.
- **Zero `unsafe`, zero FFI:** Verified across all three Blood codebases.
- **Unmodified upstream binaries & tools:** Every baseline uses official upstream releases (`redpanda-connect` v4.125.0, `kafka_2.13-4.4.0.tgz`, `github.com/prometheus/prometheus@v0.317.0`), tuned across `GOGC=50/100/200`, `G1GC`/`ZGC`, and Redpanda Connect batching/metrics-off configs so Blood is measured against each upstream project at its fastest.
- **Bit-exact verification:** Output parity verified via SHA-256 (`-strict-order`), an unseen 4th runtime CDC config, unmodified `kafka-dump-log.sh --verify-index-only --deep-iteration`, unmodified `kafka-producer-perf-test.sh` / `kafka-consumer-perf-test.sh`, and upstream Go `chunkenc.FromData` (202/202 Gorilla XOR chunks bit-for-bit).
- **Honest scope & non-wins:** All caveats and places where upstream still wins are disclosed explicitly below.

---

## 1. Redpanda Connect `v4.125.0` vs `cdc-blood`

![cdc-blood vs Redpanda Connect v4.125.0](./charts/chart_cdc_redpanda.png)

A 100% runtime config-driven Debezium CDC ETL pipeline (`500,000` events, `252.54 MiB` NDJSON -> `328,144` surviving records): RFC 8259 JSON validation, op/amount filtering, 65,536-entry O(1) bounded LRU deduplication on `(source.table, after.id)`, field flattening/renaming, real FIPS 180-4 SHA-256 of `after.email`, SSN last-4 redaction, and tier routing.

To prove nothing was hardcoded, our independent audit ran a brand-new unseen 4th runtime config ([`results/final/cdc/pipeline_verifier.yaml`](./results/final/cdc/pipeline_verifier.yaml) / [`pipeline_verifier.json`](./results/final/cdc/pipeline_verifier.json)) with different ops, thresholds, redaction prefix, tier names, and output columns. Unmodified Redpanda Connect, `cdc-blood` 1t, and `cdc-blood` 4t produced byte-for-byte identical output (`1,116` lines, SHA-256 `9827d0dd...`).

| Workload (Pinned Cores) | Engine & Config | Wall Time | Throughput | Peak RSS (`wait4`) | Order Preserved? | Blood Ratio |
|---|---|---:|---:|---:|---|---|
| **Binary Size** | Redpanda Connect `v4.125.0` | `333.89 MiB` | - | - | - | - |
| | **`cdc-blood-rel` (`v3`)** | **`863.4 KiB`** | - | - | - | **396x smaller** |
| **Cold Start** (1-line, C `vfork`+`wait4`) | Redpanda Connect `v4.125.0` | `641.0 ms` | - | `216.3 MiB` | Yes | - |
| | **`cdc-blood-rel` (`v3`)** | **`2.54 ms`** | - | **`1.42 MiB`** | Yes | **252x faster, 152x RAM** |
| **500k, 1 Thread** (`c0`, `GOMAXPROCS=1`) | RC default / batched (`1024`) | `59.55 s` / `45.52 s` | `8.4k` / `11.0k ev/s` | `269` / `280 MiB` | Yes | - |
| | **`cdc-blood-rel` (`v3`, 3-trial med)** | **`851.5 ms`** | **`587,233 ev/s`** | **`12.12 MiB`** | **Yes** | **53.5x vs batched / 69.9x vs default, 23x RAM** |
| **500k, 4 Threads** (`c0-3`, `GOMAXPROCS=4`) | RC default / batched / tuned+`GOGC=200` | `21.07 s` / `13.87 s` / `11.09 s` | `23.7k` / `36.1k` / `45.1k ev/s` | `241` / `312` / `416 MiB` | No | - |
| | **`cdc-blood-rel` (`v3`, 3-trial med)** | **`462.2 ms`** | **`1,081,811 ev/s`** | **`13.37 MiB`** | **Yes (`strict`)** | **24.0x vs tuned / 30.0x vs batched / 45.6x vs default, 18x-31x RAM** |

`BLOOD_RT_SCRUB=1 blood test --release .` passes `9/9` tests, including `@budget(max_heap_allocs: 0, max_buffer_copies: 0)`, `std.sim.SimDisk` exhaustive `sim_fs_cut_sweep()` over atomic checkpoints, and `pkg/verify` BFS formal model checking.

---

## 2. Apache Kafka `4.4.0` (KRaft) vs `kafka-blood`

![kafka-blood vs Apache Kafka 4.4.0](./charts/chart_kafka_blood.png)

Implements 14 Kafka 4.x wire APIs (`ApiVersions`, `Metadata`, `CreateTopics`, `InitProducerId`, `Produce`, `Fetch`, `ListOffsets`, plus classic consumer group coordinator APIs), writes real Kafka v2 `.log` + 4 KiB sparse `.index` segments (verified `0` errors by unmodified `kafka-dump-log.sh --verify-index-only --deep-iteration`), and serves `Fetch` via kernel zero-copy `std.sys.Net.sendfile`.

On our first 32-seed `std.sim.SimDisk` power-loss sweep, newly created `.log`/`.index` segments disappeared after simulated crashes because parent-directory `fsync` (`Fs.sync_dir_os`) was missing. Fixing that in [`kafka-blood/segment.blood`](./kafka-blood/segment.blood) made all `8/8` release tests (including `SimDisk` crash sweeps and `pkg/verify` BFS proofs) pass cleanly.

| Workload (Broker `0-1`, Client `2-3`) | Apache Kafka `4.4.0` (`G1GC` / `ZGC`) | `kafka-blood` (`-rel`, `v3`) | Ratio / Notes |
|---|---:|---:|---|
| **Cold Start** (`pagecache` / `fsync`) | `4,899-4,914 ms` / `4,272 ms` | **`14.0 ms`** / **`11.5 ms`** | **~350x faster** |
| **Idle `VmRSS`** | `378.7-394.6 MiB` | **`1.29 MiB`** | **294x-306x less** |
| **Peak `VmHWM` under load** (`pagecache` / `fsync`) | `969.8` (G1) / `1,145.0` (ZGC) / `404.8 MiB` | **`5.38 MiB`** / **`1.38 MiB`** | **180x-213x** (`pagecache`) / **294x** (`fsync`) |
| **257 MiB `.log` Scan** (fair no-SHA256) | `249.1 ms` (`1,032 MB/s`, 4c `FairJavaScan`) | **`156.9 ms`** (1t) / **`57.0 ms`** (4t, `4,511 MB/s`) | **1.59x (1t) / 4.37x (4t)** (SW CRC32C) |
| **257 MiB `.log` Compaction** (`fsync`) | `1,663.5 ms` (`154.5 MB/s`, `875 MiB` RSS) | **`554.2 ms`** (`463.8 MB/s`, `17.1 MiB` priv) | **3.00x faster**, ~20x less priv RAM |
| **Saturated Produce `b=1` / `b=16`** (4 conns, 512B) | `14.5k` / `120.3k msg/s` | **`36.2k`** (`p99 353 us`) / **`137.1k msg/s`** (`p99 1.10 ms`) | **2.50x / 1.14x-1.23x** (1 Blood core!) |
| **Open-Loop `15k msg/s` (`b=1`)** | SAT at `~13.2k`, `p99 1,402-1,494 ms` | **`15.0k/s`**, `p95 1.90 ms`, `p99 86.6 ms`\* | Sustains 15k (R1 `p99` was `1.39 ms`) |
| **Sequential Fetch** (`sendfile`, 1 MiB) | `293.8-319.0 MB/s` (`p99 4.9-6.1 ms`) | **`562.6 MB/s`** (`p99 1.09 ms`) | **1.76x-1.91x faster**, **4.5x-5.6x p99** |
| **Official `kafka-producer-perf-test`** (batch 200k) | `64.6-67.4k msg/s` | **`81.4k msg/s`** | **1.21x-1.26x faster** |
| **Literal `fsync-stable` `b=1` / `b=16`** (1 conn) | `145.8` / **`2,140 msg/s`** | **`225.9`** / `1,212 msg/s` | **1.55x WIN (`b=1`)**, **0.57x LOSS (`b=16`)** |

\*One ~125 ms Linux `overlayfs` dirty-page writeback stall hit `p99` in Round 2 (`p50=0.49 ms`, `p95=1.90 ms`); Round 1 on the same load recorded `p99=1.39 ms`.

---

## 3. Prometheus TSDB `v3.17.0` vs `tsdb-blood`

![tsdb-blood vs Prometheus TSDB v3.17.0](./charts/chart_tsdb_prometheus.png)

Single unified 64-stripe concurrent `UnifiedHead` (immediately queryable after 4-worker ingest), 4-core wave-parallel cold WAL replay, bit-exact Gorilla XOR chunks (202/202 verified by upstream Go `chunkenc.FromData`), and genuine runtime `pkg/regex` matchers. Tested against unmodified `prometheus@v0.317.0` across `GOGC=50`, `100`, and `200`, matching all 6 canonical queries across 27/27 live and cold runs (`0` mismatches).

| Dataset (`wal=none, ref=T`, 3-trial med) | Unified 4c Ingest (Blood vs Best Go) | `tsdb_only` RSS | 4c Cold WAL Replay | 1t 6-Query Suite (real regex) | Query RSS |
|---|---|---|---|---|---|
| **`full_100k`** (100k x 60 = 6M) | **`8.29`** vs `5.91 M/s` (**1.40x**; Snappy **1.48x**, `ref=F` **1.74x**) | **`117`** vs `165 MiB` (**1.41x**) | **`833`** vs `1,048 ms` (**1.26x**; Snappy **1.33x**) | **`56.8`** vs `199-200 ms` (**3.52x**) | **`117`** vs `269-292 MiB` (**2.50x**) |
| **`full_250k`** (250k x 24 = 6M) | **`7.96`** vs `3.26 M/s` (**2.44x**; Snappy **2.78x**) | **`172`** vs `258 MiB` (**1.50x**) | **`1,115`** vs `1,848-2,093 ms` (**1.66x-1.88x**) | **`79.2`** vs `318-324 ms` (**4.01x**) | **`174`** vs `413-496 MiB` (**2.4x-2.9x**) |
| **`full_500k`** (500k x 20 = 10M) | **`6.01`** vs `2.27-2.33 M/s` (**2.58x-2.64x**) | **`340`** vs `482-484 MiB` (**1.42x**) | **`2,251`** vs `3,845-4,368 ms` (**1.71x-1.94x**) | **`156.1`** vs `584-662 ms` (**3.74x-4.24x**) | **`346`** vs `827-922 MiB` (**2.4x-2.7x**) |

Binary size: **`1.74 MiB`** (`tsdb-blood`) vs **`27.56 MiB`** (Go `bench_prom_tsdb`, **15.8x smaller**). `blood test --release .` passes `12/12` tests (including `@budget(max_heap_allocs: 0)`, `SimDisk`, and `pkg/verify`).

---

## Honest Caveats & Non-Wins

1. **Core engine scope vs enterprise platforms:** `cdc-blood` implements the declarative JSON CDC ETL DSL + atomic checkpointing (not Redpanda Connect's 200+ connectors or Bloblang scripting); `kafka-blood` is a single-node 14-API broker (no KRaft Raft quorum, `__consumer_offsets`, ACL/TLS, idempotent dedup, or `DelayedFetch`); `tsdb-blood` is an in-memory Head + WAL + Gorilla XOR + query engine (no immutable on-disk block compaction, OOO chunks, PromQL parser, or HTTP server).
2. **Kafka literal `fsync-stable` `b=16` loss (`0.57x`):** Each `8.5 KiB` batch exceeds Kafka's `4 KiB` index interval, causing `kafka-blood` to call `fsync()` twice per batch (`.log` + growing `.index`) on `overlayfs`, whereas Kafka uses a pre-allocated `mmap` `OffsetIndex`.
3. **TSDB scrape-0 commit tail (`full_500k`):** Shared `Mutex<HeadIndex>` during the initial 500k series creation wave raises single-commit `p50` (`617 us` vs Go `481-509 us`) and `p99.9` (`34.5 ms` vs Go `11.6-18.1 ms`), despite `2.58x-2.64x` higher overall unified ingest throughput.
4. **Blood 0.0.22 is pre-alpha:** Unaudited cryptography/TLS and known ownership-checker gaps; do not use in production.

---

## Reproducing Everything

```bash
# 1. Install Blood 0.0.22 (https://blood-lang.org/)
curl -fsSLO https://github.com/anomalyco/blood/raw/HEAD/tools/install/install.sh && sh install.sh
export PATH="$HOME/.blood/bin:$PATH"

# 2. Download unmodified upstream releases, build harnesses + Blood binaries, generate datasets
chmod +x scripts/setup_upstream.sh
./scripts/setup_upstream.sh

# 3. Run the quiet-machine baseline scripts and Blood binaries (see specs in baselines/*/)
./baselines/cdc/scripts/run_quiet_baseline.sh
./baselines/kafka/scripts/run_quiet_baseline.sh
./baselines/prometheus-tsdb/scripts/run_quiet_baseline.sh
```

Full step-by-step invocations for all Blood binaries and verifiers are documented in [`results/FINAL_AUDIT_AND_RESULTS.md`](./results/FINAL_AUDIT_AND_RESULTS.md), [`baselines/cdc/CDC_PIPELINE_SPEC.md`](./baselines/cdc/CDC_PIPELINE_SPEC.md), [`baselines/kafka/WIRE_AND_LOG_SPEC.md`](./baselines/kafka/WIRE_AND_LOG_SPEC.md), and [`baselines/prometheus-tsdb/DATASET_SPEC.md`](./baselines/prometheus-tsdb/DATASET_SPEC.md).

## Repository Layout

- `cdc-blood/` - Runtime config-driven Debezium CDC ETL engine in Blood
- `kafka-blood/` - 14-API Kafka 4.x wire broker & v2 `.log`/`.index` storage engine in Blood
- `tsdb-blood/` - Unified 64-stripe Prometheus TSDB engine in Blood
- `baselines/` - Unmodified upstream harness code (Go/Java), configs, specs, and runner scripts
- `charts/` - 2x PNG benchmark charts
- `results/` - Independent audit reports (`FINAL_AUDIT_AND_RESULTS.md`, `AUDIT_AND_RESULTS.md`) and raw JSON/log receipts
- `scripts/setup_upstream.sh` - End-to-end setup & build script
