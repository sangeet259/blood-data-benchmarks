# Blood 0.0.22 vs Redpanda Connect, Apache Kafka, and Prometheus TSDB

Reproducible benchmarks comparing three zero-`unsafe`, zero-FFI **[Blood 0.0.22](https://blood-lang.org/)** core engine rewrites against unmodified upstream releases on an idle Ubuntu 24.04 KVM VM (4 Intel Xeon Skylake-X vCPUs over 2 L1/L2 cache instances, 2.00 GHz, 15 GiB RAM, Linux 6.18.65, `overlayfs`):

1. **[`cdc-blood/`](./cdc-blood/) vs Redpanda Connect `v4.125.0`** (Go, formerly Benthos): runtime config-driven Debezium CDC JSON streaming ETL.
2. **[`kafka-blood/`](./kafka-blood/) vs Apache Kafka `4.4.0`** (OpenJDK 21, KRaft): 14-API wire-compatible broker and Kafka v2 `.log`/`.index` engine.
3. **[`tsdb-blood/`](./tsdb-blood/) vs Prometheus TSDB `v3.17.0`** (`prometheus@v0.317.0`, Go 1.26.10): unified 64-stripe concurrent Head, 4-thread wave-parallel WAL replay, bit-exact Gorilla XOR chunks, and runtime `pkg/regex` queries up to 500k series.

Write-up: **[sangeetmishra.in/posts/benchmarking-blood-data-infra/](https://sangeetmishra.in/posts/benchmarking-blood-data-infra/)**
Full raw receipts and tables: **[`results/FINAL_AUDIT_AND_RESULTS.md`](./results/FINAL_AUDIT_AND_RESULTS.md)**

![Blood 0.0.22 vs Redpanda Connect, Apache Kafka, and Prometheus TSDB](./charts/hero_summary.png)

## Ground Rules & Methodology Notes

- **Fair ISA (`x86-64-v3`, zero AVX-512):** Primary Blood builds use `blood build --release` (`0 %zmm`). Blood 0.0.22's `std.hash.crc32c` emits pure software CRC32C (`0` hardware `crc32` instructions), whereas OpenJDK 21 and Go 1.26.10 (`348` `crc32` instructions in `bench_prom_tsdb`) use SSE4.2 hardware CRC32C.
- **Zero `unsafe`, zero FFI** across all three Blood packages.
- **Trial counts (`runs x iters`) & sessions:** `3x1` medians for Blood CDC, `tiny_bench` cold starts, TSDB ingest/replay/RSS, and Blood `.log` compaction; `3x5` medians for TSDB 6-query suites and Blood `.log` scans; `1x5` for Java `FairJavaScan`; `1x3` for Java `LogCleaner` compaction; and `1x1` for full 500k Redpanda Connect runs and live Kafka broker workloads (narrow single-run margins like `1.14x` and `1.21x` are weak signals). Live Kafka broker baselines were collected in Round 1 and `kafka-blood` in Round 2 on the same idle VM after fixing an unbounded batch directory and an `mmap` buffer thrash.
- **VM topology:** [`results/sysinfo.txt`](./results/sysinfo.txt) reports 4 vCPUs with 2 L1d/L1i/L2 cache instances (likely 2 physical cores with SMT).
- **Focused core scope:** These are focused core engines, not full enterprise distributions (no 200+ connectors or Bloblang in `cdc-blood`, no KRaft Raft quorum / ACL / TLS / `__consumer_offsets` / idempotent sequence tracking or retry dedup in `kafka-blood`, no immutable block compaction / OOO chunks / PromQL / HTTP in `tsdb-blood`). Blood 0.0.22 is early pre-alpha with unaudited crypto/TLS and known ownership-checker gaps.

---

## 1. Redpanda Connect `v4.125.0` vs `cdc-blood`

![cdc-blood vs Redpanda Connect v4.125.0](./charts/chart_cdc_redpanda.png)

500,000 Debezium CDC JSON events (`252.54 MiB` NDJSON -> `328,144` surviving records): RFC 8259 JSON validation, op/amount filtering, 65,536-entry O(1) bounded LRU dedup on `(source.table, after.id)`, field flattening/renaming, FIPS 180-4 SHA-256 of `after.email`, SSN last-4 redaction, and tier routing.

An unseen 4th runtime config ([`results/final/cdc/pipeline_verifier.yaml`](./results/final/cdc/pipeline_verifier.yaml) / [`pipeline_verifier.json`](./results/final/cdc/pipeline_verifier.json)) with different ops, thresholds, redaction prefix, tier labels, and output columns produced byte-for-byte identical output across Redpanda Connect, `cdc-blood` 1t, and `cdc-blood` 4t (`1,116` lines, SHA-256 `9827d0dd...`).

| Workload (Pinned vCPUs) | Engine & Config | Runs x Iters | Wall Time | Throughput | Peak RSS (`wait4`) | Order | Blood Ratio |
|---|---|---:|---:|---:|---:|---|---|
| **Binary Size** | Redpanda Connect `v4.125.0` | - | `333.89 MiB` | - | - | - | - |
| | **`cdc-blood-rel` (`v3`)** | - | **`863.4 KiB`** | - | - | - | **396x smaller** |
| **Cold Start** (`tiny_bench.c`, `c0`) | Redpanda Connect `v4.125.0` | `3x1` | `757.4 ms` (`751-774`) | - | `212.3 MiB` | Yes | - |
| | **`cdc-blood-rel` (`v3`)** | `3x1` | **`2.57 ms`** (`2.33-8.70`) | - | **`1.36 MiB`** | Yes | **295x faster, 156x RAM** |
| **500k, 1 Thread** (`c0`, `GOMAXPROCS=1`) | RC default / batched (`1024`) / tuned+`GOGC=200` | `1x1` | `59.55 s` / `45.52 s` / `41.91 s` | `8.4k` / `11.0k` / `11.9k ev/s` | `268.7` / `279.5` / `337.8 MiB` | Yes | - |
| | **`cdc-blood-rel` (`v3`)** | `3x1` | **`851.5 ms`** (`850-866`) | **`587,233 ev/s`** | **`12.12 MiB`** | **Yes** | **49.2x vs tuned / 69.9x vs default, 22.2x-27.9x RAM** |
| **500k, 4 Threads** (`c0-3`, `GOMAXPROCS=4`) | RC default / batched (`1024`) / tuned+`GOGC=200` | `1x1` | `21.07 s` / `13.87 s` / `11.09 s` | `23.7k` / `36.1k` / `45.1k ev/s` | `241.3` / `312.3` / `416.0 MiB` | No | - |
| | **`cdc-blood-rel` (`v3`)** | `3x1` | **`462.2 ms`** (`453-484`) | **`1,081,811 ev/s`** | **`13.37 MiB`** | **Strict** | **24.0x vs tuned / 45.6x vs default, 18.0x-31.1x RAM** |

`BLOOD_RT_SCRUB=1 blood test --release .` passes `9/9` tests, including `@budget(max_heap_allocs: 0, max_buffer_copies: 0)`, `std.sim.SimDisk` exhaustive `sim_fs_cut_sweep()`, and `pkg/verify` BFS model checking.

---

## 2. Apache Kafka `4.4.0` (KRaft) vs `kafka-blood`

![kafka-blood vs Apache Kafka 4.4.0](./charts/chart_kafka_blood.png)

Implements 14 Kafka 4.x wire APIs (`InitProducerId` hands out monotonic producer IDs so default idempotent Kafka 4.x clients connect unmodified, though per-partition sequence tracking and retry deduplication are not implemented), writes Kafka v2 `.log` + 4 KiB sparse `.index` segments (verified `0` errors by unmodified `kafka-dump-log.sh --verify-index-only --deep-iteration`), and streams `Fetch` via kernel `std.sys.Net.sendfile`.

Removing `Fs.sync_dir_os` from [`kafka-blood/segment.blood`](./kafka-blood/segment.blood) and [`kafka-blood/log_engine.blood`](./kafka-blood/log_engine.blood) makes both `std.sim.SimDisk` power-loss tests fail immediately with `0` recovered records ([`results/final/kafka/test_kafka_blood_without_sync_dir.log`](./results/final/kafka/test_kafka_blood_without_sync_dir.log), `7/9 passed, 2 failed`); with `sync_dir_os` in place and directory-sync errors propagated, all `9/9` release tests pass ([`results/final/kafka/test_kafka_blood.log`](./results/final/kafka/test_kafka_blood.log)).

| Workload (Broker `0-1`, Client `2-3`) | Runs x Iters (Blood vs Kafka) | Apache Kafka `4.4.0` (`G1GC` / `ZGC`) | `kafka-blood` (`-rel`, `v3`) | Ratio / Notes |
|---|---:|---:|---:|---|
| **Cold Start** (`pagecache` / `fsync`) | `1x1` | `4,899-4,914 ms` / `4,272 ms` | **`14.0 ms`** / **`11.5 ms`** | **~350x faster** |
| **Idle `VmRSS`** | `1x1` | `378.7-394.6 MiB` | **`1.29 MiB`** | **294x-306x less** |
| **Peak `VmHWM` under load** (`pagecache` / `fsync`) | `1x1` | `970` (G1) / `1,145` (ZGC) / `405 MiB` | **`5.38 MiB`** / **`1.38 MiB`** | **180x-213x** (`pagecache`) / **294x** (`fsync`) |
| **257 MiB `.log` Scan** (1t vs 1t fair no-SHA256) | `3x5` vs `1x5` | `249.1 ms` (`1,032 MB/s`, 1t `FairJavaScan`) | **`156.9 ms`** (`1,638 MB/s`) | **1.59x** (1t vs 1t; Blood 4t scales to `57.0 ms` / `4,511 MB/s`, no 4t Java) |
| **257 MiB `.log` Compaction** (`fsync` + `sync_dir_os`) | `3x1` vs `1x3` | `1,663.5 ms` (`154.5 MB/s`, `875 MiB`) | **`639.7 ms`** (`401.9 MB/s`, `17 MiB` priv) | **2.60x faster**, bit-exact SHA-256 (`kafka-dump-log.sh` `invalid=0`) |
| **Sequential Fetch** (`sendfile`, 1 MiB) | `1x1` | `293.8-319.0 MB/s` (`p99 4.9-6.1 ms`) | **`562.6 MB/s`** (`p99 1.09 ms`) | **1.76x-1.91x faster** |
| **Official `kafka-producer-perf-test`** (batch 200k) | `1x1` | `64.6-67.4k msg/s` | **`81.4k msg/s`** | **1.21x-1.26x** (single run) |
| **Official `kafka-producer-perf-test`** (low-lat 50k) | `1x1` | `22.7k` (G1) / `27.1k` (ZGC) | **`27.6k msg/s`** | **1.02x tie vs ZGC** (`1.22x` vs G1) |
| **Official `kafka-consumer-perf-test`** (200k) | `1x1` | `116.7` (G1) / `133.6 MB/s` (ZGC) | `129.2 MB/s` (`rebal 0.54 s`) | **0.97x tie vs ZGC** (client JVM bound) |
| **Sync 4-conn `wire-client` `b=1` / `b=16`**\* | `1x1` | `14.5k` (`p50 251 us`) / `120.3k msg/s` | **`36.2k`** (`p50 96 us`) / **`137.1k msg/s`** | **2.50x / 1.14x** (\*1 in-flight/conn = RTT-bound, not broker ceiling) |
| **Literal `fsync-stable` `b=1` / `b=16`** (1 conn) | `1x1` | `145.8` (`p50 6.02`) / `2,140 msg/s` (`p50 6.95`, `p99 14.1 ms`) | `225.9` (`p50 4.05`) / `1,212 msg/s` (`p50 6.33`, `p95 58.7`, `p99 124.6 ms`) | `b=16` is `0.57x` throughput (faster median, heavy tail on `overlayfs` disk) |

---

## 3. Prometheus TSDB `v3.17.0` vs `tsdb-blood`

![tsdb-blood vs Prometheus TSDB v3.17.0](./charts/chart_tsdb_prometheus.png)

Single unified 64-stripe concurrent `UnifiedHead`, 4-thread wave-parallel cold WAL replay, bit-exact Gorilla XOR chunks (202/202 verified by Go `chunkenc.FromData`), and runtime `pkg/regex` matchers. Measurements are `3x1` medians for ingest, replay, and RSS and `3x5` medians for the 6-query suite (both engines), compared against Go `GOGC=50`, `100`, and `200`, matching all 6 queries across 27/27 live and cold runs (`0` mismatches).

| Dataset (`wal=none, ref=T`) | Unified 4-vCPU Ingest (`3x1`, Blood vs Best Go) | `tsdb_only` RSS (`3x1`) | 4-vCPU Cold WAL Replay (`3x1`) | 1t 6-Query Suite (`3x5`, `pkg/regex`) | Query RSS (`3x1`) |
|---|---|---|---|---|---|
| **`full_100k`** (100k x 60 = 6M) | **`8.29`** vs `5.91 M/s` (**1.40x**; Snappy **1.48x**, `ref=F` **1.74x**) | **`117`** vs `165 MiB` (**1.41x**) | **`833`** vs `1,048 ms` (**1.26x**; Snappy **1.33x**) | **`56.8`** vs `199-200 ms` (**3.52x**) | **`117`** vs `269-292 MiB` (**2.31x-2.50x**) |
| **`full_250k`** (250k x 24 = 6M) | **`7.96`** vs `3.26 M/s` (**2.44x**; Snappy **2.78x**) | **`172`** vs `258 MiB` (**1.50x**) | **`1,115`** vs `1,848-2,093 ms` (**1.66x-1.88x**) | **`79.2`** vs `318-324 ms` (**4.01x**) | **`174`** vs `413-496 MiB` (**2.37x-2.85x**) |
| **`full_500k`** (500k x 20 = 10M) | **`6.01`** vs `2.27-2.33 M/s` (**2.58x-2.64x**) | **`340`** vs `482-484 MiB` (**1.42x**) | **`2,251`** vs `3,845-4,368 ms` (**1.71x-1.94x**) | **`156.1`** vs `584-662 ms` (**3.74x-4.24x**) | **`346`** vs `827-922 MiB` (**2.39x-2.67x**) |

Binary size: **`1.74 MiB`** vs **`27.56 MiB`** (**15.8x** smaller). Note: at 500k under `GOGC=200`, Go ran `0` GC cycles (`0 ms` pause) and hit `2.27 M/s`, so the widening ingest ratio (`1.40x -> 2.58x`) tracks the drop in scrapes per series (`60 -> 20`, tripling the share of cold series registration) rather than GC pauses. On scrape-0 at 500k, Blood's shared `HeadIndex` lock also raised single-commit `p50` (`617 us` vs Go `481-509 us`) and `p99.9` (`34.5 ms` vs Go `11.6-18.1 ms`).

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

## Repository Layout

- `cdc-blood/` - Runtime config-driven Debezium CDC ETL engine in Blood
- `kafka-blood/` - 14-API Kafka 4.x wire broker & v2 `.log`/`.index` storage engine in Blood
- `tsdb-blood/` - Unified 64-stripe Prometheus TSDB engine in Blood
- `baselines/` - Unmodified upstream harness code (Go/Java), configs, specs, and runner scripts
- `charts/` - 2x PNG benchmark charts
- `results/` - Benchmark report (`FINAL_AUDIT_AND_RESULTS.md`), superseded Round-1 notes (`AUDIT_AND_RESULTS.md`, kept for provenance), repo-relative suite scripts (`run_suite_*.sh`, `final/run_suite_*.sh`), and raw JSON/log receipts (including `test_kafka_blood_without_sync_dir.log`, `blood_*_dumplog_verify.txt`, `verifier_parity.log`, `cold_start_tiny_bench.json`, and `rc_1t_batched_tuned_gogc200.json`)
- `scripts/setup_upstream.sh` - End-to-end setup & build script
