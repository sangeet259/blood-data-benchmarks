# Quiet-Machine Benchmark Report & Verification Receipts: Blood 0.0.22 vs Redpanda Connect 4.125, Apache Kafka 4.4.0, and Prometheus TSDB 3.17.0

**Scope:** Serialized quiet-machine benchmarks, bit-exact correctness checks, and raw verification receipts
**Date:** 2026-12-25 UTC
**Verification Status:** All correctness checks, binary ISA/`unsafe` checks, and release test suites passed across all three projects, with scope limits, trial counts, and non-wins documented inline below.

---

## 0. Environment, Toolchains & Binary Footprint Audit

All measurements ran **strictly sequentially** on an idle 4-vCPU KVM VM (`0` stray background processes verified before and after every suite). All primary Blood numbers use fair `x86-64-v3` binaries (`0 %zmm` / no AVX-512). Trial counts throughout this report use `runs x iters` notation (for example, `3x1` means 3 separate process runs with 1 timed iteration each; `3x5` means 3 runs with 5 timed iterations each; `1x5` means 1 process with 5 timed iterations).

| Property | Value |
|---|---|
| CPU | Intel(R) Xeon(R) CPU @ 2.00 GHz (Skylake-X, Family 6 Model 85 Stepping 3), **4 vCPUs** (cores `0-3`, 2 L1d/L1i/L2 cache instances per `sysinfo.txt`, likely 2 physical cores with SMT), 38.5 MiB L3 |
| RAM / OS / Kernel / FS | 15 GiB RAM, Ubuntu 24.04, Linux `6.18.65 #1-DevBox SMP PREEMPT_DYNAMIC x86_64`, `overlay` (`overlayfs`) |
| Blood Compiler | `blood 0.0.22 (#22a8a91f, store vintage #97d9c993)` |
| Upstream Baselines | Redpanda Connect `v4.125.0` (Go), Apache Kafka `4.4.0` (OpenJDK `21.0.13.0.3`), Prometheus TSDB `v3.17.0` (`prometheus@v0.317.0`, `go1.26.10`) |

### Binary Size, `unsafe`/FFI & ISA Disassembly Audit

| Artifact | Build Target / Flags | Exact Size | `unsafe`/FFI | `%zmm` (AVX-512) | `%ymm` (AVX2) | HW `crc32` |
|---|---|---:|---|---:|---:|---:|
| **`cdc-blood-rel`** (primary fair) | `blood build --release` (`x86-64-v3`) | **863.4 KiB** (`884,112 B`) | `0` | `0` | `2,996` | `0` |
| `cdc-blood` (`-thin`) | `blood build --release --lto=thin` (`x86-64-v3`) | **863.4 KiB** (`884,112 B`) | `0` | `0` | `3,071` | `0` |
| Redpanda Connect `v4.125.0` | Upstream Linux x86_64 release | **333.89 MiB** (`350,113,952 B`) | Go runtime | `0` | Yes | Yes |
| **`kafka-blood-broker-rel`** (primary fair) | `blood build --release` (`x86-64-v3`) | **719.4 KiB** (`736,656 B`) | `0` | `0` | `1,871` | `0` |
| **`kafka-blood-log-rel`** (primary fair) | `blood build --release` (`x86-64-v3`) | **839.4 KiB** (`859,536 B`) | `0` | `0` | `2,625` | `0` |
| Apache Kafka `4.4.0` distro | Official tarball + OpenJDK 21 runtime | **136 MiB** (+ ~200+ MiB JDK) | JVM | JVM JIT | JVM JIT | SSE4.2 |
| **`tsdb-blood`** (primary fair) | `blood build --release` (`x86-64-v3`) | **1.74 MiB** (`1,826,192 B`) | `0` | `0` | `10,029` | `0` |
| `tsdb-blood-v4` (appendix only) | `BLOOD_CPU=x86-64-v4 --release --lto thin` | **1.77 MiB** (`1,850,768 B`) | `0` | `411` | `9,402` | `0` |
| Go `bench_prom_tsdb` (`v0.317.0`) | `go build` (`go1.26.10`) | **27.56 MiB** (`28,902,318 B`) | Go runtime | `0` | Yes | `348` |

*ISA note:* Blood `0.0.22`'s `std.hash.crc32c` emits pure software CRC-32C (`0` hardware `crc32` instructions across all Blood binaries), whereas both OpenJDK 21 and Go (`348` `crc32` instructions) use SSE4.2 hardware CRC-32C. Likewise, this Skylake-X VM has no SHA-NI hardware (`std.crypto.sha256_into` is pure software FIPS 180-4 SHA-256).

---

## 1. Suite C: Redpanda Connect `v4.125.0` vs `cdc-blood` (Debezium CDC Streaming ETL)

### 1.1 Runtime-Config & Correctness Verification
- **Zero `unsafe`, zero FFI, zero hardcoding:** `rg` across `plan.blood`, `scan.blood`, `lru.blood`, `checkpoint.blood`, `engine.blood`, and `main.blood` found **0 `unsafe`/`extern`/`asm`/`ffi`** and **0 hardcoded benchmark identifiers** (`amount_cents`, `email_sha256`, `ssn_redacted`, `platinum`, `standard`, `***-**-`, `payments_prod`, `customer_id`, `src_lsn`, `cdc_500k`).
- **Runtime pipeline engine:** `plan.blood` compiles arbitrary v1 JSON configs into a CSR Path Trie with per-node open-addressed edge hash tables; `scan.blood` performs full RFC 8259 JSON validation (UTF-8, escapes with `Surrogates.Reject`, control byte rejection, number syntax, nesting depth <= 128, trailing garbage rejection) + FIPS 180-4 `std.crypto.sha256_into`; `lru.blood` implements a 64B cache-line-aligned O(1) bounded LRU (`cap=65536`) with backward-shift deletion and an overflow map for keys >40B.
- **Release tests (`BLOOD_RT_SCRUB=1 blood test --release .`):** **`9/9 PASS`** (`final/cdc/test_cdc_blood.log`), including a 3rd synthetic config, `@budget(max_heap_allocs: 0, max_buffer_copies: 0)` steady-state proof, `SimDisk` exhaustive `sim_fs_cut_sweep()` + 16-seed power-loss/ENOSPC/EIO crash recovery on `commit_checkpoint`, and `pkg/verify` BFS formal model check + 2 fail-first `verify.breaks` mutants.
- **Unseen 4th Config Parity (`pipeline_verifier.yaml` vs `pipeline_verifier.json`):** Tested a 4th unseen config (`op == "u"`, `source.table != "refunds"`, `after.amount_cents >= 15000`, `#` separator, `window_cap=4096`, prefix `"MASKED-"`, tiers `whale`/`silver`/`bronze`, 9 renamed output columns) across unmodified Redpanda Connect, `cdc-blood` 1t, and `cdc-blood` 4t on `cdc_smoke.ndjson`:
  - All three outputs matched **BYTE-FOR-BYTE** (`cmp` exit 0, `1,116` lines, exact SHA-256 `9827d0dd3f3d29592b426168e9cec32955d26ea984288778b3c267721283541c`).
- **Smoke + Full 500k Golden Oracle Parity:** `cdc_tool verify -strict-order` passed bit-for-bit on `cdc_smoke.ndjson` (`pipeline.json` `6,620` recs & `pipeline_alt.json` `1,149` recs) AND on **every `cdc_500k.ndjson` run** (`328,144` recs, `canonical_sorted_sha256=fb8ce56f...`, **`ordered_match=true`** on both 1t and 4t).

### 1.2 Quiet-Machine Benchmarks: Cold Start & Full 500k (`cdc_500k.ndjson`, 252.54 MiB -> 328,144 surviving)

*Redpanda Connect Tuning:* Beyond default `pipeline.yaml` and batched `pipeline_batched.yaml` (`count=1024`), we also tuned Redpanda Connect (`pipeline_batched_tuned.yaml`: `metrics: none`, pre-computed `meta dedup_key` in Stage 1, `batch_policy.count=1024`, `GOGC=200`) on both 1 thread and 4 threads, speeding 4-thread Redpanda Connect up from `21.07 s` to `11.09 s` (`1.90x`) and 1-thread from `59.55 s` to `41.91 s` (`1.42x`).

| Workload / Config (Pinned Cores) | Engine | Runs x Iters | Wall Time ms (min-max) | Throughput (ev/s) | Input MB/s | Peak RSS (`wait4`) | Order Preserved? | Blood Ratio |
|---|---|---:|---:|---:|---:|---:|---|---|
| **Cold Start** (1-line, C `vfork`+`wait4`, `c0`) | Redpanda Connect `v4.125.0` | `3x1` | `757.4` (`751.3-773.6`) | - | - | `212.3 MiB` | Yes | `1.0x` |
| | **`cdc-blood-rel` (`v3 --release`)** | `3x1` | **`2.57`** (`2.33-8.70`) | - | - | **`1.36 MiB`** | Yes | **295x faster (`294.6x`), 156x less RAM** |
| **500k, 1 Thread** (`taskset -c 0`, `GOMAXPROCS=1`) | Redpanda Connect `pipeline.yaml` (default) | `1x1` | `59,554.8` | `8,396` | `4.24` | `268.7 MiB` | Yes | `1.0x` |
| | Redpanda Connect `pipeline_batched.yaml` | `1x1` | `45,522.5` | `10,984` | `5.55` | `279.5 MiB` | Yes | `1.31x` |
| | Redpanda Connect **tuned + `GOGC=200`** | `1x1` | **`41,913.2`** | **`11,929`** | **`6.03`** | `337.8 MiB` | Yes | `1.42x` (best 1t RC) |
| | **`cdc-blood-rel` (`v3 --release`)** | `3x1` | **`851.5`** (`849.5-866.3`) | **`587,233`** | **`296.6`** | **`12.12 MiB`** | **Yes** | **49.2x vs tuned / 53.5x vs batched / 69.9x vs default; 22.2x-27.9x RAM** |
| | `cdc-blood` (`v3 --lto=thin`) | `3x1` | `864.6` (`854.2-1,007.5`) | `578,314` | `292.1` | `12.16 MiB` | Yes | `48.5x` vs tuned |
| **500k, 4 Threads** (`taskset -c 0-3`, `GOMAXPROCS=4`) | Redpanda Connect `pipeline.yaml` (default) | `1x1` | `21,066.5` | `23,734` | `11.99` | `241.3 MiB` | **No** (`false`) | `1.0x` |
| | Redpanda Connect `pipeline_batched.yaml` | `1x1` | `13,868.0` | `36,054` | `18.21` | `312.3 MiB` | **No** (`false`) | `1.52x` |
| | Redpanda Connect **tuned + `GOGC=200`** | `1x1` | **`11,089.2`** | **`45,089`** | **`22.77`** | `416.0 MiB` | **No** (`false`) | `1.90x` (best 4t RC) |
| | **`cdc-blood-rel` (`v3 --release`)** | `3x1` | **`462.2`** (`453.2-483.9`) | **`1,081,811`** | **`546.4`** | **`13.37 MiB`** | **Yes (`strict`)** | **24.0x vs tuned / 30.0x vs batched / 45.6x vs default; 18.0x RAM vs lowest-RAM RC (31.1x vs tuned)** |
| | `cdc-blood` (`v3 --lto=thin`) | `3x1` | `511.8` (`382.2-524.0`) | `976,973` (best `1.31M`) | `493.5` | `13.35 MiB` | Yes (`strict`) | `21.7x` median (`29.0x` best) vs tuned |

*(Note: Python `subprocess.Popen` `wait4` inherits Python's ~9.6 MiB `ru_maxrss` floor on tiny binaries; cold-start RSS above was measured via a minimal C `vfork`+`wait4` harness `final/cdc/tiny_bench.c` -> `final/cdc/cold_start_tiny_bench.json` for both engines identically, and 500k RSS >12 MiB is well above Python's floor.)*

---

## 2. Suite A (Round-2 Final): Apache Kafka `4.4.0` vs `kafka-blood`

### 2.1 Round-2 Code & Correctness Checks
- **Eliminated `Vec<BatchDirEntry>` (`segment.blood`):** Removed the unbounded in-memory batch table; `PartitionLog.lookup_fetch` uses Kafka's 8-byte sparse `.index` (4 KiB interval) binary search + 16-byte sequential cursor cache + `scan_start_batch` (`Fs.read_at(8192)`) fallback. Result: broker peak `VmHWM` under full >3M-message `pagecache` load dropped from `50.6 MiB` (Round 1) to **`5.38 MiB`** (**180x-213x lower than Apache Kafka 4.4.0**).
- **Literal POSIX `fsync` parity & directory sync error propagation (`segment.blood:246,284,288,410-426`, `log_engine.blood:636,640`, `main.blood:82-83`):** `--fsync` defaults to `FsyncMode.Stable` (`SyncMode.Stable` = full POSIX `fsync` on `.log` + updated `.index`, confirmed in `broker.log`: `mode=fsync-stable`), matching Apache Kafka's `FileChannel.force(true)`. Both `segment.blood` (segment creation / roll) and `log_engine.blood` (`compact_log_file` with `--fsync`) call `Fs.sync_dir_os` and propagate any `IoError` as `SegmentError.Io` (closing open FDs on error).
- **Release tests & format checks:** `blood check .` + `blood test --release .` -> **`9/9 PASS`** (`final/kafka/test_kafka_blood.log`, including sparse `.index` random-seek & KIP-74 test, 32-seed `SimDisk` broker crash sweep, 16-seed `SimDisk` `compact_log_file` crash sweep, `SimFsFaults`, and `pkg/verify` BFS proof). Unmodified `kafka-dump-log.sh --verify-index-only --deep-iteration` passed with **`invalid=0`** on compacted segments AND live broker `pagecache` + `fsync-stable` segments.

### 2.2 Suite A1: Direct 257 MiB (1M Records, 15,625 Batches) `.log` Engine Parity

| Benchmark (257.07 MiB `.log`, `acct-` prefix) | Runs x Iters (Blood vs Java) | Apache Kafka `4.4.0` (1 GiB heap) | `kafka-blood-log-rel` (fair `v3`) | Ratio / Fairness Note |
|---|---:|---:|---:|---|
| `.log` Scan (**fair no-SHA256**, 1t vs 1t) | `3x5` vs `1x5` | `249.1 ms` (`1,032 MB/s`, `711 MiB` RSS, 1t `FairJavaScan` on 4c JVM) | **`156.9 ms`** 1t (`1,638 MB/s`, `1.47 MiB` priv RSS) | **1.59x (1t vs 1t)** (`FairJavaScan` is single-threaded; `258 MiB` `VmHWM` = shared `mmap`) |
| `.log` Scan (**Blood 4t scaling**, no 4t Java baseline) | `3x5` vs `-` | `-` | **`57.0 ms`** 4t (`4,511 MB/s`) | Blood 4-thread scaling only (no 4t Java counterpart built) |
| `.log` Scan (**unmodified `KafkaLogBench`** w/ 2x SHA-256 in loop vs Blood w/ `--sha256`) | `3x1` vs `1x5` | `1,675.5 ms` 1c / `1,716.8 ms` 4c (`365-710 MiB`) | `1,757.7 ms` 1t wall (incl. 1x SW SHA-256) | **~0.95x tied** if SHA-256 is timed inside loop (harness asymmetry) |
| `.log` Compact (`--retain-tombstones --fsync`, + `sync_dir_os`, 99,993 recs) | `3x1` vs `1x3` | `1,663.5 ms` (`154.5 MB/s`, `874.5 MiB` RSS) | **`639.7 ms`** (`627.8-682.2 ms`, **`401.9 MB/s`**, `17.1 MiB` priv RSS / `300 MiB` HWM) | **2.60x faster**, ~20x less priv RAM, bit-exact SHA-256 `efc44f45...`, `kafka-dump-log.sh` `invalid=0` |

### 2.3 Suite A2: Live Broker Wire-Protocol Parity (`taskset -c 0-1` Broker, `taskset -c 2-3` Client, `1x1`)

*(Apache Kafka `4.4.0` KRaft RF=1 1 GiB heap quiet receipts from Round 1 `kafka-broker/`; Round-2 `kafka-blood-broker-rel` receipts in `final/kafka/`. All live broker runs are single-trial `1x1`.)*

| Metric / Workload (512 B, `acks=1`, `1x1`) | Kafka `4.4.0` (`g1gc`) | Kafka `4.4.0` (`zgc`) | `kafka-blood-broker-rel` (R2, `v3`) | Blood vs Best Kafka |
|---|---:|---:|---:|---|
| **Cold Start** (`pagecache` / `fsync`) | `4,899 ms` / `4,272 ms` | `4,914 ms` / - | **`14.0 ms`** / **`11.5 ms`** | **~350x faster** |
| **Idle `VmRSS`** | `378.7 MiB` | `394.6 MiB` | **`1.29 MiB`** | **294x-306x smaller** |
| **Peak `VmHWM`** (`pagecache` / `fsync`) | `969.8 MiB` / `404.8 MiB` | `1,145.0 MiB` / - | **`5.38 MiB`** / **`1.38 MiB`** | **180x-213x** (`pagecache`) / **294x** (`fsync`) |
| **Open-Loop `5k msg/s`** (`b=1`, p50 / p99 / p99.9) | `2.99 / 479.8 / 510.4 ms` | `0.75 / 3.01 / 4.88 ms` | **`0.64 / 1.98 / 5.07 ms`** (`2.55 MiB`) | **1.52x p99 vs ZGC** (`242x` vs G1), p99.9 tied w/ ZGC |
| **Open-Loop `15k msg/s`** (`b=1`, tput / p50 / p99) | `13.0k` SAT / `601 / 1,494 ms` | `13.2k` SAT / `538 / 1,402 ms` | **`15.0k` / `0.49 ms` / `86.6 ms`**\* (`p95 1.90 ms`) | **Sustains full 15k**; **16x-17x** lower p99 (R1 was `1.39 ms`) |
| **Sync 4-conn `wire-client` `b=1`** (1 in-flight/conn, tput / p50 / p99 / p99.9) | `14.3k/s` / `254 / 682 / 2,678 us` | `14.5k/s` / `251 / 682 / 3,204 us` | **`36.2k/s` / `96 / 353 / 1,123 us`** (`max 7.5 ms`) | **2.50x RTT-bound tput**, **1.93x p99, 2.38x p99.9** (not Kafka broker ceiling) |
| **Sync 4-conn `wire-client` `b=16`** (1 in-flight/conn, tput / p50 / p99 / p99.9) | `120.3k/s` / `450 / 1,957 / 5,158 us` | `111.4k/s` / `474 / 2,476 / 5,569 us` | **`137.1k/s` / `395 / 1,098 / 2,569 us`** (`5.0 MiB`) | **1.14x-1.23x tput**, **1.78x-2.26x p99** (1 core, SW CRC32C) |
| **Sequential Fetch** (`sat16`, 1 MiB, `sendfile`) | `319.0 MB/s` (`p99 4.90 ms`) | `293.8 MB/s` (`p99 6.07 ms`) | **`562.6 MB/s` (`1.11M/s`, `p99 1.09 ms`)** | **1.76x-1.91x faster**, **4.5x-5.6x lower p99** |
| **Official `kafka-producer-perf-test`** (lowlat 50k / batch 200k) | `22.7k` / `67.4k msg/s` | `27.1k` / `64.6k msg/s` | **`27.6k`** / **`81.4k msg/s`** (`p99 307 vs 365 ms`) | **1.02x tie vs ZGC** lowlat / **1.21x-1.26x** batched (`1x1`) |
| **Official `kafka-consumer-perf-test`** (`fetch.MB/s`, 200k) | `116.7 MB/s` (`rebal 5.31 s`) | `133.6 MB/s` (`rebal 13.79 s`) | **`129.2 MB/s`** (`rebal 0.54 s`) | **0.97x tie vs ZGC** (Java consumer JVM bottleneck) |
| **Literal `fsync-stable` `b=1`** (1 conn, 8s) | `145.8 msg/s` (`p50 6.02 / p99 16.26 ms`) | - | **`225.9 msg/s` (`p50 4.05 / p99 8.11 ms`, `1.36 MiB`)** | **1.55x faster, 2.00x lower p99, 297x less RAM** |
| **Literal `fsync-stable` `b=16`** (1 conn, 8s) | **`2,140 msg/s`** (`p50 6.95 / p99 14.12 ms`) | - | `1,212 msg/s` (`p50 6.33 / p95 58.7 / p99 124.6 ms`, `1.38 MiB`) | **0.57x throughput** (faster `p50`, heavy tail on `overlayfs` disk; see §4 #2) |

*\*During Round-2 `ol_15k_b1`, one ~125 ms Linux `overlayfs` dirty-page writeback stall lifted `p99` to `86.6 ms` while `p50=0.49 ms` and `p95=1.90 ms` (in Round 1 on the identical workload, `p99=1.39 ms`); under the 4-conn synchronous `wire-client` (1 in-flight request/conn), Kafka G1/ZGC hit ~13-14.5k msg/s and queued to `p99=1,402-1,494 ms`.*

---

## 3. Suite B (Round-2 Final): Prometheus TSDB `v3.17.0` vs `tsdb-blood` (100k, 250k & 500k Series)

### 3.1 Architectural Parity & Verification
- **Single Unified 64-Stripe Concurrent `UnifiedHead` (`striped_head.blood`):** 64 cache-line-padded `Mutex<SeriesStripe>` buckets + one unified `Mutex<HeadIndex>` (`SymTable` + `Postings`), matching Prometheus TSDB's `stripeSeries` architecture with zero unmerged worker Heads. Live in-process queries (`--verify-query-out`) immediately after concurrent 4-worker ingest matched `golden_{100k,250k,500k}.json` **6/6 exact**.
- **4-Core Wave-Parallel Cold WAL Replay (`striped_head.blood:1014-1600`):** 2 MiB wave streaming + 4x4 disjoint `Channel<ShardBuf>` transpose matrix (Phase 1 parallel CRC32C/Snappy/varint decode, Phase 3 parallel disjoint 16-stripe Gorilla encoding) with sequential torn-tail repair fallback. Turned Round-1's `0.80x` loss on `full_100k` into a **1.26x-1.95x win across all datasets**.
- **Runtime `pkg/regex` (`index.blood:578-622`, `bench_cli.blood:516`):** Replaced `Matcher.Prefix` with runtime `regex.Matcher.compile("^(?:$pattern)$")` on `q4_regex_cdc_topics`, plus 1 untimed warmup pass before 5 timed iterations matching Go `bench_prom_tsdb` identically.
- **Verification Gates:** `blood check .` + `blood test --release .` -> **`12/12 PASS`** (`final/tsdb/test_tsdb_blood.log`); upstream Go `verify-gorilla` -> **`PASS: 202 Gorilla XOR chunks (12,136 samples) bit-for-bit`**; automated Python parity check across **all 27 Round-2 Blood query runs** (3 live post-ingest + 24 cold replayed across `100k`, `250k`, `500k`) -> **`0 mismatches`** (`rel_tol=1e-9`).

### 3.2 Quiet-Machine Benchmarks (`3x1` Medians for Ingest / Replay / RSS; `3x5` Medians for 6-Query Suite; 4-Core Ingest/Replay `0-3`, 1-Core Blood Query `0`)

#### B.1 `full_100k.bin` (100,000 series x 60 scrapes = 6M samples)

| Engine / Config | Unified Ingest M/s (`3x1`, min-max) | Commit p50 / p99 / p99.9 | `tsdb_only` RSS | 4c Cold Replay ms (`3x1`, min-max) | Replay RSS | 1t 6-Query ms (`3x5`, min-max) | Query RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| Go `GOGC=50` (`none`, `ref=T`) | `5.56` (`5.23-5.87`) | `555 / 4,927 / 12,423 us` | `165.7 MiB` | `1,063.2` (`1,045-1,115`) | `222.1 MiB` | `198.90` (`194.2-199.4`) | `269.0 MiB` |
| Go `GOGC=100` (`none`, `ref=T`) | `5.91` (`5.77-5.96`) | `538 / 5,386 / 12,578 us` | `165.1 MiB` | `1,047.9` (`1,018-1,104`) | `238.6 MiB` | `200.15` (`197.4-206.2`) | `290.9 MiB` |
| Go `GOGC=200` (`none`, `ref=T`) | `5.64` (`5.24-5.89`) | `564 / 5,622 / 10,292 us` | `165.3 MiB` | `1,056.2` (`1,033-1,078`) | `254.7 MiB` | `198.89` (`197.2-208.5`) | `292.0 MiB` |
| Go `GOGC=100` (`snappy`, `ref=T`) | `5.10` (`4.93-5.10`) | `771 / 5,284 / 13,776 us` | `165.0 MiB` | `1,097.2` (`1,087-1,128`) | `237.6 MiB` | `200.73` (`200.6-205.7`) | `296.5 MiB` |
| Go `GOGC=100` (`none`, `ref=F`) | `2.66` (`2.65-2.69`) | `569 / 4,963 / 11,523 us` | `168.4 MiB` | `1,124.5` (`1,107-1,227`) | `240.8 MiB` | `205.89` (`202.7-208.9`) | `296.9 MiB` |
| **`tsdb-blood` `v3` (`none`, `ref=T`)** | **`8.29`** (`7.54-8.54`, **1.40x**) | `853` / **`4,575 / 8,328 us`** | **`117.0 MiB`** (**1.41x**) | **`832.9`** (`822-888`, **1.26x**) | **`119.8 MiB`** (**1.85x-2.13x**) | **`56.84`** (`54.7-57.1`, **3.50x-3.52x**) | **`116.5 MiB`** (**2.31x-2.51x**) |
| **`tsdb-blood` `v3` (`snappy`, `ref=T`)** | **`7.57`** (`7.41-7.87`, **1.48x**) | `861 / 5,465 / 9,714 us` | **`117.1 MiB`** | **`826.1`** (`822-846`, **1.33x**) | **`119.4 MiB`** (**1.99x**) | **`55.70`** (`55.1-56.3`, **3.60x**) | **`116.2 MiB`** (**2.55x**) |
| **`tsdb-blood` `v3` (`none`, `ref=F`)** | **`4.64`** (`4.46-4.83`, **1.74x**) | `820 / 5,189 / 10,046 us` | **`117.0 MiB`** | **`796.3`** (`779-829`, **1.41x**) | **`117.6 MiB`** | **`56.53`** (`56.4-56.6`, **3.64x**) | **`114.6 MiB`** |
| *`tsdb-blood-v4` (appendix, `none`)* | *`8.33` (`8.02-8.39`)* | *`739 / 5,693 / 10,044 us`* | *`117.2 MiB`* | *`839.3` (`829-864`)* | *`120.5 MiB`* | *`54.40` (`54.2-56.7`, 3.66x)* | *`117.4 MiB`* |

#### B.2 `full_250k.bin` (250,000 series x 24 scrapes = 6M samples)

| Engine / Config | Unified Ingest M/s (`3x1`, min-max) | Commit p50 / p99 / p99.9 | `tsdb_only` RSS | 4c Cold Replay ms (`3x1`, min-max) | Replay RSS | 1t 6-Query ms (`3x5`, min-max) | Query RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| Go `GOGC=50` (`none`, `ref=T`) | `3.07` (`2.91-3.16`) | `490 / 7,443 / 13,697 us` | `258.3 MiB` | `2,092.9` (`1,981-2,104`) | `316.7 MiB` | `322.70` (`320.0-326.1`) | `412.5 MiB` |
| Go `GOGC=100` (`none`, `ref=T`) | `3.26` (`3.11-3.35`) | `482 / 5,849 / 8,817 us` | `257.7 MiB` | `2,035.9` (`1,955-2,086`) | `317.6 MiB` | `317.74` (`312.9-326.9`) | `483.3 MiB` |
| Go `GOGC=200` (`none`, `ref=T`) | `3.14` (`2.84-3.21`) | `484 / 6,040 / 10,322 us` | `257.9 MiB` | `1,848.3` (`1,837-1,955`) | `341.6 MiB` | `323.99` (`319.1-331.8`) | `496.4 MiB` |
| Go `GOGC=100` (`snappy`, `ref=T`) | `2.91` (`2.88-3.12`) | `616 / 6,423 / 11,401 us` | `257.8 MiB` | `2,086.8` (`2,057-2,174`) | `314.3 MiB` | `329.85` (`322.1-329.9`) | `478.7 MiB` |
| **`tsdb-blood` `v3` (`none`, `ref=T`)** | **`7.96`** (`7.82-8.26`, **2.44x**) | `613 / 6,756 / 13,364 us` | **`172.0 MiB`** (**1.50x**) | **`1,115.1`** (`1,107-1,399`, **1.66x-1.88x**) | **`179.2 MiB`** (**1.77x-1.91x**) | **`79.24`** (`79.0-81.2`, **4.01x**) | **`173.8 MiB`** (**2.37x-2.86x**) |
| **`tsdb-blood` `v3` (`snappy`, `ref=T`)** | **`8.09`** (`7.17-8.34`, **2.78x**) | `637 / 7,169 / 10,894 us` | **`172.2 MiB`** | **`1,071.8`** (`1,024-1,206`, **1.95x**) | **`172.6 MiB`** (**1.82x**) | **`80.41`** (`78.9-82.2`, **4.10x**) | **`173.7 MiB`** (**2.76x**) |

#### B.3 `full_500k.bin` (500,000 series x 20 scrapes = 10M samples)

| Engine / Config | Unified Ingest M/s (`3x1`, min-max) | Commit p50 / p99 / p99.9 | `tsdb_only` RSS (Go Heap) | 4c Cold Replay ms (`3x1`, min-max) | Replay RSS | 1t 6-Query ms (`3x5`, min-max) | Query RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| Go `GOGC=50` (`none`, `ref=T`) | `2.33` (`1.93-2.52`) | `481 / 7,073 / 14,395 us` | `482.3 MiB` (`432.6`) | `4,285.5` (`4,273-5,200`) | `601.2 MiB` | `608.83` (`579.0-626.7`) | `827.2 MiB` |
| Go `GOGC=100` (`none`, `ref=T`) | `2.28` (`2.21-2.62`) | `509 / 6,944 / 11,614 us` | `482.4 MiB` (`432.6`) | `4,368.2` (`4,113-4,489`) | `625.0 MiB` | `662.38` (`644.0-668.6`) | `921.7 MiB` |
| Go `GOGC=200` (`none`, `ref=T`) | `2.27` (`2.14-2.39`) | `501 / 7,187 / 18,104 us` | `484.0 MiB` (`432.6`) | `3,844.9` (`3,670-4,726`) | `641.9 MiB` | `584.34` (`567.2-657.1`) | `827.7 MiB` |
| **`tsdb-blood` `v3` (`none`, `ref=T`)** | **`6.01`** (`5.74-6.19`, **2.58x-2.64x**) | `617` / **`6,451`** / `34,454 us`\* | **`340.2 MiB`** (**1.42x**) | **`2,250.8`** (`2,174-2,315`, **1.71x-1.94x**) | **`353.1 MiB`** (**1.70x-1.82x**) | **`156.06`** (`155.1-164.6`, **3.74x-4.24x**) | **`345.7 MiB`** (**2.39x-2.67x**) |
| *`tsdb-blood-v4` (appendix, `none`)* | *`5.57` (`5.55-6.11`)* | *`642 / 7,564 / 38,680 us`* | *`340.2 MiB`* | *`2,351.5` (`2,350-2,397`)* | *`353.0 MiB`* | *`153.18` (`131.0-161.4`, 3.81x-4.32x)* | *`346.2 MiB`* |

*(Ingest ratio note: at `500k` under `GOGC=200`, Go ran `go_num_gc: 0` with `0 ms` GC pause and achieved `2.27 M/s`, no faster than `GOGC=50` at `2.33 M/s`. That rules out GC pauses as the driver of the widening `1.40x -> 2.58x` ingest ratio; scrapes per series drop from `60 -> 24 -> 20`, tripling the share of samples paying cold series-registration and label-indexing cost. Live in-process queries right after unified 4-worker ingest matched golden oracles 6/6 exact in `58.25 ms` on 100k, `84.42 ms` on 250k, and `158.94 ms` on 500k. Per-query `full_500k` breakdown `Blood v3` vs `Go GOGC=100`: `q1 0.041 vs 0.081 ms`, `q2 26.2 vs 102.0 ms`, `q3 39.6 vs 215.5 ms` [5.45x], `q4 (runtime regex) 48.5 vs 167.8 ms` [3.46x], `q5 27.2 vs 115.5 ms`, `q6 16.4 vs 65.3 ms`.)*

---

## 4. Caveats, Non-Wins & Summary of Verified Results

### Caveats, Non-Wins & Scope Limits
1. **TSDB Unified-Head Commit Tail Latency on Scrape 0 (`full_250k` / `full_500k`):** Moving from Round-1's unmerged worker Heads to a single unified `UnifiedHead` introduced a shared `Mutex<HeadIndex>` hold during scrape-0 new-series registration. While Blood's unified ingest throughput is **1.40x-2.64x faster** than Go, single-commit `p50` (`613-853 us` vs Go `481-564 us`) and `full_500k` `p99.9` (`34.5 ms` vs Go `11.6-18.1 ms`, driven by the opening 500k series-creation wave) are higher than Go's lock-free stripe posting append.
2. **Kafka Literal `fsync-stable` `b=16` (`1,212` vs `2,140 msg/s`, `0.57x`, noisy `overlayfs`):** While Blood led `fsync-stable` `b=1` (`226` vs `146 msg/s`, `p50 4.05` vs `6.02 ms`, `p99 8.11` vs `16.26 ms`), on `b=16` Blood's median latency was faster (`6.33 ms` vs `6.95 ms`) while a heavy tail (`p95 58.7 ms`, `p99 124.6 ms`, `max 208.7 ms` across 606 batches) dropped throughput to `1,212` vs `2,140 msg/s`. Because Round 1 `fdatasync` swung between `2,606` and `56 msg/s` (`p99 6.1 s`), single-run `overlayfs` `fsync` throughput is too noisy to call cleanly.
3. **Kafka `scan` Thread Parity, `wire-client` Concurrency & Official CLI Ties:**
   - `FairJavaScan.java` runs a single-threaded scan loop (`1x5` on a 4-vCPU JVM), so only **`1.59x`** (`156.9 ms` vs `249.1 ms`, `3x5 vs 1x5`, 1t vs 1t) is like-for-like; Blood's `57.0 ms` (`4,511 MB/s`) is 4-thread scaling with no 4-thread Java counterpart. Unmodified `KafkaLogBench scan` computes 2x SHA-256 inside its timed loop, so do not compare Blood's no-SHA scan against `1,717 ms`.
   - `wire-client/main.go` sends 1 synchronous in-flight request per connection across 4 connections, so its `b=1` throughput (`36.2k` vs `14.5k msg/s`) reflects per-request RTT (`96 us` vs `251 us` `p50`), not Kafka's broker saturation ceiling.
   - On official CLI tools (`1x1`), `kafka-producer-perf-test` low-latency (`linger.ms=0`) tied ZGC (`27.6k` vs `27.1k msg/s`, `1.02x`) and `kafka-consumer-perf-test` tied ZGC (`129.2` vs `133.6 MB/s`, `0.97x`, Java consumer JVM bound; rebalance was `0.54 s` vs `5.31-13.79 s`).
4. **Architectural Feature Scope:** All three Blood engines are focused core engines with zero `unsafe`/FFI, not drop-in replacements for every upstream enterprise feature: `cdc-blood` implements the declarative JSON ETL DSL + file/stdin + atomic checkpointing (no 200+ network connectors or Bloblang); `kafka-blood-broker` is a single-node/single-threaded 14-API broker (no KRaft Raft quorum, `__consumer_offsets`, ACL/TLS, `DelayedFetch`, or idempotent sequence tracking / retry deduplication: `InitProducerId` hands out monotonic producer IDs so default Kafka 4.x clients connect unmodified); `tsdb-blood` is an in-memory Head + WAL + Gorilla XOR + regex query engine (no immutable on-disk block compaction, OOO chunks, PromQL parser, or HTTP server). Blood `0.0.22` is early pre-alpha with unaudited crypto/TLS and known ownership-checker gaps.
5. **Hardware Topology & Session / Trial Counts:** `sysinfo.txt` reports 4 vCPUs over 2 L1/L2 cache instances (likely 2 physical cores with SMT). Live Kafka broker runs (`1x1`, Kafka in Round 1 vs Blood in Round 2 on the same idle VM) and 500k Redpanda Connect runs (`1x1`) are single-run receipts; all TSDB runs (`3x1` ingest/replay/RSS, `3x5` queries), Blood CDC runs (`3x1`), `tiny_bench` cold starts (`3x1`), Kafka `.log` scans (`3x5` Blood vs `1x5` Java), and `.log` compactions (`3x1` Blood vs `1x3` Java) use multi-run or multi-iteration medians.

### Summary of Verified Results (Fair `x86-64-v3`, Zero `unsafe`, Software CRC32C)
1. **Redpanda Connect `v4.125.0` vs `cdc-blood` (Runtime Config-Driven Debezium CDC ETL, 500k events / 252.5 MiB):**
   - **24.0x faster than tuned `GOGC=200` batched Redpanda Connect and 45.6x faster than default on 4 vCPUs** (`462 ms` / `1.08M ev/s`, `3x1`, strict order preserved vs `11.09-21.07 s`, `1x1`, unordered); **49.2x faster on 1 vCPU** (`852 ms` vs `41.91 s` tuned `GOGC=200`, `69.9x` vs `59.55 s` default).
   - **396x smaller binary** (`863 KiB` vs `333.9 MiB`), **295x faster cold start** (`2.57 ms / 1.36 MiB` vs `757.4 ms / 212.3 MiB`, `3x1` via `tiny_bench.c`), **18.0x lower peak RSS vs lowest-RAM 4t RC** (`13.4` vs `241.3 MiB`; `31.1x` vs `416.0 MiB` tuned), verified byte-for-byte identical on an unseen 4th runtime config.
2. **Apache Kafka `4.4.0` KRaft vs `kafka-blood` (14-API Wire Broker + v2 `.log` Engine):**
   - **~350x faster cold start** (`14.0` vs `4,899 ms`), **~294x smaller idle RSS** (`1.29` vs `379-395 MiB`), **180x-213x lower peak `VmHWM` under >3M-message load** (`5.38` vs `970-1,145 MiB` via 4 KiB sparse `.index`), **1.76x-1.91x faster kernel `sendfile` Fetch** (`562.6` vs `294-319 MB/s`), **1.59x faster 1t-vs-1t `.log` scan** (`156.9` vs `249.1 ms`, `3x5 vs 1x5`), and **2.60x faster `.log` compaction with full `fsync` + `sync_dir_os`** (`639.7` vs `1,663.5 ms`, `3x1 vs 1x3`).
   - Official low-latency `producer-perf` (`1.02x` vs ZGC) and `consumer-perf` (`0.97x` vs ZGC) tied; `std.sim.SimDisk` caught a real missing-`sync_dir_os` POSIX durability bug on the first 32-seed crash sweep (`9/9` release tests now pass, including a 16-seed `SimDisk` compaction crash test).
3. **Prometheus TSDB `v3.17.0` vs `tsdb-blood` (Unified 64-Stripe Head + Parallel WAL + Runtime Regex + Bit-Exact Gorilla XOR):**
   - At **500,000 active series (10M samples)** against best of Go `GOGC=50/100/200`: **3.74x faster 1-thread 6-query suite** (`156.1` vs `584.3 ms`, `3x5`), **2.58x faster unified 4-vCPU ingest** (`6.01` vs `2.33 M/s`, `3x1`; Go ran `0` GCs at `GOGC=200`), **1.71x faster 4-vCPU cold WAL replay** (`2.25` vs `3.84 s`, `3x1`), **2.39x lower query RSS** (`345.7` vs `827.2 MiB`), and **15.8x smaller binary** (`1.74` vs `27.56 MiB`).

---

## 5. Raw Receipts Index (`results/`)

- `FINAL_AUDIT_AND_RESULTS.md` (this report), `AUDIT_AND_RESULTS.md` (superseded Round-1 notes, kept for provenance), and `sysinfo.txt`.
- `final/cdc/`: `pipeline_verifier.{yaml,json}`, `verifier_{rc,blood_1t,blood_4t}.ndjson`, `verifier_parity.log`, `pipeline_batched_tuned.yaml`, `tiny_bench.c`, `cold_start_tiny_bench.{json,txt}`, `rc_1t_batched_tuned_gogc200.json`, `test_cdc_blood.log` (`9/9`), and all Redpanda Connect & `cdc-blood` JSON metrics and `cdc_tool verify` logs.
- `final/kafka/`: `test_kafka_blood.log` (`9/9` passing) & `test_kafka_blood_without_sync_dir.log` (`7/9` passed, `2` `SimDisk` failures without `sync_dir_os`), `blood_rel_compact_retain_r{1,2,3}.json` & `blood_compact_verify.json`, `blood_compact_dumplog_verify.txt`, `blood_broker_index_dumplog_verify.txt`, `blood_r2_{pc,fs}_dumplog_verify.txt`, Round-2 `kafka-blood-log-rel` + `kafka-blood-broker-rel` JSON receipts, and official CLI perf logs.
- `final/tsdb/`: `test_tsdb_blood.log` (`12/12`), `verify_gorilla_r2.log` (`202` chunks PASS), 102 JSON receipts covering Go `full_500k` (`GOGC=50/100/200`) and Round-2 `tsdb-blood` (`100k`/`250k`/`500k`, live + cold).
- Round-1 quiet upstream baseline receipts and scripts preserved at `kafka-log/`, `kafka-broker/`, `tsdb/`, and `run_suite_*.sh`.
