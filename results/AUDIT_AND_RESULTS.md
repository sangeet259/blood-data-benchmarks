# Independent Verification Audit & Quiet-Machine Benchmark Report: Blood vs Apache Kafka 4.4.0 & Prometheus TSDB v3.17.0

**Auditor:** `verifier` (independent; authored neither upstream baselines nor Blood implementations; zero edits to `baselines/`, `kafka-blood/`, or `tsdb-blood/`)
**Date:** 2026-12-25 UTC
**Verdict:** **PASS WITH EXPLICIT FAIRNESS & SCOPE CAVEATS** (100% correctness & bit-exact format parity verified on both projects; zero `unsafe`/FFI; zero precomputed shortcuts; 4 material benchmark-fairness / architectural caveats and 3 non-win/weak metrics explicitly documented below so no claim can be attacked on Hacker News.)

---

## 0. Environment, Toolchains & Binary Footprint

All measurements ran **strictly sequentially** on an otherwise idle 4-core KVM virtual machine with zero concurrent workloads and zero stray background processes (`sysinfo.txt`).

| Property | Value |
|---|---|
| CPU | Intel(R) Xeon(R) CPU @ 2.00GHz (Skylake-X, Family 6 Model 85 Stepping 3), **4 vCPUs** (cores `0-3`, 1 thread/core), 38.5 MiB L3 |
| ISA Flags | SSE4.2 (`crc32`), PCLMULQDQ, AVX2, BMI2, AVX-512F/DQ/CD/BW/VL |
| RAM / OS / Kernel | 15 GiB RAM, Ubuntu 24.04, Linux `6.18.65 #1-DevBox SMP PREEMPT_DYNAMIC x86_64` |
| Filesystem | Container `overlay` (`overlayfs` on `/home/antigravity` and `/tmp`; notable `fsync` writeback sensitivity documented in §3.1 & §3.2) |
| Blood Compiler | `blood 0.0.22 (#22a8a91f, store vintage #97d9c993)` |
| Java Runtime | OpenJDK `21.0.13.0.3` (64-Bit Server VM, mixed mode, sharing) |
| Upstream Kafka | Unmodified Apache Kafka `4.4.0` (`kafka_2.13-4.4.0`, official tarball) |
| Go Toolchain | `go1.26.10` (used to build `bench_prom_tsdb` via module toolchain; system `go` is `go1.24.3`) |
| Upstream Prometheus | Unmodified `github.com/prometheus/prometheus@v0.317.0` (Prometheus `v3.17.0`) |

### Binary Size & ISA / CRC32C Disassembly Audit

Verified directly via `stat`, `sha256sum`, and `objdump -d`:

| Artifact | Build Target / Flags | Exact Size | `%zmm` (AVX-512) | `%ymm` (AVX2) | HW `crc32` | `pclmul` |
|---|---|---:|---:|---:|---:|---:|
| `kafka-blood-broker-rel` (primary fair) | `blood build --release` (`x86-64-v3`) | **715.4 KiB** (`732,560 B`) | `0` | `1,865` | `0` | `0` |
| `kafka-blood-broker` (`-thin`) | `blood build --release --lto=thin` (`x86-64-v3`) | **719.4 KiB** (`736,656 B`) | `0` | `1,790` | `0` | `0` |
| `kafka-blood-log-rel` (primary fair) | `blood build --release` (`x86-64-v3`) | **823.4 KiB** (`843,152 B`) | `0` | `2,599` | `0` | `46` (gzip) |
| `kafka-blood-log` (`-thin`) | `blood build --release --lto=thin` (`x86-64-v3`) | **827.4 KiB** (`847,248 B`) | `0` | `2,618` | `0` | `46` (gzip) |
| Apache Kafka `4.4.0` distro (`kafka_2.13-4.4.0/`) | Prebuilt upstream JVM tarball (+ OpenJDK 21 runtime) | **136 MiB** (+ ~200+ MiB JDK) | JVM JIT | JVM JIT | SSE4.2 intrinsic | Yes |
| `tsdb-blood` (primary fair) | `blood build --release` (`x86-64-v3`) | **871.4 KiB** (`892,304 B`) | `0` | `2,580` | `0` | `0` |
| `tsdb-blood-v4` (optional AVX-512) | `BLOOD_CPU=x86-64-v4 --release --lto thin` | **871.4 KiB** (`892,304 B`) | `83` | `2,243` | `0` | `0` |
| Go `bench_prom_tsdb` (`prometheus@v0.317.0`) | `go build` (`go1.26.10`) | **27.56 MiB** (`28,902,318 B`) | `0` | Yes | **348** | **161** |

**Key ISA Finding:** Blood 0.0.22's `std.hash.crc32c` compiles to **pure software CRC-32C** (`0` hardware `crc32` instructions across all Blood binaries, vs 348 hardware `crc32` instructions in Go's `bench_prom_tsdb` and OpenJDK 21's SSE4.2 `CRC32C` intrinsic). Every CRC-32C throughput win by Blood occurs *despite* lacking hardware CRC32C, and software CRC32C directly contributes to Blood's weaker single-threaded TSDB WAL replay (`full_100k`) and narrower `batch=16` broker margin.

---

## 1. Part 1: Code, Integrity & Fairness Audit

### 1.1 `kafka-blood` vs Apache Kafka 4.4.0

**Integrity Checks (All PASS):**
- **Zero `unsafe`, zero FFI, zero inline asm:** Verified by `rg -n '\b(unsafe|extern|asm|c_abi|ffi|ptr)\b' kafka-blood/*.blood` (0 code hits; only a comment in `record_batch.blood:96`) and full manual review of all 7 `.blood` files.
- **Genuine CRC-32C on every Produce, scan, and compact batch:** `validate_and_patch_batches` (`record_batch.blood:362-384`), `scan_one_batch` (`record_batch.blood:516-552`), `recover_segment` (`segment.blood:133-190`), and `compact_log_bytes` (`log_engine.blood:428-430`) all call `parse_batch_header` + `verify_batch_crc` (`std.hash.crc32c`). In-place `baseOffset` / `partitionLeaderEpoch` patching on Produce is protocol-valid because Kafka v2 CRC-32C starts at byte 21.
- **Genuine Kafka v2 `.log` + 8-byte BE `.index`:** Verified with unmodified upstream `kafka-dump-log.sh --verify-index-only --deep-iteration` (`exit=0`, `invalid=0`, `corrupt=0`) on:
  - `kafka-blood-log-rel compact --retain-tombstones --fsync` (99,993 records),
  - `kafka-blood-log-rel compact --drop-tombstones --fsync` (95,093 records),
  - `kafka-blood-broker-rel` live-written `pagecache` segments (1,000-rec `verify` + 50,000-rec `kafka-producer-perf-test.sh`),
  - `kafka-blood-broker-rel` live-written `fsync` segments (1,000-rec `verify` + `fsync16`).
- **Release tests, `SimDisk`, & `pkg/verify`:** `blood check .` -> `ok: check`; `blood test --release .` -> **`7/7 passed`** (`test_kafka_blood.log`), covering zigzag varint sentinels, CRC corruption rejection, parallel scan & compaction, full wire round-trip (`ApiVersions`..`Fetch` sendfile), 32-seed `SimDisk` power-loss sweep, `SimFsFaults` ENOSPC/short-write rollback, and exhaustive `pkg/verify` BFS model check (`KafkaLogModel`, >100 states exhausted).
- **POSIX `sync_dir_os` bug story (verified real):** Confirmed in `kafka-blood/segment.blood:241-243` (`open_segment_pair`) and `segment.blood:275-278` (`PartitionLog.open`), where parent directory sync via `std.sys.Fs.sync_dir_os` is explicitly called after creating new `.log`/`.index` files so newly created segment directory entries survive `std.sim.SimDisk` power loss. (Note: `compact_log_file` in `log_engine.blood:624-635` fsyncs both `.log` and `.index` with `SyncMode.Stable`, matching Kafka `LogSegment.flush()`, without calling `sync_dir_os` on `out_dir`.)

**Fairness & Scope Caveats Found in Kafka Comparison (MUST Disclose):**
1. **[CRITICAL HARNESS ASYMMETRY] `KafkaLogBench.java scan` vs `kafka-blood-log scan`:**
   - Unmodified `baselines/kafka/log-engine/KafkaLogBench.java` (`runSingleScan`, lines 320-378) computes **TWO SHA-256 digests** (`allMd` over all 257 MiB + `matchMd` over ~64 MiB of matched records) AND allocates 2,000,000 heap `byte[]` copies (`bufToBytes`) **INSIDE the timed loop**.
   - `kafka-blood/main.blood` (`run_scan_cli`, lines 161-193) runs `scan_log_file` **WITHOUT SHA-256 inside the timed loop**, and only computes SHA-256 (`compute_log_sha256_bytes`) **after `elapsed_ns` stops**.
   - **Impact quantified:** Unmodified `KafkaLogBench scan` reports `1,675-1,717 ms` (`~150 MB/s`). When Blood's untimed `--sha256` pass is included in wall-clock time (`blood_rel_scan_plus_sha256_wall.json`), Blood takes **`1,757.7 ms`** (software SHA-256 adds ~1,587 ms, making Blood and Java roughly tied if SHA-256 is timed!). Conversely, when we ran an independent fair no-SHA256 Java harness (`verify-report/kafka-log/FairJavaScan.java`, calling unmodified Kafka 4.4.0 `FileRecords` + `batch.ensureValid()` + zero-copy `ByteBuffer` `acct-` prefix check), Java drops from `1,717 ms` to **`249.1 ms`** (4-core unpinned) / **`509.1 ms`** (1-core pinned). Thus the **honest apples-to-apples no-SHA256 scan speedup** is **1.43x (1t vs Java 4c) to 2.93x (1t vs Java 1c)**, and **3.71x (Blood 4t vs Java 4c)**, NOT 10x-25x!
2. **[MINOR DURABILITY DIFFERENCE] Broker `fsync` mode (`fdatasync` vs `fsync` + `.timeindex`):**
   - Bytecode inspection (`javap -c`) confirms Kafka's `FileRecords.flush()` calls `FileChannel.force(true)` (full `fsync` including metadata) plus `OffsetIndex`/`TimeIndex` flush.
   - `kafka-blood/segment.blood:417,426` calls `std.sys.Fs.sync(..., SyncMode.Ordered)` (`fdatasync`) on `.log` and (every 4 KiB) `.index`, and writes no `.timeindex`. On append, file size changes on every batch so ext4/overlayfs still flushes size metadata, making the difference modest, but it is a real parity nuance. (`kafka-blood-log compact --fsync` uses `SyncMode.Stable`, full `fsync`.)
3. **[DESIGN TRADE-OFF] Unbounded in-memory `batch_dir` in `kafka-blood-broker`:**
   - `segment.blood:28-33,406-411` pushes a 32-byte `BatchDirEntry` into an in-memory `Vec` for *every appended batch* for O(log N) zero-pread Fetch lookups. Under our 2M+ message broker suite, `kafka-blood-broker` grew from `1.31 MiB` idle RSS to `50.59 MiB` peak `VmHWM` (still 19x-22x smaller than Kafka's `970-1,145 MiB`, but unlike Kafka's sparse 4 KiB `.index`, it grows O(batches) in RAM).
4. **[ARCHITECTURAL SCOPE] Single-node broker vs full distributed KRaft JVM:**
   - `kafka-blood-broker` implements a single-node, single-threaded epoll reactor with 14 Kafka 4.x wire APIs (RF=1, in-memory `committed_offsets` map, no KRaft Raft metadata quorum, no `__consumer_offsets` replication/compaction, no ACL/SASL/TLS, no idempotent sequence deduplication, no `DelayedFetch` long-polling purgatory). Apache Kafka 4.4.0 runs its full distributed KRaft broker+controller stack configured at RF=1.
5. **[COMPACTION SCOPE]:** Apache Kafka `Cleaner` uses MD5 128-bit hashes (`SkimpyOffsetMap`), writes `.timeindex`/`.txnindex`, and atomically swaps segments in `UnifiedLog`. `kafka-blood-log compact` writes `.log` + `.index` into `out_dir` using an inline-16B-key open-addressed `KeyOffsetMap` (verified completely general for keys `>16B` via `wyhash` + `keys_tail_equal` in `log_engine.blood:275-313`, not hardcoded to 16B keys).

---

### 1.2 `tsdb-blood` vs Prometheus TSDB v3.17.0 (`v0.317.0`)

**Integrity Checks (All PASS):**
- **Zero `unsafe`, zero FFI, zero inline asm:** Verified by `rg` and full manual audit of `xor.blood`, `index.blood`, `wal.blood`, `head.blood`, `bench_cli.blood`, `main.blood`, `tsdb_tests.blood`, and `verify_model_tests.blood`.
- **Bit-exact Gorilla XOR (`EncXOR`):** Independently exported **202 chunks** (2 synthetic corner-case chunks covering all 5 asymmetric DoD buckets, negative `t0`, leading-zero clamp to 31, `sigbits==64` wrap, `±Inf`, `-0.0`, subnormal + 200 real `full_100k.bin` series = **12,136 samples**) and verified via upstream Go `bench_prom_tsdb verify-gorilla` (`chunkenc.FromData(chunkenc.EncXOR, raw)`): **`PASS: verified 202 Gorilla XOR chunks (12136 samples) bit-for-bit`**.
- **6/6 Canonical Query Golden Parity:** Automated Python check across **all 24 Blood query runs** (`full_100k` and `full_250k`, `none` and `snappy`, `cache-refs=true` and `false`, `v3` and `v4`) against `golden_100k.json` & `golden_250k.json`: **`0 mismatches`** across `matched_series`, `total_samples`, `sum`, `avg`, `min`, `max`, and `sum_rate` (tolerance `1e-9` relative).
- **Genuine WAL durability & compression parity:** `wal.blood` writes real CRC32C-framed records (`--wal-compress=none|snappy` using `pkg/snappy`) and calls `SyncMode.Stable` (`fsync`) on 128 MiB rollover (`wal.blood:469`) and `Wal.close()` (`wal.blood:525`), matching upstream `wlog.WL` semantics verified in `DATASET_SPEC.md`. Both engines stop their ingest timer before `Close()`.
- **Release tests, `@budget(max_heap_allocs: 0)`, `SimDisk`, & `pkg/verify`:** `blood check .` -> `ok: check`; `blood test --release .` -> **`10/10 passed`** (`test_tsdb_blood.log`), proving zero-alloc XOR scanning, SIMD vs scalar intersection oracle parity, `SimDisk` torn-tail / mid-write EIO / ENOSPC / Snappy crash recovery, and exhaustive `pkg/verify` BFS model checking + `verify.breaks` mutation catch.

**Fairness & Scope Caveats Found in TSDB Comparison (MUST Disclose):**
1. **[MAJOR ARCHITECTURAL DIFFERENCE ON `ingest`] Per-worker sharded `Head`s vs Single Shared Concurrent `Head`:**
   - In `tsdb-blood/bench_cli.blood:318,509-546` (`run_ingest_worker`), each of the 4 ingest workers creates its **own completely private `Head`** (`SymTable` + `Postings` + `series_table` + `HotSeries`), synchronizing across workers *only* on `Mutex<Wal>` for WAL writes, and never merges the 4 worker `Head`s into a single queryable `Head` at the end of `ingest`!
   - Upstream Go `prometheus/tsdb` appends all 4 workers concurrently into **one shared `tsdb.Head`** with stripe locks, shared postings mutexes, and read-isolation tracking.
   - Note: `replay` and `query` DO build and query a **single unified `Head`** in `tsdb-blood` (100% structurally comparable on `replay` and `query`!), and `tsdb_only_mem` after `ingest` actually pays 4x symbol-table duplication in Blood yet is still 1.7x-2.3x smaller than Go. Still, the 2.4x-4.0x `ingest` throughput advantage is **partly algorithmic (lock-free shard-per-worker Head)** rather than pure language speedup.
2. **[MATCHER SCOPE ON `q4_regex_cdc_topics`]:**
   - Go uses `labels.MatchRegexp` (`topic=~"cdc-.*"`), while `tsdb-blood` implements `Matcher.Prefix { name: "topic", prefix: "cdc-" }` (`index.blood:264-268`), not a full RE2 regex engine. Prometheus's `FastRegexMatcher` optimizes anchored prefix regexes like `cdc-.*` to prefix checks as well, so the runtime work on `q4` is closely comparable, but `tsdb-blood` does not support arbitrary regexes.
3. **[ENGINE SCOPE]:** `tsdb-blood` implements the Head block + Gorilla XOR + inverted posting index + segmented CRC32C/Snappy WAL + range aggregations. It does **not** implement on-disk immutable TSDB block compaction, m-mapped head chunks, out-of-order (OOO) ingestion, concurrent read/write isolation during live scrapes, PromQL parsing, or an HTTP server.
4. **[HARNESS WARMUP DIFFERENCE ON `query`]:** Go `bench_prom_tsdb query` runs 1 untimed warmup pass before 5 timed iterations and reports median of full-suite wall times. `tsdb-blood query` runs 5 timed iterations with no prior warmup (slightly conservative for Blood on iter 0, though median of 5 is run #3) and sums per-query medians.

---

## 2. Part 2: Quiet-Machine Serialized Benchmark Results

### 2.1 Suite A1: Direct 257 MiB (1M Records, 15,625 Batches) `.log` Engine Parity

Input: `baselines/kafka/data-full/bench-compact-0/00000000000000000000.log` (`269,553,125 B` = `257.07 MiB`, 1,000,000 records, 99,993 unique keys, 256 B values, 5% tombstones). Receipts in `verify-report/kafka-log/`.

#### A1.1 `.log` Scan (`--prefix acct-`, CRC-32C + ZigZag Varint Decode, 249,909 Matches Verified)

| Engine & Harness | Threads / Cores | SHA-256 in Timed Loop? | Median ms (min-max) | Throughput (MB/s) | Post-Scan RSS / Peak `VmHWM` | Ratio vs Fair Java 4c |
|---|---|---|---:|---:|---:|---:|
| Apache Kafka 4.4.0 `KafkaLogBench` (unmod) | 1t / `0` | **Yes (2x SHA-256 + allocs)** | `1,675.5` (`1,661.5-2,388.1`) | `153.4` | `364.5 / 364.5 MiB` | *(not comparable to no-SHA)* |
| Apache Kafka 4.4.0 `KafkaLogBench` (unmod) | 1t / `0-3` | **Yes (2x SHA-256 + allocs)** | `1,716.8` (`1,706.6-1,787.3`) | `149.7` | `710.1 / 713.4 MiB` | *(not comparable to no-SHA)* |
| **Apache Kafka 4.4.0 `FairJavaScan`** (audit) | 1t / `0` | No (zero-copy `ByteBuffer`) | `509.1` (`265.7-715.3`) | `504.9` | `358.0 / 372.3 MiB` | `0.49x` (1c GC jitter) |
| **Apache Kafka 4.4.0 `FairJavaScan`** (audit) | 1t / `0-3` | No (zero-copy `ByteBuffer`) | **`249.1`** (`245.3-249.4`) | **`1,032.1`** | `711.1 / 711.1 MiB` | `1.00x` (baseline) |
| **`kafka-blood-log-rel`** (fair `v3 --release`) | 1t / `0` | No (verified after timer) | **`173.7`** (`172.4-175.8`) | **`1,479.9`** | **`1.40 MiB`** / `258.4 MiB`* | **1.43x faster** (2.93x vs 1c) |
| **`kafka-blood-log-rel`** (fair `v3 --release`) | 4t / `0-3` | No (verified after timer) | **`67.2`** (`65.5-78.4`) | **`3,825.0`** | **`1.66 MiB`** / `258.6 MiB`* | **3.71x faster** |
| `kafka-blood-log` (`v3 --lto=thin`) | 1t / `0` | No | `174.4` (`173.7-180.8`) | `1,473.8` | `1.43 MiB` / `258.4 MiB`* | `1.43x` |
| `kafka-blood-log` (`v3 --lto=thin`) | 4t / `0-3` | No | `73.2` (`67.5-73.8`) | `3,511.8` | `1.66 MiB` / `258.5 MiB`* | `3.40x` |
| `kafka-blood-log-rel` **end-to-end WITH `--sha256`** | 1t / `0` | **Yes (1x SW SHA-256 wall)** | **`1,757.7`** (`1,757.1-1,760.9`) | `146.3` | `1.4 MiB` / `258.4 MiB`* | **~0.95x vs unmod Java** (tied!) |

*\*Blood's `258.4 MiB` `VmHWM` during `scan` is the read-only `mmap` of the `257.1 MiB` input file (shared OS page cache); private RSS after `munmap` is `1.40-1.66 MiB` vs Java's `358-711 MiB` private JVM footprint. Exact SHA-256 `4a7c3be258e0632b3680dafca7414b422b1b7334df3b3277c7c8ee97cd793b39` and `matched=249,909` verified on every run.*

#### A1.2 `.log` Compaction (257 MiB -> 27 MiB, Full `fsync` Enabled on Both)

| Engine & Mode | Surviving Records (Live + Tomb) | Bit-Exact SHA-256 + `kafka-dump-log` | Median ms (min-max) | Input MB/s | RSS / Peak `VmHWM` | Speedup vs Kafka `Cleaner` |
|---|---:|---|---:|---:|---:|---:|
| Apache Kafka 4.4.0 `Cleaner` (retain tomb, `fsync`) | `99,993` (`95,093 + 4,900`) | PASS (`efc44f45...`, 0 errors) | `1,663.5` (`1,578.2-2,026.4`) | `154.5` | `874.5 / 874.5 MiB` | `1.00x` |
| **`kafka-blood-log-rel` (`--retain-tombstones --fsync`)** | `99,993` (`95,093 + 4,900`) | PASS (`efc44f45...`, 0 errors) | **`711.2`** (`676.9-729.4`) | **`361.4`** | `17.1 MiB` / `299.9 MiB`* | **2.34x faster** |
| **`kafka-blood-log-rel` (`--drop-tombstones --fsync`)** | `95,093` (`95,093 + 0`) | PASS (`03143f8e...`, 0 errors) | **`684.6`** (`671.2-743.0`) | **`375.5`** | `17.1 MiB` / `299.8 MiB`* | **2.43x faster** |

*\*`299.9 MiB` `VmHWM` = `257.1 MiB` file-backed `mmap` + ~`43 MiB` private heap (key map + 27 MiB compacted output buffer), vs Java's `874.5 MiB` private RSS/HWM (~20x lower private RAM). Note: a later back-to-back `--lto=thin` compact burst (`blood_thin_compact_retain_run2/3`) hit `3,886 ms` and `17,442 ms` after 10 consecutive unthrottled 27 MiB `fsync`s triggered container `overlayfs` host writeback throttling (run 1 was `684.2 ms`, matching `-rel`).*

---

### 2.2 Suite A2: Live Broker Wire-Protocol Parity (`taskset -c 0-1` Broker, `taskset -c 2-3` Client)

All brokers tested with `1024 MiB` JVM heap on Kafka 4.4.0 KRaft RF=1 and fair `x86-64-v3` `--release` (`kafka-blood-broker-rel`) on Blood. Every broker passed `kafka_wire_bench verify` (1,000 records, exact offsets + SHA-256 `5496d34a...`). Receipts in `verify-report/kafka-broker/`.

#### A2.1 Cold Start & Memory Footprint

| Broker & Config | Cold Start ms | Idle `VmRSS` | Peak `VmHWM` (Workload) | Binary / Distro Size |
|---|---:|---:|---:|---:|
| Apache Kafka 4.4.0 (`pagecache + g1gc`, 1 GiB heap) | `4,898.9 ms` | `378.7 MiB` | `969.8 MiB` | `136 MiB` + JDK 21 |
| Apache Kafka 4.4.0 (`pagecache + zgc`, 1 GiB heap) | `4,913.8 ms` | `394.6 MiB` | `1,145.0 MiB` | `136 MiB` + JDK 21 |
| **`kafka-blood-broker-rel` (`pagecache`, `x86-64-v3`)** | **`13.9 ms`** (`12.6-14.5`) | **`1.31 MiB`** | **`50.6 MiB`**\* | **`715.4 KiB`** |
| Apache Kafka 4.4.0 (`fsync + g1gc`, 1 GiB heap) | `4,271.7 ms` | `378.3 MiB` | `404.8 MiB` | `136 MiB` + JDK 21 |
| **`kafka-blood-broker-rel` (`fsync`, `x86-64-v3`)** | **`12.1 ms`** (`12.0-20.0`) | **`1.30 MiB`** | **`1.56 MiB`** | **`715.4 KiB`** |

*\*Blood's `50.6 MiB` peak HWM after >2M messages is dominated by its unbounded `Vec<BatchDirEntry>` (§1.1 #3), yet remains **19.2x-22.6x lower** than Kafka. Idle RSS is **289x-301x lower**; cold start is **~350x faster**.*

#### A2.2 Coordinated-Omission-Free Open-Loop & Saturated Wire Produce + Fetch (`pagecache`, 512 B, `acks=1`, 4 conns, 4 partitions)

| Workload (`kafka_wire_bench`) | Broker | Throughput | p50 | p95 | p99 | p99.9 | Max | Peak HWM |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **Open-Loop `5,000 msg/s`** (`b=1`, 10s) | Kafka `g1gc` | `4,999.6 msg/s` | `2,988 us` | `363,057 us` | `479,774 us` | `510,427 us` | `515.3 ms` | `956.8 MiB` |
| | Kafka `zgc` | `4,999.6 msg/s` | `748 us` | `1,602 us` | `3,014 us` | `4,878 us` | `6.84 ms` | `998.6 MiB` |
| | **`kafka-blood-broker-rel`** | **`5,000.4 msg/s`** | **`665 us`**\* | **`1,234 us`** | **`1,369 us`** | **`2,888 us`** | **`4.96 ms`** | **`15.2 MiB`** |
| **Open-Loop `15,000 msg/s`** (`b=1`, 10s) | Kafka `g1gc` | `13,039 msg/s` (SATURATED!) | `600.7 ms` | `1,311.3 ms` | `1,494.1 ms` | `1,522.9 ms` | `1,525.6 ms` | `957.9 MiB` |
| | Kafka `zgc` | `13,227 msg/s` (SATURATED!) | `538.5 ms` | `1,277.3 ms` | `1,401.6 ms` | `1,453.1 ms` | `1,459.5 ms` | `1,089.2 MiB` |
| | **`kafka-blood-broker-rel`** | **`14,999.6 msg/s`** | **`575 us`**\* | **`1,234 us`** | **`1,393 us`** | **`2,779 us`** | **`4.08 ms`** | **`30.7 MiB`** |
| **Saturated `b=1`** (`rate=0`, 10s) | Kafka `g1gc` | `14,288 msg/s` (`7.09 MB/s`) | `254 us` | `460 us` | `682 us` | `2,678 us` | `12.77 ms` | `961.1 MiB` |
| | Kafka `zgc` | `14,474 msg/s` (`7.18 MB/s`) | `251 us` | `451 us` | `682 us` | `3,204 us` | `8.17 ms` | `1,127.1 MiB` |
| | **`kafka-blood-broker-rel`** | **`37,514 msg/s`** (`18.60 MB/s`, **2.6x**) | **`90.1 us`** | **`215 us`** | **`315 us`** | **`1,005 us`** | `134.97 ms`† | **`50.4 MiB`** |
| **Saturated `b=16`** (`rate=0`, 10s) | Kafka `g1gc` | `120,320 msg/s` (`59.67 MB/s`) | `450 us` | `917 us` | `1,957 us` | `5,158 us` | `12.29 ms` | `962.2 MiB` |
| | Kafka `zgc` | `111,370 msg/s` (`55.23 MB/s`) | `474 us` | `1,043 us` | `2,476 us` | `5,569 us` | `15.41 ms` | `1,139.6 MiB` |
| | **`kafka-blood-broker-rel`** | **`141,518 msg/s`** (`70.18 MB/s`, **1.18x**) | **`366 us`** | **`745 us`** | **`944 us`** | **`1,983 us`** | **`7.23 ms`** | **`50.4 MiB`** |
| **Sequential Fetch** (`sat16` p0, 1 MiB) | Kafka `g1gc` | `627.8k msg/s` (`319.0 MB/s`) | `1,300 us` | - | `4,901 us` | `7,438 us` | - | - |
| | Kafka `zgc` | `578.2k msg/s` (`293.8 MB/s`) | `1,448 us` | - | `6,069 us` | `9,186 us` | - | - |
| | **`kafka-blood-broker-rel`** | **`1,144.5k msg/s`** (`581.6 MB/s`, **1.82x**) | **`408 us`** | - | **`1,050 us`** | **`1,123 us`** | - | - |

*\*Open-loop `p50` floor (~575-665 us) is dominated by Go client `time.Sleep` scheduling slack in `wire-client/main.go:924`. †Single `max_us=134.97 ms` outlier on Blood `sat_b1` (Linux overlayfs writeback / `Vec` reallocation stall), while p99.9 stayed at `1.01 ms`.*

#### A2.3 Unmodified Official Apache Kafka 4.4.0 CLI Perf Tools (`pagecache`)

| Official CLI Workload | Broker | Throughput | Latency / Fetch Time |
|---|---|---:|---|
| `kafka-producer-perf-test.sh` Low-Lat (`linger=0`, `batch=16KiB`, 50k x 512B, `acks=1`) | Kafka `g1gc` | `22,655 msg/s` (`11.06 MB/s`) | `p50=594 ms`, `p99=704 ms`, `p99.9=707 ms` |
| | Kafka `zgc` | `27,100 msg/s` (`13.23 MB/s`) | `p50=480 ms`, `p99=581 ms`, `p99.9=585 ms` |
| | **`kafka-blood-broker-rel`** | **`31,309 msg/s`** (`15.29 MB/s`, **1.16x-1.38x**) | **`p50=302 ms`, `p99=324 ms`, `p99.9=327 ms`** |
| `kafka-producer-perf-test.sh` Batched (`linger=5`, `batch=64KiB`, 200k x 512B, `acks=1`) | Kafka `g1gc` | `67,408 msg/s` (`32.91 MB/s`) | `p50=40 ms`, `p99=366 ms`, `p99.9=370 ms` |
| | Kafka `zgc` | `64,579 msg/s` (`31.53 MB/s`) | `p50=92 ms`, `p99=365 ms`, `p99.9=371 ms` |
| | **`kafka-blood-broker-rel`** | **`75,415 msg/s`** (`36.82 MB/s`, **1.12x-1.17x**) | **`p50=6 ms`, `p99=75 ms` (4.9x lower), `p99.9=78 ms`** |
| `kafka-consumer-perf-test.sh` (200k msgs = 97.66 MiB) | Kafka `g1gc` | `fetch=116.67 MB/s` (`238.9k msg/s`) | `rebalance=5,310 ms`, `fetch.time=837 ms` |
| | Kafka `zgc` | `fetch=133.59 MB/s` (`273.6k msg/s`) | `rebalance=13,790 ms`, `fetch.time=731 ms` |
| | **`kafka-blood-broker-rel`** | **`fetch=134.14 MB/s`** (`274.7k msg/s`, **~1.0x tied w/ ZGC**) | **`rebalance=567 ms`, `fetch.time=728 ms`** |

*(On `kafka-consumer-perf-test.sh`, the Java consumer JVM on cores 2-3 saturates at ~134 MB/s, so pure `fetch.MB.sec` ties Kafka ZGC while `rebalance.time.ms` is 9x-24x faster because `kafka-blood-broker` uses an in-memory coordinator without `__consumer_offsets` initialization.)*

#### A2.4 Clean Strict `fsync` Head-to-Head (`sync && sleep 3` before each broker, 1 conn, 1 partition, 8s)

| Workload | Broker | Throughput | p50 | p95 | p99 | p99.9 | Peak HWM |
|---|---|---:|---:|---:|---:|---:|---:|
| `fsync`, `b=1`, 512 B | Kafka `fsync + g1gc` | `145.8 msg/s` | `6.02 ms` | `10.03 ms` | `16.26 ms` | `54.00 ms` | `403.5 MiB` |
| | **`kafka-blood-broker-rel` (`--fsync`)** | **`207.5 msg/s` (1.42x)** | **`4.06 ms`** | **`8.02 ms`** | **`15.19 ms`** | **`32.69 ms`** | **`1.4 MiB`** |
| `fsync`, `b=16`, 512 B | Kafka `fsync + g1gc` | `2,140.0 msg/s` (`133.8 batch/s`) | `6.95 ms` | `9.34 ms` | `14.12 ms` | `65.50 ms` | `404.8 MiB` |
| | **`kafka-blood-broker-rel` (`--fsync`)** | **`2,606.0 msg/s` (1.22x)** | **`5.67 ms`** | **`8.21 ms`** | `15.89 ms` | **`36.81 ms`** | **`1.6 MiB`** |

*(Note: When `blood_rel_fsync` was previously run immediately after `blood_rel_pagecache` without `sync`, dirty container `overlayfs` writeback caused a 6.1s stall during `b=16`. Calling `sync && sleep 3` before both brokers eliminated cross-test contamination cleanly. Recall §1.1 #2: Blood uses `fdatasync` while Kafka uses `FileChannel.force(true)` `fsync` + `.timeindex` flush.)*

---

### 2.3 Suite B: Prometheus TSDB v3.17.0 (`v0.317.0`) vs `tsdb-blood`

All runs pinned to `taskset -c 0-3` (4 ingest workers; 1 query thread x 5 iters; separate-process WAL cold replay), **3 full trials per configuration** (reporting **median (min-max)**). Receipts: 162 JSON files under `verify-report/tsdb/`.

#### B.1 Dataset `full_100k.bin` (100,000 series x 60 scrapes = 6,000,000 samples, batch 10,000)

| Engine / Config | Ingest M samp/s (min-max) | Commit p50 / p99 / p99.9 | `tsdb_only` RSS (Go Heap) | WAL Size | Cold Replay ms (min-max) | Replay RSS / HWM | 6-Query Suite ms (min-max) | Query RSS / HWM |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Go `GOGC=50` (`none`, `ref=T`) | `5.56` (`5.23-5.87`) | `555 / 4,927 / 12,423 us` | `165.7 MiB` (`129.9`) | `80.4 MiB` | `1,063.2` (`1,045-1,115`) | `222.1 / 222.1 MiB` | `198.90` (`194.2-199.4`) | `269.0 / 269.0 MiB` |
| Go `GOGC=100` (`none`, `ref=T`) | `5.91` (`5.77-5.96`) | `538 / 5,386 / 12,578 us` | `165.1 MiB` (`129.9`) | `80.4 MiB` | **`1,047.9`** (`1,018-1,104`) | `238.6 / 238.6 MiB` | `200.15` (`197.4-206.2`) | `290.9 / 290.9 MiB` |
| Go `GOGC=200` (`none`, `ref=T`) | `5.64` (`5.24-5.89`) | `564 / 5,622 / 10,292 us` | `165.3 MiB` (`129.9`) | `80.4 MiB` | `1,056.2` (`1,033-1,078`) | `254.7 / 254.7 MiB` | `198.89` (`197.2-208.5`) | `292.0 / 292.0 MiB` |
| Go `GOGC=100` (`snappy`, `ref=T`) | `5.10` (`4.93-5.10`) | `771 / 5,284 / 13,776 us` | `165.0 MiB` | `54.6 MiB` | `1,097.2` (`1,087-1,128`) | `237.6 / 237.6 MiB` | `200.73` (`200.6-205.7`) | `296.5 / 296.5 MiB` |
| Go `GOGC=100` (`none`, `ref=F`) | `2.66` (`2.65-2.69`) | `569 / 4,963 / 11,523 us` | `168.4 MiB` | `80.5 MiB` | `1,124.5` (`1,107-1,227`) | `240.8 / 240.8 MiB` | `205.89` (`202.7-208.9`) | `296.9 / 296.9 MiB` |
| **`tsdb-blood` `v3` (`none`, `ref=T`)** | **`14.43`** (`13.78-14.50`, **2.44x**\* ) | **`400 / 1,593 / 2,014 us`** | **`97.2 MiB`** (**1.70x**) | `75.4 MiB` | `1,312.2` (`1,184-1,349`, **0.80x LOSS**) | **`98.7 / 99.4 MiB`** (**2.4x**) | **`46.35`** (`44.4-47.1`, **4.32x**) | **`96.4 / 96.4 MiB`** (**3.02x**) |
| **`tsdb-blood` `v3` (`snappy`, `ref=T`)** | **`13.50`** (`10.59-13.73`, **2.65x**\*) | **`443 / 1,613 / 2,876 us`** | **`97.2 MiB`** | **`44.4 MiB`** | `1,409.5` (`1,305-1,410`, **0.78x LOSS**) | **`95.4 / 96.7 MiB`** | **`46.15`** (`45.8-46.5`, **4.35x**) | **`96.1 / 96.1 MiB`** |
| **`tsdb-blood` `v3` (`none`, `ref=F`)** | **`3.99`** (`3.99-4.48`, **1.50x**\*) | **`489 / 1,628 / 2,718 us`** | **`97.2 MiB`** | `75.4 MiB` | `1,339.6` (`1,208-1,380`, **0.84x LOSS**) | **`97.4 / 98.7 MiB`** | **`43.84`** (`43.7-47.9`, **4.70x**) | **`95.5 / 95.5 MiB`** |
| *`tsdb-blood-v4` (`x86-64-v4 --lto thin`)* | *`14.79` (`13.91-15.31`)* | *`359 / 1,248 / 2,204 us`* | *`97.2 MiB`* | *`75.4 MiB`* | *`1,170.9` (`1,109-1,203`, 0.90x)* | *`98.9 / 99.7 MiB`* | *`40.46` (`39.6-41.8`, 4.95x)* | *`96.6 / 96.6 MiB`* |

#### B.2 Dataset `full_250k.bin` (250,000 series x 24 scrapes = 6,000,000 samples, batch 10,000)

| Engine / Config | Ingest M samp/s (min-max) | Commit p50 / p99 / p99.9 | `tsdb_only` RSS (Go Heap) | WAL Size | Cold Replay ms (min-max) | Replay RSS / HWM | 6-Query Suite ms (min-max) | Query RSS / HWM |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| Go `GOGC=50` (`none`, `ref=T`) | `3.07` (`2.91-3.16`) | `490 / 7,443 / 13,697 us` | `258.3 MiB` (`219.2`) | `104.8 MiB` | `2,092.9` (`1,981-2,104`) | `316.7 / 316.7 MiB` | `322.70` (`320.0-326.1`) | `412.5 / 412.5 MiB` |
| Go `GOGC=100` (`none`, `ref=T`) | `3.26` (`3.11-3.35`) | `482 / 5,849 / 8,817 us` | `257.7 MiB` (`219.2`) | `104.8 MiB` | `2,035.9` (`1,955-2,086`) | `317.6 / 317.6 MiB` | `317.74` (`312.9-326.9`) | `483.3 / 483.3 MiB` |
| Go `GOGC=200` (`none`, `ref=T`) | `3.14` (`2.84-3.21`) | `484 / 6,040 / 10,322 us` | `257.9 MiB` (`219.2`) | `104.8 MiB` | `1,848.3` (`1,837-1,955`) | `341.6 / 341.6 MiB` | `323.99` (`319.1-331.8`) | `496.4 / 496.4 MiB` |
| Go `GOGC=100` (`snappy`, `ref=T`) | `2.91` (`2.88-3.12`) | `616 / 6,423 / 11,401 us` | `257.8 MiB` | `56.8 MiB` | `2,086.8` (`2,057-2,174`) | `314.3 / 314.3 MiB` | `329.85` (`322.1-329.9`) | `478.7 / 478.7 MiB` |
| Go `GOGC=100` (`none`, `ref=F`) | `1.65` (`1.60-1.89`) | `506 / 6,844 / 10,777 us` | `257.8 MiB` | `104.8 MiB` | `2,243.5` (`2,087-2,273`) | `307.5 / 307.5 MiB` | `322.31` (`318.1-335.0`) | `485.9 / 485.9 MiB` |
| **`tsdb-blood` `v3` (`none`, `ref=T`)** | **`13.07`** (`12.66-14.62`, **4.01x**\*) | **`365 / 1,375 / 5,034 us`** | **`112.6 MiB`** (**2.29x**) | `101.6 MiB` | **`1,192.1`** (`1,168-1,219`, **1.71x**) | **`110.4 / 111.6 MiB`** (**2.88x**) | **`59.65`** (`58.8-60.6`, **5.33x**) | **`112.1 / 112.1 MiB`** (**4.31x**) |
| **`tsdb-blood` `v3` (`snappy`, `ref=T`)** | **`13.69`** (`12.85-13.72`, **4.70x**\*) | **`407 / 1,768 / 2,501 us`** | **`112.7 MiB`** | **`46.7 MiB`** | **`1,259.5`** (`1,250-1,317`, **1.66x**) | **`108.4 / 110.6 MiB`** | **`60.46`** (`59.3-61.0`, **5.46x**) | **`112.5 / 112.5 MiB`** |
| **`tsdb-blood` `v3` (`none`, `ref=F`)** | **`4.32`** (`4.30-4.33`, **2.62x**\*) | **`364 / 1,247 / 2,184 us`** | **`112.6 MiB`** | `101.6 MiB` | **`1,159.2`** (`1,129-1,194`, **1.94x**) | **`110.5 / 111.9 MiB`** | **`60.23`** (`58.9-62.6`, **5.35x**) | **`112.1 / 112.1 MiB`** |
| *`tsdb-blood-v4` (`x86-64-v4 --lto thin`)* | *`13.20` (`11.89-14.49`)* | *`366 / 1,725 / 2,886 us`* | *`112.6 MiB`* | *`101.6 MiB`* | *`1,310.4` (`1,303-1,482`)* | *`110.4 / 111.9 MiB`* | *`68.90` (`65.3-70.1`, 4.61x)*† | *`112.1 / 112.1 MiB`* |

*\*Ingest uses per-worker sharded `Head`s in `tsdb-blood` vs a single shared concurrent `Head` in Go (§1.2 #1). †`tsdb-blood-v4` (`x86-64-v4 --lto thin`) regressed 15% vs fair `x86-64-v3` on `full_250k` query (`68.90 ms` vs `59.65 ms`), likely due to Skylake-X AVX-512 clock licensing / code layout.*

#### B.3 Per-Query Latency Breakdown (Median of 3 Trials, `wal=none`, `ref=true`, 1 Thread)

| Dataset | Engine | `q1` (1 ser) | `q2` (prod err) | `q3` (msgs rate) | `q4` (cdc-* neq) | `q5` (cluster) | `q6` (half win) | **Suite Total** |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| **`full_100k`** | Go `GOGC=100` | `0.059 ms` | `30.73 ms` | `64.35 ms` | `49.03 ms` | `37.25 ms` | `18.40 ms` | **`200.15 ms`** |
| | **`tsdb-blood` `v3`** | **`0.006 ms`** (**9.8x**) | **`6.98 ms`** (**4.4x**) | **`15.25 ms`** (**4.2x**) | **`12.62 ms`** (**3.9x**) | **`8.25 ms`** (**4.5x**) | **`3.03 ms`** (**6.1x**) | **`46.35 ms`** (**4.32x**) |
| | *`tsdb-blood-v4`* | *`0.004 ms`* | *`5.64 ms`* | *`13.72 ms`* | *`11.91 ms`* | *`6.71 ms`* | *`2.80 ms`* | *`40.46 ms` (4.95x)* |
| **`full_250k`** | Go `GOGC=100` | `0.058 ms` | `49.37 ms` | `100.18 ms` | `80.67 ms` | `55.49 ms` | `31.29 ms` | **`317.74 ms`** |
| | **`tsdb-blood` `v3`** | **`0.004 ms`** (**14.5x**) | **`9.46 ms`** (**5.2x**) | **`16.83 ms`** (**6.0x**) | **`19.68 ms`** (**4.1x**) | **`9.71 ms`** (**5.7x**) | **`4.74 ms`** (**6.6x**) | **`59.65 ms`** (**5.33x**) |

---

## 3. Part 3: Brutally Honest Verdict, Non-Wins & Optimization Opportunities

### What Is Unquestionably Real & Starkly Compelling
1. **Prometheus TSDB Single-Threaded Query Engine (`tsdb-blood` `v3`):** **4.32x faster on `full_100k` (`46.4 ms` vs `200.2 ms`) and 5.33x faster on `full_250k` (`59.7 ms` vs `317.7 ms`)**, using **3.0x-4.3x less RAM** (`96-112 MiB` vs `291-496 MiB` across all `GOGC=50/100/200`), with **100% bit-exact Gorilla XOR** (`verify-gorilla` 202 chunks PASS) and **0/24 golden query mismatches** on a single unified `Head`. That is a clean, unassailable, architectural + language win (64B cache-line `HotSeries` + `@derive(std.SoA)` + register-resident bit-reservoir decoder + zero GC + inline singleton postings + AVX2 posting intersection).
2. **Kafka Live Broker Cold Start, Idle Footprint, Open-Loop Tail Latency & Kernel `sendfile` Fetch (`kafka-blood-broker-rel`):** **~350x faster cold start** (`13.9 ms` vs `4.9 s`), **~290x smaller idle RSS** (`1.31 MiB` vs `379-395 MiB`), **2.6x higher saturated `b=1` throughput on a single core** (`37.5k` vs `14.5k msg/s`), **1.82x-1.98x faster Fetch (`581.6 MB/s` vs `294-319 MB/s`)**, and **15,000 msg/s open-loop sustained at `p99=1.39 ms` / `p99.9=2.78 ms`** where both G1GC and ZGC Kafka 4.4.0 collapse past saturation (`p99=1,402-1,494 ms`).
3. **Kafka `.log` Compaction with Full `fsync` (`kafka-blood-log-rel`):** **2.34x faster** (`711 ms` vs `1,664 ms`, `361 MB/s` vs `155 MB/s`) with **~20x smaller private heap** and bit-exact SHA-256 + `kafka-dump-log.sh` zero-error parity.
4. **Blood-Native Verification Story:** Zero `unsafe`, zero FFI, `@budget(max_heap_allocs: 0)` compile-time allocation proof, `pkg/verify` exhaustive state-space proofs + mutant catch, and `std.sim.SimDisk` actually catching a real POSIX missing-`sync_dir_os` durability bug in `kafka-blood/segment.blood`.

### Where Blood Did NOT Produce a Stark Win (or Where Fairness Caveats Apply)
1. **LOSS: `tsdb-blood` `full_100k` Cold WAL Replay (`1,312 ms` vs Go `1,048 ms`, 1.25x SLOWER; Snappy `1,410 ms` vs `1,097 ms`, 1.28x SLOWER):**
   - *Root cause:* `tsdb-blood` runs WAL replay on **1 thread** with **software CRC32C**, while Prometheus `Head.loadWAL` replays across **4 worker goroutines** with **SSE4.2 hardware `CRC32Q`**. (Blood still wins memory by `2.4x` and wins `full_250k` replay by `1.71x` due to Go's 250k-series allocation pressure.)
   - *Fix:* Parallelize `replay_samples_payload_direct` across sharded workers (matching Prometheus `loadWAL`), and add SSE4.2 `crc32q` / PCLMULQDQ intrinsics in Blood `std.hash.crc32c`.
2. **MODEST MARGIN / TIE: `kafka-blood-log scan` Fairness Correction & SHA-256:**
   - Unmodified `KafkaLogBench scan` (`1,717 ms`) included **2x SHA-256** inside the timed loop while Blood omitted SHA-256 from its timer. Against our fair no-SHA256 Java harness (`FairJavaScan`, `249.1 ms`), Blood 1t is **`1.43x` faster** (`173.7 ms`, still impressive given software CRC32C!) and Blood 4t is **`3.71x` faster** (`67.2 ms`). If SHA-256 *is* timed, Blood's software SHA-256 (`1,758 ms` total wall) **ties/slightly trails** OpenJDK's SHA-256 intrinsic (`1,675 ms`).
3. **NARROWING MARGIN: Batched Broker Throughput (`sat_b16` `1.18x`, `kafka-producer-perf-test` batched `1.12x-1.17x`, `kafka-consumer-perf-test` `1.00x`):**
   - At larger payloads (`b=16`, `batch.size=65536`), `kafka-blood-broker`'s **single-threaded reactor + software CRC32C** runs on 1 core while Kafka 4.4.0 spreads network + IO threads + hardware CRC32C across both cores `0-1`. On `kafka-consumer-perf-test.sh`, the Java client itself bottlenecks at ~`134 MB/s` (tying Kafka ZGC).
   - *Fix:* Thread-per-core partition sharding (or 2 reactor workers across `0-1`) + hardware CRC32C, AND replace unbounded in-memory `Vec<BatchDirEntry>` with Kafka-style sparse 4 KiB `.index` lookup so long-running broker RSS stays `<5 MiB` instead of growing to `50.6 MiB`.
4. **CAVEAT: `tsdb-blood` `ingest` 2.4x-4.0x Speedup Uses 4 Unmerged Worker `Head` Shards:**
   - Because `bench_cli.blood` gives each ingest worker a private `Head` (sharing only `Mutex<Wal>`) instead of a single concurrent `Head`, the `ingest` numbers should be presented with an explicit footnote explaining sharded-Head vs Prometheus's shared stripe-locked `Head` (or refactored to support unified queryable sharded-Head queries via scatter-gather).
5. **CAVEAT: Strict `fsync` Broker Margin (`1.22x-1.42x`) Is Disk-Bound + `fdatasync` vs `fsync`:**
   - Both brokers spend >95% of time waiting on `overlayfs` disk sync (~4-7 ms/batch); Blood's advantage is real on p50/p99.9 (`4.06 ms` vs `6.02 ms` on `b=1`) and RAM (`1.5 MiB` vs `405 MiB`), with the caveat that Blood calls `fdatasync` (`SyncMode.Ordered`) and omits `.timeindex`.

---

## 4. Raw Receipts Directory Index (`/home/antigravity/blood-bench/verify-report/`)

- `sysinfo.txt`: Hardware (`lscpu`), kernel, RAM, `df -Th`, exact tool versions.
- `test_kafka_blood.log`, `test_tsdb_blood.log`: `blood check .` + `blood test --release .` outputs (`7/7` and `10/10`).
- `verify_gorilla.log`, `gxor_full_100k.bin`: Bit-exact Gorilla XOR verification (`202 chunks, 12,136 samples PASS`).
- `kafka-log/`: `FairJavaScan.java`, all Suite A1 JSON receipts, `verify-compacted` JSONs, and `kafka-dump-log.sh` logs.
- `kafka-broker/`: All Suite A2 startup/shutdown, `verify`, `ol_5k`, `ol_15k`, `sat_b1`, `sat_b16`, `fetch_sat16`, clean `fsync` (`b1`/`b16`), official `kafka-producer-perf-test.sh`/`kafka-consumer-perf-test.sh` logs, and `kafka-dump-log.sh` logs on live broker `.log`/`.index` files.
- `tsdb/`: All 162 Suite B JSON receipts (3 trials x 9 configs x 2 datasets x `{ingest, replay, query}`).
- Runner scripts: `run_suite_a1_log.sh`, `run_suite_a2_broker.sh`, `run_suite_a2_fix.sh`, `run_suite_b_tsdb.sh`.
