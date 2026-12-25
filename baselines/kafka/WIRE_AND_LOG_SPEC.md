# Apache Kafka `4.4.0` Baseline Harnesses & Protocol/Log Oracle Spec

This directory contains the unmodified upstream **Apache Kafka `4.4.0`** (KRaft single-node, OpenJDK 21) baseline setup plus two reproducible benchmark & verification harnesses.

## 1. Exact Kafka `4.4.0` Wire Protocol Contract (For Blood Broker Rewrite)

Verified directly against `org.apache.kafka.common.protocol.ApiKeys` inside `kafka-clients-4.4.0.jar`.

To interoperate with BOTH our lightweight Go open-loop benchmark client (`bin/kafka_wire_bench`) AND unmodified upstream `kafka-producer-perf-test.sh` / `kafka-consumer-perf-test.sh` / `kafka-topics.sh` / `kcat`, implement these 6 RPCs:

| API Name | API Key | Recommended Versions | Header Versions (`reqH / resH`) | Notes |
|---|---:|---|---|---|
| `ApiVersions` | `18` | `v0..v3` | `v0-v2: reqH=1, resH=0`; `v3: reqH=2, resH=0` | `kafka-clients-4.4.0` sends `ApiVersions v3/v4` first (flexible request header v2, **non-flexible response header v0**!); if broker returns `ApiVersions` advertising its supported `[min, max]` ranges, `kafka-clients-4.4.0` negotiates down to the highest mutually supported version automatically. |
| `Metadata` | `3` | `v4..v8` (+ `v9` if needed) | `v0-v8: reqH=1, resH=0`; `v9+: reqH=2, resH=1` | Returns single broker `{node_id: 1, host: "127.0.0.1", port: <port>}`, cluster_id, controller_id=1, and topic/partition leader metadata (`auto.create.topics.enable=true`). |
| `CreateTopics` | `19` | `v2..v4` (+ `v5`) | `v2-v4: reqH=1, resH=0`; `v5+: reqH=2, resH=1` | Used by `kafka-topics.sh` and `kafka_wire_bench`. |
| `Produce` | `0` | `v3..v8` (+ `v9`) | `v3-v8: reqH=1, resH=0`; `v9+: reqH=2, resH=1` | Receives raw Kafka v2 `RecordBatch` bytes, validates `magic == 2` and Castagnoli CRC-32C (`std.hash.crc32c`), stamps monotonic `baseOffset`, appends to `.log` + sparse `.index`, honors `acks=0` / `acks=1` / `acks=-1` (RF=1) and `pagecache` vs `fsync` mode. |
| `Fetch` | `1` | `v4..v11` (+ `v12`) | `v4-v11: reqH=1, resH=0`; `v12+: reqH=2, resH=1` | Binary-searches `.index`, serves `.log` slice up to `max_bytes` starting at `fetch_offset` (or empty if at LEO). |
| `ListOffsets` | `2` | `v1..v5` (+ `v6`) | `v1-v5: reqH=1, resH=0`; `v6+: reqH=2, resH=1` | Returns `earliest` (`timestamp == -2`, offset `0`) and `latest` (`timestamp == -1`, `LEO`). |
| `InitProducerId` | `22` | `v0..v1` (+ `v2..v4`) | `v0-v1: reqH=1, resH=0`; `v2+: reqH=2, resH=1` | Required by default idempotent `kafka-producer-perf-test.sh` (returns monotonic `producer_id`, `producer_epoch=0`, `error_code=0`). |

> Tip for `kafka-consumer-perf-test.sh` (without implementing full ConsumerGroup coordinator): `kafka-consumer-perf-test.sh` supports `--topic` (uses group coordinator) OR use `kafka_wire_bench bench-fetch` + `kcat -C -b 127.0.0.1:<port> -t <topic> -p 0 -o beginning -e` (which uses direct `ListOffsets` + `Fetch` with zero group coordinator required!).

## 2. Kafka v2 `RecordBatch` & On-Disk `.log`/`.index` Format

Exact binary layout (big-endian integers, signed zigzag varints for records):

```text
RecordBatch v2 Header (61 bytes):
  [0..8]   baseOffset           : i64 (broker stamps monotonic partition offset)
  [8..12]  batchLength          : i32 (bytes remaining after byte 12; >= 49)
  [12..16] partitionLeaderEpoch : i32 (0)
  [16]     magic                : i8  (2)
  [17..21] crc                  : u32 (Castagnoli CRC-32C of bytes [21 .. 12+batchLength])
  [21..23] attributes           : i16 (bits 0..2: compression 0=none,1=gzip,2=snappy,3=lz4,4=zstd)
  [23..27] lastOffsetDelta      : i32 (recordsCount - 1)
  [27..35] baseTimestamp        : i64 (ms)
  [35..43] maxTimestamp         : i64 (ms)
  [43..51] producerId           : i64 (-1)
  [51..53] producerEpoch        : i16 (-1)
  [53..57] baseSequence         : i32 (-1)
  [57..61] recordsCount         : i32
  [61..]   records (recordsCount x v2 Record):
             length         : svarint (byte length after this field)
             attributes     : i8 (0)
             timestampDelta : svarint
             offsetDelta    : svarint
             keyLength      : svarint (-1 for null) + [key bytes]
             valueLength    : svarint (-1 for null) + [value bytes]
             headersCount   : svarint (0+) + headers
```

On-disk files in partition dir `<topic>-<partition>/`:
- `00000000000000000000.log`: concatenated raw Kafka v2 `RecordBatch` frames.
- `00000000000000000000.index`: 8-byte big-endian sparse entries `{relative_offset: u32, file_position: u32}` (1 entry every `index.interval.bytes`, default 4096 bytes).
- **Format verification oracle**: run unmodified upstream:
  ```bash
  ./kafka_2.13-4.4.0/bin/kafka-dump-log.sh --files /path/to/00000000000000000000.log --verify-index-only --deep-iteration
  ```

## 3. Harness A: Live KRaft Broker (`scripts/` + `bin/kafka_wire_bench`)

- `configs/kraft-pagecache.properties`: RF=1, OS page-cache durability (Kafka default).
- `configs/kraft-fsync.properties`: RF=1, `log.flush.interval.messages=1` (strict fsync per batch).
- `scripts/start_kafka.sh [pagecache|fsync] [g1gc|zgc] [heap_mb=1024] [pin_cores=""] [port=9092] [ctrl_port=9093]`:
  Formats fresh KRaft storage, launches Kafka 4.4.0, measures exact cold-start ms via `bin/kafka_wire_bench probe`, and prints JSON with `pid`, `cold_start_ms`, `idle_vm_rss_kib`.
- `scripts/stop_kafka.sh <work_dir> [out_json]`: Snapshots final `VmRSS` & peak `VmHWM` from `/proc/<pid>/status` before clean SIGTERM.
- `scripts/run_official_perf.sh <addr> <topic> <num_records> <record_size> <linger_ms> <batch_size> <acks> [pin_cores]`:
  Runs unmodified `kafka-topics.sh`, `kafka-producer-perf-test.sh`, and `kafka-consumer-perf-test.sh` against any broker (`Kafka` or `bkafka`).
- `bin/kafka_wire_bench`:
  - `probe -addr 127.0.0.1:9092`
  - `verify -addr 127.0.0.1:9092 -topic verify-oracle -records 500 -batch 25` (verifies offset continuity and SHA-256 over `(offset_be64 || key || val)`)
  - `bench-produce -addr ... -topic ... -conns 4 -batch-records 1 -record-bytes 512 -acks 1 -rate 20000 -warmup-sec 5 -duration-sec 10 -broker-pid <pid> -out-json ...` (`-rate > 0` = coordinated-omission-free open-loop; `-rate 0` = saturated closed-loop)
  - `bench-fetch -addr ... -topic ... -max-bytes 1048576 -out-json ...`

## 4. Harness B: Direct `.log` Engine (`log-engine/KafkaLogBench.java`)

Compiled directly against `kafka_2.13-4.4.0/libs/*` using real upstream `UnifiedLog`, `FileRecords`, `MemoryRecords`, `SkimpyOffsetMap`, and `org.apache.kafka.storage.internals.log.Cleaner`.

- **Generate corpus + golden oracle**:
  ```bash
  java -cp "log-engine/classes:kafka_2.13-4.4.0/libs/*" KafkaLogBench generate <out_dir> <num_records> <num_keys> <value_bytes> <tombstone_pct> <records_per_batch> <seed>
  ```
  - Produces `<out_dir>/bench-compact-0/00000000000000000000.log` (+ `.index`, `.timeindex`, plus rolled empty active segment so segment 0 is cleanable by Kafka `Cleaner`).
  - Keys are 16-byte UTF-8: `acct-%011d` (~25%), `ordr-%011d` (~25%), `evnt-%011d` (~50%).
  - Writes `<out_dir>/golden_generate.json` with exact `sha256_all_records`, `sha256_compacted_with_tombstones`, and `sha256_compacted_live_only`.
  - Digest formula for `sha256_all_records` (in offset order) and `sha256_compacted_*` (sorted lexicographically by UTF-8 key):
    for each record, feed `SHA256(offset_be64 || key_len_be32 || key_bytes || val_len_be32 || val_bytes)` where `val_len_be32 = -1` (and no value bytes) for tombstones.
- **Scan + CRC32C + prefix filter benchmark**:
  ```bash
  java -cp "log-engine/classes:kafka_2.13-4.4.0/libs/*" KafkaLogBench scan <seg0.log> <warmup_iters> <bench_iters> acct- <out_json>
  ```
- **Log Compaction benchmark (real unmodified Kafka `Cleaner`)**:
  ```bash
  java -cp "log-engine/classes:kafka_2.13-4.4.0/libs/*" KafkaLogBench compact <src_dir/bench-compact-0> <work_dir> <warmup_iters> <bench_iters> <out_json>
  ```
- **Verify any Blood-compacted `.log` directory**:
  ```bash
  java -cp "log-engine/classes:kafka_2.13-4.4.0/libs/*" KafkaLogBench verify-compacted <blood_compacted_dir>
  ```

## 5. Full-Scale Dataset, Fairness Audit & Quiet-Machine Runner

- **Pre-generated full `.log` corpus (`data-full/`)**:
  - Segment: `data-full/bench-compact-0/00000000000000000000.log` (`269,553,125` bytes / `257.07 MiB`, `1,000,000` records, `15,625` v2 batches, `100,000` key space / `99,993` unique keys, `256B` values, `5%` tombstones, seed `42`).
  - Verified with unmodified `kafka-dump-log.sh --verify-index-only --deep-iteration` (0 errors).
  - Golden oracle: `data-full/golden_full.json` (identical copy of `data-full/golden_generate.json`):
    - `sha256_all_records`: `4a7c3be258e0632b3680dafca7414b422b1b7334df3b3277c7c8ee97cd793b39`
    - `expected_compacted_total`: `99993` (`95093` live + `4900` tombstones)
    - `sha256_compacted_with_tombstones`: `efc44f4557a0781796bcde9260f81bc01e167eb6df991fd134318efaceacd3bc`
    - `sha256_compacted_live_only`: `03143f8e828f88f2c3df4f6a316b1ab1823d46136a73a3984fc1803ea444a6b3`
- **Fairness audit findings**:
  1. Verified via `javap -c Cleaner`: Apache Kafka's `Cleaner` calls `LogSegment.flush()` (`fsync`) on the newly written compacted `.log` + `.index` segment before swapping. Blood's `kafka-blood-log compact` MUST also `fsync`/`fdatasync` its compacted output `.log` + `.index` for 100% apples-to-apples fairness.
  2. Live broker tests support both `pagecache` (Kafka default) and `fsync` (`log.flush.interval.messages=1`), and both `g1gc` and `zgc` (`-XX:+UseZGC -XX:+ZGenerational`), with `taskset` core separation (`0-1` broker, `2-3` client) and 10s JVM warm-up.
- **One-command quiet-machine baseline runner (for independent verifier)**:
  ```bash
  ./scripts/run_quiet_baseline.sh out/quiet-baseline 1024 0-1 2-3
  ```
