#!/usr/bin/env bash
set -euo pipefail

# One-command quiet-machine baseline runner for Apache Kafka 4.4.0
# Runs:
#   1. Direct .log engine benchmarks (FileRecords scan + LogCleaner compact) on data-full (1M records / 257 MiB)
#   2. Live KRaft single-node RF=1 broker benchmarks (pagecache+g1gc, pagecache+zgc, fsync+g1gc)
#      with taskset core pinning (broker on cores 0-1, client on cores 2-3):
#      - cold start + idle RSS
#      - open-loop fixed-rate Produce (coordinated-omission-free p50/p99/p99.9)
#      - saturated Produce (batch=1 low-latency AND batch=64 throughput)
#      - sequential Fetch
#      - official kafka-producer-perf-test.sh & kafka-consumer-perf-test.sh

BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT_DIR="${1:-${BASE}/out/quiet-baseline}"
HEAP_MB="${2:-1024}"
BROKER_CORES="${3:-0-1}"
CLIENT_CORES="${4:-2-3}"
CP="${BASE}/log-engine/classes:${BASE}/kafka_2.13-4.4.0/libs/*"

mkdir -p "${OUT_DIR}"

echo "=== [Part 1/2] Direct .log Engine Benchmarks (data-full: 1M records / 257 MiB) ==="
if [[ ! -f "${BASE}/data-full/bench-compact-0/00000000000000000000.log" ]]; then
  echo "error: missing data-full; run KafkaLogBench generate data-full first" >&2
  exit 1
fi

echo "--- FileRecords scan (1-core pinned: core 0, warmup=2, iters=5) ---"
taskset -c 0 java -Xms"${HEAP_MB}m" -Xmx"${HEAP_MB}m" -cp "${CP}" KafkaLogBench \
  scan "${BASE}/data-full/bench-compact-0/00000000000000000000.log" 2 5 acct- \
  "${OUT_DIR}/log_scan_1core.json"

echo "--- FileRecords scan (4-core unpinned, warmup=2, iters=5) ---"
java -Xms"${HEAP_MB}m" -Xmx"${HEAP_MB}m" -cp "${CP}" KafkaLogBench \
  scan "${BASE}/data-full/bench-compact-0/00000000000000000000.log" 2 5 acct- \
  "${OUT_DIR}/log_scan_4core.json"

echo "--- LogCleaner compact (warmup=1, iters=3) ---"
java -Xms"${HEAP_MB}m" -Xmx"${HEAP_MB}m" -cp "${CP}" KafkaLogBench \
  compact "${BASE}/data-full/bench-compact-0" "${BASE}/work/quiet-compact" 1 3 \
  "${OUT_DIR}/log_compact.json"

run_broker_suite() {
  local mode="$1"
  local gc="$2"
  local tag="${mode}_${gc}"
  local work_dir="${BASE}/work/run-${mode}-${gc}-9092"

  echo "=== [Part 2/2] Live Kafka 4.4.0 KRaft Broker (${tag}, heap=${HEAP_MB}m, broker=${BROKER_CORES}, client=${CLIENT_CORES}) ==="
  "${BASE}/scripts/start_kafka.sh" "${mode}" "${gc}" "${HEAP_MB}" "${BROKER_CORES}" 9092 9093 > "${OUT_DIR}/broker_${tag}_startup.json"
  cat "${OUT_DIR}/broker_${tag}_startup.json"
  local pid
  pid="$(cat "${work_dir}/kafka.pid")"

  # Always stop broker cleanly on error or end of function
  (
    set -euo pipefail
    taskset -c "${CLIENT_CORES}" "${BASE}/bin/kafka_wire_bench" verify \
      -addr 127.0.0.1:9092 -topic "verify-${tag}" -records 1000 -batch 25

    if [[ "${mode}" == "pagecache" ]]; then
      # Open-loop fixed-rate latency test (10k msg/s, batch=1, acks=1, 4 conns, 10s warmup + 15s measure)
      taskset -c "${CLIENT_CORES}" "${BASE}/bin/kafka_wire_bench" bench-produce \
        -addr 127.0.0.1:9092 -topic "openloop-${tag}" -partitions 4 -conns 4 \
        -batch-records 1 -record-bytes 512 -acks 1 -rate 10000 \
        -warmup-sec 10 -duration-sec 15 -broker-pid "${pid}" \
        -out-json "${OUT_DIR}/broker_${tag}_produce_openloop_10k.json"

      # Saturated low-latency Produce (batch=1, acks=1, 4 conns)
      taskset -c "${CLIENT_CORES}" "${BASE}/bin/kafka_wire_bench" bench-produce \
        -addr 127.0.0.1:9092 -topic "sat1-${tag}" -partitions 4 -conns 4 \
        -batch-records 1 -record-bytes 512 -acks 1 -rate 0 \
        -warmup-sec 10 -duration-sec 15 -broker-pid "${pid}" \
        -out-json "${OUT_DIR}/broker_${tag}_produce_sat_b1.json"

      # Saturated batched Produce (batch=64, acks=1, 4 conns)
      taskset -c "${CLIENT_CORES}" "${BASE}/bin/kafka_wire_bench" bench-produce \
        -addr 127.0.0.1:9092 -topic "sat64-${tag}" -partitions 4 -conns 4 \
        -batch-records 64 -record-bytes 512 -acks 1 -rate 0 \
        -warmup-sec 5 -duration-sec 10 -broker-pid "${pid}" \
        -out-json "${OUT_DIR}/broker_${tag}_produce_sat_b64.json"

      # Sequential Fetch on partition 0 of sat64 topic
      taskset -c "${CLIENT_CORES}" "${BASE}/bin/kafka_wire_bench" bench-fetch \
        -addr 127.0.0.1:9092 -topic "sat64-${tag}" -max-bytes 1048576 \
        -out-json "${OUT_DIR}/broker_${tag}_fetch.json"

      # Official upstream kafka-producer-perf-test.sh + kafka-consumer-perf-test.sh
      "${BASE}/scripts/run_official_perf.sh" 127.0.0.1:9092 "official-${tag}" 100000 512 0 16384 1 "${CLIENT_CORES}" \
        | tee "${OUT_DIR}/broker_${tag}_official_perf.txt"
    else
      # Strict fsync-per-batch mode (smaller warmup/duration since fsync is disk-latency bound)
      taskset -c "${CLIENT_CORES}" "${BASE}/bin/kafka_wire_bench" bench-produce \
        -addr 127.0.0.1:9092 -topic "fsync-${tag}" -partitions 1 -conns 1 \
        -batch-records 1 -record-bytes 512 -acks 1 -rate 0 \
        -warmup-sec 3 -duration-sec 10 -broker-pid "${pid}" \
        -out-json "${OUT_DIR}/broker_${tag}_produce_fsync_b1.json"
    fi
  ) || {
    "${BASE}/scripts/stop_kafka.sh" "${work_dir}" "${OUT_DIR}/broker_${tag}_shutdown.json" || true
    exit 1
  }

  "${BASE}/scripts/stop_kafka.sh" "${work_dir}" "${OUT_DIR}/broker_${tag}_shutdown.json"
}

run_broker_suite pagecache g1gc
run_broker_suite pagecache zgc
run_broker_suite fsync g1gc

echo "=== Kafka quiet baseline complete. Reports in ${OUT_DIR} ==="
ls -lh "${OUT_DIR}"
