#!/usr/bin/env bash
set -euo pipefail

OUT="/home/antigravity/blood-bench/verify-report/kafka-broker"
KAFKA_BASE="/home/antigravity/blood-bench/baselines/kafka"
KAFKA_HOME="${KAFKA_BASE}/kafka_2.13-4.4.0"
WIRE_BIN="${KAFKA_BASE}/bin/kafka_wire_bench"
BLOOD_KAFKA="/home/antigravity/blood-bench/kafka-blood"
BLOOD_BROKER_BIN="${BLOOD_KAFKA}/bin/kafka-blood-broker-rel"
BROKER_CORES="0-1"
CLIENT_CORES="2-3"
HEAP_MB="1024"

mkdir -p "${OUT}"

check_clean() {
  if pgrep -f "kafka-blood-broker|kafka\.Kafka" >/dev/null 2>&1; then
    echo "ERROR: stray broker process detected!" >&2
    ps aux | grep -E "kafka-blood-broker|kafka\.Kafka" | grep -v grep >&2 || true
    exit 1
  fi
}

create_topic_ready() {
  local topic="$1"
  local parts="$2"
  taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-topics.sh" \
    --bootstrap-server 127.0.0.1:9092 --create --if-not-exists \
    --topic "${topic}" --partitions "${parts}" --replication-factor 1 >/dev/null 2>&1
  # Wait for all partitions to report Leader: 1 on KRaft
  for _ in $(seq 1 40); do
    local ready_cnt
    ready_cnt=$(taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-topics.sh" \
      --bootstrap-server 127.0.0.1:9092 --describe --topic "${topic}" 2>/dev/null | grep -c "Leader: 1" || true)
    if [[ "${ready_cnt}" -ge "${parts}" ]]; then
      break
    fi
    sleep 0.1
  done
  sleep 0.3
}

run_kafka_pagecache() {
  local gc="$1"
  local tag="kafka_pagecache_${gc}"
  local work_dir="${KAFKA_BASE}/work/run-pagecache-${gc}-9092"
  check_clean

  echo "================================================================"
  echo "=== Apache Kafka 4.4.0 KRaft (pagecache + ${gc}) ==="
  echo "================================================================"
  "${KAFKA_BASE}/scripts/start_kafka.sh" pagecache "${gc}" "${HEAP_MB}" "${BROKER_CORES}" 9092 9093 \
    > "${OUT}/${tag}_startup.json"
  cat "${OUT}/${tag}_startup.json"
  local pid
  pid="$(cat "${work_dir}/kafka.pid")"

  # Pre-create all topics cleanly and verify KRaft leadership
  create_topic_ready "verify-${tag}" 1
  create_topic_ready "warmup-${tag}" 4
  create_topic_ready "ol5k-${tag}" 4
  create_topic_ready "ol15k-${tag}" 4
  create_topic_ready "sat1-${tag}" 4
  create_topic_ready "sat16-${tag}" 4

  echo "--- [${tag}] verify (1000 recs) ---"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" verify \
    -addr 127.0.0.1:9092 -topic "verify-${tag}" -records 1000 -batch 25 \
    | tee "${OUT}/${tag}_verify.txt"

  echo "--- [${tag}] Pre-warmup (5s) ---"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
    -addr 127.0.0.1:9092 -topic "warmup-${tag}" -partitions 4 -conns 4 \
    -batch-records 16 -record-bytes 512 -acks 1 -rate 0 \
    -warmup-sec 1 -duration-sec 4 -broker-pid "${pid}" \
    -out-json "${OUT}/${tag}_warmup.json" >/dev/null

  echo "--- [${tag}] Open-loop fixed-rate 5,000 msg/s (b=1, 512B, acks=1, 4 conns) ---"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
    -addr 127.0.0.1:9092 -topic "ol5k-${tag}" -partitions 4 -conns 4 \
    -batch-records 1 -record-bytes 512 -acks 1 -rate 5000 \
    -warmup-sec 3 -duration-sec 10 -broker-pid "${pid}" \
    -out-json "${OUT}/${tag}_ol_5k_b1.json"

  echo "--- [${tag}] Open-loop fixed-rate 15,000 msg/s (b=1, 512B, acks=1, 4 conns) ---"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
    -addr 127.0.0.1:9092 -topic "ol15k-${tag}" -partitions 4 -conns 4 \
    -batch-records 1 -record-bytes 512 -acks 1 -rate 15000 \
    -warmup-sec 3 -duration-sec 10 -broker-pid "${pid}" \
    -out-json "${OUT}/${tag}_ol_15k_b1.json"

  echo "--- [${tag}] Saturated Produce batch=1 (512B, acks=1, 4 conns) ---"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
    -addr 127.0.0.1:9092 -topic "sat1-${tag}" -partitions 4 -conns 4 \
    -batch-records 1 -record-bytes 512 -acks 1 -rate 0 \
    -warmup-sec 3 -duration-sec 10 -broker-pid "${pid}" \
    -out-json "${OUT}/${tag}_sat_b1.json"

  echo "--- [${tag}] Saturated Produce batch=16 (512B, acks=1, 4 conns) ---"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
    -addr 127.0.0.1:9092 -topic "sat16-${tag}" -partitions 4 -conns 4 \
    -batch-records 16 -record-bytes 512 -acks 1 -rate 0 \
    -warmup-sec 3 -duration-sec 10 -broker-pid "${pid}" \
    -out-json "${OUT}/${tag}_sat_b16.json"

  echo "--- [${tag}] Sequential Fetch on sat16-${tag} p0 (max-bytes=1MiB) ---"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-fetch \
    -addr 127.0.0.1:9092 -topic "sat16-${tag}" -max-bytes 1048576 \
    -out-json "${OUT}/${tag}_fetch_sat16.json"

  echo "--- [${tag}] Official kafka-producer-perf-test.sh (low-latency: linger=0, 50k x 512B) ---"
  create_topic_ready "off-lowlat-${tag}" 1
  taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-producer-perf-test.sh" \
    --topic "off-lowlat-${tag}" --num-records 50000 --record-size 512 --throughput -1 \
    --command-property bootstrap.servers=127.0.0.1:9092 acks=1 linger.ms=0 batch.size=16384 compression.type=none \
    > "${OUT}/${tag}_off_lowlat.txt" 2>&1
  tail -n 3 "${OUT}/${tag}_off_lowlat.txt"

  echo "--- [${tag}] Official kafka-producer-perf-test.sh (batched: linger=5, batch=65536, 200k x 512B) ---"
  create_topic_ready "off-batch-${tag}" 1
  taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-producer-perf-test.sh" \
    --topic "off-batch-${tag}" --num-records 200000 --record-size 512 --throughput -1 \
    --command-property bootstrap.servers=127.0.0.1:9092 acks=1 linger.ms=5 batch.size=65536 compression.type=none \
    > "${OUT}/${tag}_off_batch.txt" 2>&1
  tail -n 3 "${OUT}/${tag}_off_batch.txt"

  echo "--- [${tag}] Official kafka-consumer-perf-test.sh (200k records) ---"
  taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-consumer-perf-test.sh" \
    --bootstrap-server 127.0.0.1:9092 --topic "off-batch-${tag}" --num-records 200000 --timeout 30000 \
    --command-property auto.offset.reset=earliest \
    > "${OUT}/${tag}_off_consumer.txt" 2>&1
  tail -n 5 "${OUT}/${tag}_off_consumer.txt"

  "${KAFKA_BASE}/scripts/stop_kafka.sh" "${work_dir}" "${OUT}/${tag}_shutdown.json"
  rm -rf "${work_dir}"
  sleep 1
  check_clean
}

run_clean_fsync_pair() {
  echo "=== Flushing dirty page cache before clean fsync head-to-head ==="
  sync && sleep 3

  # 1. Apache Kafka 4.4.0 fsync+g1gc
  local ktag="kafka_fsync_g1gc_clean"
  local kwork="${KAFKA_BASE}/work/run-fsync-g1gc-9092"
  check_clean
  "${KAFKA_BASE}/scripts/start_kafka.sh" fsync g1gc "${HEAP_MB}" "${BROKER_CORES}" 9092 9093 \
    > "${OUT}/${ktag}_startup.json"
  local kpid
  kpid="$(cat "${kwork}/kafka.pid")"
  create_topic_ready "fsync1-${ktag}" 1
  create_topic_ready "fsync16-${ktag}" 1
  sync && sleep 1
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
    -addr 127.0.0.1:9092 -topic "fsync1-${ktag}" -partitions 1 -conns 1 \
    -batch-records 1 -record-bytes 512 -acks 1 -rate 0 \
    -warmup-sec 2 -duration-sec 8 -broker-pid "${kpid}" \
    -out-json "${OUT}/${ktag}_b1.json"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
    -addr 127.0.0.1:9092 -topic "fsync16-${ktag}" -partitions 1 -conns 1 \
    -batch-records 16 -record-bytes 512 -acks 1 -rate 0 \
    -warmup-sec 2 -duration-sec 8 -broker-pid "${kpid}" \
    -out-json "${OUT}/${ktag}_b16.json"
  "${KAFKA_BASE}/scripts/stop_kafka.sh" "${kwork}" "${OUT}/${ktag}_shutdown.json"
  rm -rf "${kwork}"

  sync && sleep 3

  # 2. kafka-blood-broker-rel fsync
  local btag="blood_rel_fsync_clean"
  local bwork="${OUT}/work-${btag}"
  check_clean
  "${BLOOD_KAFKA}/scripts/start_broker.sh" fsync "${BROKER_CORES}" 9092 "${bwork}" "${BLOOD_BROKER_BIN}" \
    > "${OUT}/${btag}_startup.json"
  local bpid
  bpid="$(cat "${bwork}/broker.pid")"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
    -addr 127.0.0.1:9092 -topic "fsync1-${btag}" -partitions 1 -conns 1 \
    -batch-records 1 -record-bytes 512 -acks 1 -rate 0 \
    -warmup-sec 2 -duration-sec 8 -broker-pid "${bpid}" \
    -out-json "${OUT}/${btag}_b1.json"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
    -addr 127.0.0.1:9092 -topic "fsync16-${btag}" -partitions 1 -conns 1 \
    -batch-records 16 -record-bytes 512 -acks 1 -rate 0 \
    -warmup-sec 2 -duration-sec 8 -broker-pid "${bpid}" \
    -out-json "${OUT}/${btag}_b16.json"
  "${BLOOD_KAFKA}/scripts/stop_broker.sh" "${bwork}" "${OUT}/${btag}_shutdown.json"
  rm -rf "${bwork}"
  check_clean
}

run_kafka_pagecache g1gc
run_kafka_pagecache zgc
run_clean_fsync_pair

echo "=== Suite A2 fix COMPLETE ==="
