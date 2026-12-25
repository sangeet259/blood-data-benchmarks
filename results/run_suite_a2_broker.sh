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

run_official_suite() {
  local tag="$1"
  local addr="127.0.0.1:9092"

  echo "--- [${tag}] Official kafka-topics.sh + kafka-producer-perf-test.sh (low-latency: linger=0, 50k x 512B, acks=1) ---"
  taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-topics.sh" \
    --bootstrap-server "${addr}" --create --if-not-exists \
    --topic "off-lowlat-${tag}" --partitions 1 --replication-factor 1 > "${OUT}/${tag}_off_lowlat.txt" 2>&1
  taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-producer-perf-test.sh" \
    --topic "off-lowlat-${tag}" --num-records 50000 --record-size 512 --throughput -1 \
    --command-property bootstrap.servers="${addr}" acks=1 linger.ms=0 batch.size=16384 compression.type=none \
    >> "${OUT}/${tag}_off_lowlat.txt" 2>&1
  tail -n 3 "${OUT}/${tag}_off_lowlat.txt"

  echo "--- [${tag}] Official kafka-producer-perf-test.sh (batched: linger=5, batch=65536, 200k x 512B, acks=1) ---"
  taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-topics.sh" \
    --bootstrap-server "${addr}" --create --if-not-exists \
    --topic "off-batch-${tag}" --partitions 1 --replication-factor 1 > "${OUT}/${tag}_off_batch.txt" 2>&1
  taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-producer-perf-test.sh" \
    --topic "off-batch-${tag}" --num-records 200000 --record-size 512 --throughput -1 \
    --command-property bootstrap.servers="${addr}" acks=1 linger.ms=5 batch.size=65536 compression.type=none \
    >> "${OUT}/${tag}_off_batch.txt" 2>&1
  tail -n 3 "${OUT}/${tag}_off_batch.txt"

  echo "--- [${tag}] Official kafka-consumer-perf-test.sh (200k records from off-batch-${tag}) ---"
  taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-consumer-perf-test.sh" \
    --bootstrap-server "${addr}" --topic "off-batch-${tag}" --num-records 200000 --timeout 30000 \
    --command-property auto.offset.reset=earliest \
    > "${OUT}/${tag}_off_consumer.txt" 2>&1
  tail -n 5 "${OUT}/${tag}_off_consumer.txt"
}

run_workloads_on_broker() {
  local tag="$1"
  local mode="$2"
  local pid="$3"

  echo "--- [${tag}] kafka_wire_bench verify (1000 recs) ---"
  taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" verify \
    -addr 127.0.0.1:9092 -topic "verify-${tag}" -records 1000 -batch 25 \
    | tee "${OUT}/${tag}_verify.txt"

  if [[ "${mode}" == "pagecache" ]]; then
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

    run_official_suite "${tag}"
  else
    echo "--- [${tag}] Strict fsync Produce batch=1 (512B, acks=1, 1 conn) ---"
    taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
      -addr 127.0.0.1:9092 -topic "fsync1-${tag}" -partitions 1 -conns 1 \
      -batch-records 1 -record-bytes 512 -acks 1 -rate 0 \
      -warmup-sec 2 -duration-sec 8 -broker-pid "${pid}" \
      -out-json "${OUT}/${tag}_fsync_b1.json"

    echo "--- [${tag}] Strict fsync Produce batch=16 (512B, acks=1, 1 conn) ---"
    taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
      -addr 127.0.0.1:9092 -topic "fsync16-${tag}" -partitions 1 -conns 1 \
      -batch-records 16 -record-bytes 512 -acks 1 -rate 0 \
      -warmup-sec 2 -duration-sec 8 -broker-pid "${pid}" \
      -out-json "${OUT}/${tag}_fsync_b16.json"
  fi
}

run_kafka_kraft() {
  local mode="$1"
  local gc="$2"
  local tag="kafka_${mode}_${gc}"
  local work_dir="${KAFKA_BASE}/work/run-${mode}-${gc}-9092"
  check_clean

  echo "================================================================"
  echo "=== Starting Apache Kafka 4.4.0 KRaft: ${tag} ==="
  echo "================================================================"
  "${KAFKA_BASE}/scripts/start_kafka.sh" "${mode}" "${gc}" "${HEAP_MB}" "${BROKER_CORES}" 9092 9093 \
    > "${OUT}/${tag}_startup.json"
  cat "${OUT}/${tag}_startup.json"
  local pid
  pid="$(cat "${work_dir}/kafka.pid")"

  ( set -euo pipefail; run_workloads_on_broker "${tag}" "${mode}" "${pid}" ) || {
    "${KAFKA_BASE}/scripts/stop_kafka.sh" "${work_dir}" "${OUT}/${tag}_shutdown.json" || true
    rm -rf "${work_dir}"
    exit 1
  }

  "${KAFKA_BASE}/scripts/stop_kafka.sh" "${work_dir}" "${OUT}/${tag}_shutdown.json"
  rm -rf "${work_dir}"
  sleep 1
  check_clean
}

run_blood_broker() {
  local mode="$1"
  local tag="blood_rel_${mode}"
  local work_dir="${OUT}/work-${tag}"
  check_clean

  echo "================================================================"
  echo "=== Starting kafka-blood-broker-rel (x86-64-v3 --release): ${tag} ==="
  echo "================================================================"
  # Measure 3 cold starts for median/min/max
  for cs in 1 2 3; do
    "${BLOOD_KAFKA}/scripts/start_broker.sh" "${mode}" "${BROKER_CORES}" 9092 "${work_dir}" "${BLOOD_BROKER_BIN}" \
      > "${OUT}/${tag}_startup_run${cs}.json"
    if [[ "${cs}" -lt 3 ]]; then
      "${BLOOD_KAFKA}/scripts/stop_broker.sh" "${work_dir}" "${OUT}/${tag}_coldstop_${cs}.json" >/dev/null
      rm -rf "${work_dir}"
    fi
  done
  cp "${OUT}/${tag}_startup_run3.json" "${OUT}/${tag}_startup.json"
  cat "${OUT}/${tag}_startup.json"
  local pid
  pid="$(cat "${work_dir}/broker.pid")"

  ( set -euo pipefail; run_workloads_on_broker "${tag}" "${mode}" "${pid}" ) || {
    "${BLOOD_KAFKA}/scripts/stop_broker.sh" "${work_dir}" "${OUT}/${tag}_shutdown.json" || true
    exit 1
  }

  "${BLOOD_KAFKA}/scripts/stop_broker.sh" "${work_dir}" "${OUT}/${tag}_shutdown.json"

  echo "--- [${tag}] Verifying kafka-blood-broker live-written .log/.index with kafka-dump-log.sh ---"
  local verify_log="${work_dir}/data/verify-${tag}-0/00000000000000000000.log"
  "${KAFKA_HOME}/bin/kafka-dump-log.sh" --files "${verify_log}" --verify-index-only --deep-iteration \
    > "${OUT}/${tag}_dumplog_verify.txt" 2>&1
  echo "verify dumplog exit=$? invalid=$(grep -c 'isvalid: false' "${OUT}/${tag}_dumplog_verify.txt" || true)"

  if [[ "${mode}" == "pagecache" ]]; then
    local off_log="${work_dir}/data/off-lowlat-${tag}-0/00000000000000000000.log"
    "${KAFKA_HOME}/bin/kafka-dump-log.sh" --files "${off_log}" --verify-index-only --deep-iteration \
      > "${OUT}/${tag}_dumplog_off_lowlat.txt" 2>&1
    echo "off-lowlat (50k) dumplog exit=$? invalid=$(grep -c 'isvalid: false' "${OUT}/${tag}_dumplog_off_lowlat.txt" || true)"
  else
    local fs_log="${work_dir}/data/fsync16-${tag}-0/00000000000000000000.log"
    "${KAFKA_HOME}/bin/kafka-dump-log.sh" --files "${fs_log}" --verify-index-only --deep-iteration \
      > "${OUT}/${tag}_dumplog_fsync16.txt" 2>&1
    echo "fsync16 dumplog exit=$? invalid=$(grep -c 'isvalid: false' "${OUT}/${tag}_dumplog_fsync16.txt" || true)"
  fi

  rm -rf "${work_dir}"
  sleep 1
  check_clean
}

run_kafka_kraft pagecache g1gc
run_kafka_kraft pagecache zgc
run_kafka_kraft fsync g1gc
run_blood_broker pagecache
run_blood_broker fsync

echo "=== Suite A2 COMPLETE ==="
ls -lh "${OUT}"
