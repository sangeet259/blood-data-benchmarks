#!/usr/bin/env bash
set -euo pipefail

OUT="/home/antigravity/blood-bench/verify-report/final/kafka"
KAFKA_BASE="/home/antigravity/blood-bench/baselines/kafka"
KAFKA_HOME="${KAFKA_BASE}/kafka_2.13-4.4.0"
WIRE_BIN="${KAFKA_BASE}/bin/kafka_wire_bench"
BLOOD_KAFKA="/home/antigravity/blood-bench/kafka-blood"
BROKER_BIN="${BLOOD_KAFKA}/bin/kafka-blood-broker-rel"
LOG_BIN="${BLOOD_KAFKA}/bin/kafka-blood-log-rel"
LOG_FILE="${KAFKA_BASE}/data-full/bench-compact-0/00000000000000000000.log"
CP="${KAFKA_BASE}/log-engine/classes:${KAFKA_HOME}/libs/*"
BROKER_CORES="0-1"
CLIENT_CORES="2-3"

mkdir -p "${OUT}"

check_clean() {
  if pgrep -f "kafka-blood-broker|kafka\.Kafka" >/dev/null 2>&1; then
    echo "ERROR: stray broker process detected!" >&2
    exit 1
  fi
}

echo "================================================================"
echo "=== [A-R2.1] kafka-blood-log-rel Re-Verification (scan 1t/4t + compact --fsync) ==="
echo "================================================================"
for t in 1 2 3; do
  taskset -c 0 "${LOG_BIN}" scan "${LOG_FILE}" --prefix acct- --threads 1 --warmup 2 --iters 5 --sha256 \
    | tee "${OUT}/blood_rel_scan_1t_r${t}.json"
done
for t in 1 2 3; do
  taskset -c 0-3 "${LOG_BIN}" scan "${LOG_FILE}" --prefix acct- --threads 4 --warmup 2 --iters 5 --sha256 \
    | tee "${OUT}/blood_rel_scan_4t_r${t}.json"
done

sync && sleep 2
for t in 1 2 3; do
  rm -rf "${OUT}/work-compact" && mkdir -p "${OUT}/work-compact"
  taskset -c 0-3 "${LOG_BIN}" compact "${LOG_FILE}" "${OUT}/work-compact" \
    --retain-tombstones --fsync --warmup 0 --iters 1 | tee "${OUT}/blood_rel_compact_retain_r${t}.json"
done
java -cp "${CP}" KafkaLogBench verify-compacted "${OUT}/work-compact" | tee "${OUT}/blood_compact_verify.json"
COMP_LOG="$(ls "${OUT}"/work-compact/*.log | head -n 1)"
"${KAFKA_HOME}/bin/kafka-dump-log.sh" --files "${COMP_LOG}" --verify-index-only --deep-iteration \
  > "${OUT}/blood_compact_dumplog.txt" 2>&1
echo "compact dumplog invalid=$(grep -c 'isvalid: false' "${OUT}/blood_compact_dumplog.txt" || true)"
rm -rf "${OUT}/work-compact"

echo "================================================================"
echo "=== [A-R2.2] kafka-blood-broker-rel (pagecache, sparse .index, 0-1 vs 2-3) ==="
echo "================================================================"
check_clean
WORK_PC="${OUT}/work-blood-pagecache"
for cs in 1 2 3; do
  "${BLOOD_KAFKA}/scripts/start_broker.sh" pagecache "${BROKER_CORES}" 9092 "${WORK_PC}" "${BROKER_BIN}" \
    > "${OUT}/blood_r2_pagecache_startup_r${cs}.json"
  if [[ "${cs}" -lt 3 ]]; then
    "${BLOOD_KAFKA}/scripts/stop_broker.sh" "${WORK_PC}" "${OUT}/blood_r2_pagecache_coldstop_${cs}.json" >/dev/null
    rm -rf "${WORK_PC}"
  fi
done
cp "${OUT}/blood_r2_pagecache_startup_r3.json" "${OUT}/blood_r2_pagecache_startup.json"
cat "${OUT}/blood_r2_pagecache_startup.json"
PID_PC="$(cat "${WORK_PC}/broker.pid")"

taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" verify \
  -addr 127.0.0.1:9092 -topic "verify-r2-pc" -records 1000 -batch 25 | tee "${OUT}/blood_r2_pc_verify.txt"

taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
  -addr 127.0.0.1:9092 -topic "warmup-r2-pc" -partitions 4 -conns 4 \
  -batch-records 16 -record-bytes 512 -acks 1 -rate 0 \
  -warmup-sec 1 -duration-sec 4 -broker-pid "${PID_PC}" \
  -out-json "${OUT}/blood_r2_pc_warmup.json" >/dev/null

taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
  -addr 127.0.0.1:9092 -topic "ol5k-r2-pc" -partitions 4 -conns 4 \
  -batch-records 1 -record-bytes 512 -acks 1 -rate 5000 \
  -warmup-sec 3 -duration-sec 10 -broker-pid "${PID_PC}" \
  -out-json "${OUT}/blood_r2_pc_ol_5k_b1.json"

taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
  -addr 127.0.0.1:9092 -topic "ol15k-r2-pc" -partitions 4 -conns 4 \
  -batch-records 1 -record-bytes 512 -acks 1 -rate 15000 \
  -warmup-sec 3 -duration-sec 10 -broker-pid "${PID_PC}" \
  -out-json "${OUT}/blood_r2_pc_ol_15k_b1.json"

taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
  -addr 127.0.0.1:9092 -topic "sat1-r2-pc" -partitions 4 -conns 4 \
  -batch-records 1 -record-bytes 512 -acks 1 -rate 0 \
  -warmup-sec 3 -duration-sec 10 -broker-pid "${PID_PC}" \
  -out-json "${OUT}/blood_r2_pc_sat_b1.json"

taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
  -addr 127.0.0.1:9092 -topic "sat16-r2-pc" -partitions 4 -conns 4 \
  -batch-records 16 -record-bytes 512 -acks 1 -rate 0 \
  -warmup-sec 3 -duration-sec 10 -broker-pid "${PID_PC}" \
  -out-json "${OUT}/blood_r2_pc_sat_b16.json"

taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-fetch \
  -addr 127.0.0.1:9092 -topic "sat16-r2-pc" -max-bytes 1048576 \
  -out-json "${OUT}/blood_r2_pc_fetch_sat16.json"

echo "--- Official kafka-producer-perf-test.sh (lowlat 50k x 512B) ---"
taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-topics.sh" \
  --bootstrap-server 127.0.0.1:9092 --create --if-not-exists \
  --topic "off-lowlat-r2" --partitions 1 --replication-factor 1 > "${OUT}/blood_r2_off_lowlat.txt" 2>&1
taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-producer-perf-test.sh" \
  --topic "off-lowlat-r2" --num-records 50000 --record-size 512 --throughput -1 \
  --command-property bootstrap.servers=127.0.0.1:9092 acks=1 linger.ms=0 batch.size=16384 compression.type=none \
  >> "${OUT}/blood_r2_off_lowlat.txt" 2>&1
tail -n 3 "${OUT}/blood_r2_off_lowlat.txt"

echo "--- Official kafka-producer-perf-test.sh (batched 200k x 512B) ---"
taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-topics.sh" \
  --bootstrap-server 127.0.0.1:9092 --create --if-not-exists \
  --topic "off-batch-r2" --partitions 1 --replication-factor 1 > "${OUT}/blood_r2_off_batch.txt" 2>&1
taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-producer-perf-test.sh" \
  --topic "off-batch-r2" --num-records 200000 --record-size 512 --throughput -1 \
  --command-property bootstrap.servers=127.0.0.1:9092 acks=1 linger.ms=5 batch.size=65536 compression.type=none \
  >> "${OUT}/blood_r2_off_batch.txt" 2>&1
tail -n 3 "${OUT}/blood_r2_off_batch.txt"

echo "--- Official kafka-consumer-perf-test.sh (200k records) ---"
taskset -c "${CLIENT_CORES}" "${KAFKA_HOME}/bin/kafka-consumer-perf-test.sh" \
  --bootstrap-server 127.0.0.1:9092 --topic "off-batch-r2" --num-records 200000 --timeout 30000 \
  --command-property auto.offset.reset=earliest \
  > "${OUT}/blood_r2_off_consumer.txt" 2>&1
tail -n 5 "${OUT}/blood_r2_off_consumer.txt"

"${BLOOD_KAFKA}/scripts/stop_broker.sh" "${WORK_PC}" "${OUT}/blood_r2_pagecache_shutdown.json"

"${KAFKA_HOME}/bin/kafka-dump-log.sh" --files "${WORK_PC}/data/verify-r2-pc-0/00000000000000000000.log" \
  --verify-index-only --deep-iteration > "${OUT}/blood_r2_pc_dumplog_verify.txt" 2>&1
"${KAFKA_HOME}/bin/kafka-dump-log.sh" --files "${WORK_PC}/data/off-lowlat-r2-0/00000000000000000000.log" \
  --verify-index-only --deep-iteration > "${OUT}/blood_r2_pc_dumplog_off_lowlat.txt" 2>&1
echo "pc dumplog verify invalid=$(grep -c 'isvalid: false' "${OUT}/blood_r2_pc_dumplog_verify.txt" || true)"
echo "pc dumplog off-lowlat invalid=$(grep -c 'isvalid: false' "${OUT}/blood_r2_pc_dumplog_off_lowlat.txt" || true)"
rm -rf "${WORK_PC}"

echo "================================================================"
echo "=== [A-R2.3] kafka-blood-broker-rel (LITERAL fsync = SyncMode.Stable!) ==="
echo "================================================================"
sync && sleep 3
check_clean
WORK_FS="${OUT}/work-blood-fsync-stable"
for cs in 1 2 3; do
  "${BLOOD_KAFKA}/scripts/start_broker.sh" fsync "${BROKER_CORES}" 9092 "${WORK_FS}" "${BROKER_BIN}" \
    > "${OUT}/blood_r2_fsync_stable_startup_r${cs}.json"
  if [[ "${cs}" -lt 3 ]]; then
    "${BLOOD_KAFKA}/scripts/stop_broker.sh" "${WORK_FS}" "${OUT}/blood_r2_fsync_coldstop_${cs}.json" >/dev/null
    rm -rf "${WORK_FS}"
  fi
done
cp "${OUT}/blood_r2_fsync_stable_startup_r3.json" "${OUT}/blood_r2_fsync_stable_startup.json"
cat "${OUT}/blood_r2_fsync_stable_startup.json"
grep -i "mode=" "${WORK_FS}/broker.log" || true
PID_FS="$(cat "${WORK_FS}/broker.pid")"

taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" verify \
  -addr 127.0.0.1:9092 -topic "verify-r2-fs" -records 1000 -batch 25 | tee "${OUT}/blood_r2_fs_verify.txt"

sync && sleep 1
taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
  -addr 127.0.0.1:9092 -topic "fsync1-r2" -partitions 1 -conns 1 \
  -batch-records 1 -record-bytes 512 -acks 1 -rate 0 \
  -warmup-sec 2 -duration-sec 8 -broker-pid "${PID_FS}" \
  -out-json "${OUT}/blood_r2_fsync_stable_b1.json"

taskset -c "${CLIENT_CORES}" "${WIRE_BIN}" bench-produce \
  -addr 127.0.0.1:9092 -topic "fsync16-r2" -partitions 1 -conns 1 \
  -batch-records 16 -record-bytes 512 -acks 1 -rate 0 \
  -warmup-sec 2 -duration-sec 8 -broker-pid "${PID_FS}" \
  -out-json "${OUT}/blood_r2_fsync_stable_b16.json"

"${BLOOD_KAFKA}/scripts/stop_broker.sh" "${WORK_FS}" "${OUT}/blood_r2_fsync_stable_shutdown.json"

"${KAFKA_HOME}/bin/kafka-dump-log.sh" --files "${WORK_FS}/data/verify-r2-fs-0/00000000000000000000.log" \
  --verify-index-only --deep-iteration > "${OUT}/blood_r2_fs_dumplog_verify.txt" 2>&1
"${KAFKA_HOME}/bin/kafka-dump-log.sh" --files "${WORK_FS}/data/fsync16-r2-0/00000000000000000000.log" \
  --verify-index-only --deep-iteration > "${OUT}/blood_r2_fs_dumplog_fsync16.txt" 2>&1
echo "fs dumplog verify invalid=$(grep -c 'isvalid: false' "${OUT}/blood_r2_fs_dumplog_verify.txt" || true)"
echo "fs dumplog fsync16 invalid=$(grep -c 'isvalid: false' "${OUT}/blood_r2_fs_dumplog_fsync16.txt" || true)"
rm -rf "${WORK_FS}"
check_clean

echo "=== Suite A Round-2 COMPLETE ==="
