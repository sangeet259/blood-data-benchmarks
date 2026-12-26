#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
OUT="${OUT_DIR:-${ROOT}/results/kafka-log}"
KAFKA_BASE="${ROOT}/baselines/kafka"
BLOOD_KAFKA="${ROOT}/kafka-blood"
LOG_FILE="${KAFKA_BASE}/data-full/bench-compact-0/00000000000000000000.log"
SRC_DIR="${KAFKA_BASE}/data-full/bench-compact-0"
CP="${KAFKA_BASE}/log-engine/classes:${KAFKA_BASE}/kafka_2.13-4.4.0/libs/*"
DUMP_LOG="${KAFKA_BASE}/kafka_2.13-4.4.0/bin/kafka-dump-log.sh"

mkdir -p "${OUT}/classes" "${OUT}/work-java-compact" "${OUT}/work-blood-retain" "${OUT}/work-blood-drop"

echo "=== Compiling FairJavaScan audit class ==="
javac -cp "${CP}" -d "${OUT}/classes" "${KAFKA_BASE}/log-engine/FairJavaScan.java"

echo "=== [A1.1] Apache Kafka 4.4.0 KafkaLogBench scan (unmodified, WITH 2x SHA-256 in loop) - 1 core ==="
taskset -c 0 java -Xms1024m -Xmx1024m -cp "${CP}" KafkaLogBench \
  scan "${LOG_FILE}" 2 5 acct- "${OUT}/java_scan_unmod_1c.json"

echo "=== [A1.2] Apache Kafka 4.4.0 KafkaLogBench scan (unmodified, WITH 2x SHA-256 in loop) - 4 cores ==="
taskset -c 0-3 java -Xms1024m -Xmx1024m -cp "${CP}" KafkaLogBench \
  scan "${LOG_FILE}" 2 5 acct- "${OUT}/java_scan_unmod_4c.json"

echo "=== [A1.3] Apache Kafka 4.4.0 FairJavaScan (no SHA-256, zero-copy ByteBuffer) - 1 core ==="
taskset -c 0 java -Xms1024m -Xmx1024m -cp "${OUT}/classes:${CP}" FairJavaScan \
  "${LOG_FILE}" 2 5 acct- "${OUT}/java_scan_fair_nosha_1c.json"

echo "=== [A1.4] Apache Kafka 4.4.0 FairJavaScan (no SHA-256, zero-copy ByteBuffer) - 4 cores ==="
taskset -c 0-3 java -Xms1024m -Xmx1024m -cp "${OUT}/classes:${CP}" FairJavaScan \
  "${LOG_FILE}" 2 5 acct- "${OUT}/java_scan_fair_nosha_4c.json"

echo "=== [A1.5] kafka-blood-log-rel (fair default --release, x86-64-v3) scan 1t (3 trials x 5 iters) ==="
for t in 1 2 3; do
  taskset -c 0 "${BLOOD_KAFKA}/bin/kafka-blood-log-rel" scan "${LOG_FILE}" \
    --prefix acct- --threads 1 --warmup 2 --iters 5 --sha256 | tee "${OUT}/blood_rel_scan_1t_run${t}.json"
done

echo "=== [A1.6] kafka-blood-log-rel (fair default --release, x86-64-v3) scan 4t (3 trials x 5 iters) ==="
for t in 1 2 3; do
  taskset -c 0-3 "${BLOOD_KAFKA}/bin/kafka-blood-log-rel" scan "${LOG_FILE}" \
    --prefix acct- --threads 4 --warmup 2 --iters 5 --sha256 | tee "${OUT}/blood_rel_scan_4t_run${t}.json"
done

echo "=== [A1.7] kafka-blood-log (--lto=thin, x86-64-v3) scan 1t & 4t (3 trials x 5 iters) ==="
for t in 1 2 3; do
  taskset -c 0 "${BLOOD_KAFKA}/bin/kafka-blood-log" scan "${LOG_FILE}" \
    --prefix acct- --threads 1 --warmup 2 --iters 5 --sha256 | tee "${OUT}/blood_thin_scan_1t_run${t}.json"
done
for t in 1 2 3; do
  taskset -c 0-3 "${BLOOD_KAFKA}/bin/kafka-blood-log" scan "${LOG_FILE}" \
    --prefix acct- --threads 4 --warmup 2 --iters 5 --sha256 | tee "${OUT}/blood_thin_scan_4t_run${t}.json"
done

echo "=== [A1.8] Measure Blood scan + SHA-256 end-to-end wall time (1 iter, 1t) ==="
python3 -c '
import subprocess, time, json
cmd = ["taskset", "-c", "0", "'"${BLOOD_KAFKA}"'/bin/kafka-blood-log-rel", "scan", "'"${LOG_FILE}"'", "--prefix", "acct-", "--threads", "1", "--warmup", "0", "--iters", "1", "--sha256"]
times = []
last = None
for i in range(4):
    t0 = time.perf_counter()
    out = subprocess.check_output(cmd, text=True)
    dt = (time.perf_counter() - t0) * 1000.0
    if i > 0:
        times.append(dt)
    last = json.loads(out)
times.sort()
res = {"cmd": " ".join(cmd), "scan_only_ms": last["elapsed_ms"], "wall_with_sha256_median_ms": round(times[1], 3), "wall_with_sha256_all_ms": [round(x, 3) for x in times], "sha256_overhead_est_ms": round(times[1] - last["elapsed_ms"], 3), "sha256": last["sha256"]}
with open("'"${OUT}"'/blood_rel_scan_plus_sha256_wall.json", "w") as f:
    json.dump(res, f, indent=2)
print(json.dumps(res, indent=2))
'

echo "=== [A1.9] Apache Kafka 4.4.0 LogCleaner compact (warmup=1, iters=3, full fsync) ==="
taskset -c 0-3 java -Xms1024m -Xmx1024m -cp "${CP}" KafkaLogBench \
  compact "${SRC_DIR}" "${OUT}/work-java-compact" 1 3 "${OUT}/java_compact.json"

echo "=== [A1.10] Verify Java compacted segment with kafka-dump-log.sh ==="
"${DUMP_LOG}" --files "${OUT}/work-java-compact/bench-compact-0/00000000000000000000.log" \
  --verify-index-only --deep-iteration 2>&1 | tee "${OUT}/java_compact_dumplog.txt"

echo "=== [A1.11] kafka-blood-log-rel compact --retain-tombstones --fsync (warmup=1 + 3 runs) ==="
rm -rf "${OUT}/work-blood-retain" && mkdir -p "${OUT}/work-blood-retain"
taskset -c 0-3 "${BLOOD_KAFKA}/bin/kafka-blood-log-rel" compact "${LOG_FILE}" "${OUT}/work-blood-retain" \
  --retain-tombstones --fsync --warmup 1 --iters 1 > "${OUT}/blood_rel_compact_retain_warmup.json"
for t in 1 2 3; do
  rm -rf "${OUT}/work-blood-retain" && mkdir -p "${OUT}/work-blood-retain"
  taskset -c 0-3 "${BLOOD_KAFKA}/bin/kafka-blood-log-rel" compact "${LOG_FILE}" "${OUT}/work-blood-retain" \
    --retain-tombstones --fsync --warmup 0 --iters 1 | tee "${OUT}/blood_rel_compact_retain_run${t}.json"
done

echo "=== [A1.12] Verify Blood --retain-tombstones compacted segment (verify-compacted + kafka-dump-log.sh) ==="
java -cp "${CP}" KafkaLogBench verify-compacted "${OUT}/work-blood-retain" | tee "${OUT}/blood_compact_retain_verify.json"
RETAIN_LOG="$(ls "${OUT}"/work-blood-retain/*.log | head -n 1)"
"${DUMP_LOG}" --files "${RETAIN_LOG}" --verify-index-only --deep-iteration 2>&1 | tee "${OUT}/blood_compact_retain_dumplog.txt"

echo "=== [A1.13] kafka-blood-log-rel compact --drop-tombstones --fsync (warmup=1 + 3 runs) ==="
rm -rf "${OUT}/work-blood-drop" && mkdir -p "${OUT}/work-blood-drop"
taskset -c 0-3 "${BLOOD_KAFKA}/bin/kafka-blood-log-rel" compact "${LOG_FILE}" "${OUT}/work-blood-drop" \
  --drop-tombstones --fsync --warmup 1 --iters 1 > "${OUT}/blood_rel_compact_drop_warmup.json"
for t in 1 2 3; do
  rm -rf "${OUT}/work-blood-drop" && mkdir -p "${OUT}/work-blood-drop"
  taskset -c 0-3 "${BLOOD_KAFKA}/bin/kafka-blood-log-rel" compact "${LOG_FILE}" "${OUT}/work-blood-drop" \
    --drop-tombstones --fsync --warmup 0 --iters 1 | tee "${OUT}/blood_rel_compact_drop_run${t}.json"
done

echo "=== [A1.14] Verify Blood --drop-tombstones compacted segment (verify-compacted + kafka-dump-log.sh) ==="
java -cp "${CP}" KafkaLogBench verify-compacted "${OUT}/work-blood-drop" | tee "${OUT}/blood_compact_drop_verify.json"
DROP_LOG="$(ls "${OUT}"/work-blood-drop/*.log | head -n 1)"
"${DUMP_LOG}" --files "${DROP_LOG}" --verify-index-only --deep-iteration 2>&1 | tee "${OUT}/blood_compact_drop_dumplog.txt"

echo "=== [A1.15] kafka-blood-log (--lto=thin) compact --retain-tombstones --fsync (3 runs) ==="
for t in 1 2 3; do
  rm -rf "${OUT}/work-blood-retain" && mkdir -p "${OUT}/work-blood-retain"
  taskset -c 0-3 "${BLOOD_KAFKA}/bin/kafka-blood-log" compact "${LOG_FILE}" "${OUT}/work-blood-retain" \
    --retain-tombstones --fsync --warmup 0 --iters 1 | tee "${OUT}/blood_thin_compact_retain_run${t}.json"
done

# Cleanup large temporary compacted dirs after verification
rm -rf "${OUT}/work-java-compact" "${OUT}/work-blood-retain" "${OUT}/work-blood-drop"
echo "=== Suite A1 COMPLETE ==="
