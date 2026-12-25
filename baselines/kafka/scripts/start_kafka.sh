#!/usr/bin/env bash
set -euo pipefail

BASE="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
KAFKA_HOME="${BASE}/kafka_2.13-4.4.0"

MODE="${1:-pagecache}"     # pagecache | fsync
GC="${2:-g1gc}"            # g1gc | zgc
HEAP_MB="${3:-1024}"       # e.g. 512 or 1024
PIN_CORES="${4:-}"         # e.g. "0-1" or empty
PORT="${5:-9092}"
CTRL_PORT="${6:-9093}"

WORK_DIR="${BASE}/work/run-${MODE}-${GC}-${PORT}"
DATA_DIR="${WORK_DIR}/data"
LOG_FILE="${WORK_DIR}/kafka.log"
PID_FILE="${WORK_DIR}/kafka.pid"
META_JSON="${WORK_DIR}/startup.json"

rm -rf "${WORK_DIR}"
mkdir -p "${DATA_DIR}"

SRC_CFG="${BASE}/configs/kraft-${MODE}.properties"
if [[ ! -f "${SRC_CFG}" ]]; then
  echo "error: unknown mode ${MODE} (expected pagecache or fsync)" >&2
  exit 1
fi

RUN_CFG="${WORK_DIR}/server.properties"
sed \
  -e "s|log.dirs=.*|log.dirs=${DATA_DIR}|g" \
  -e "s|127.0.0.1:9092|127.0.0.1:${PORT}|g" \
  -e "s|127.0.0.1:9093|127.0.0.1:${CTRL_PORT}|g" \
  "${SRC_CFG}" > "${RUN_CFG}"

CLUSTER_ID="$("${KAFKA_HOME}/bin/kafka-storage.sh" random-uuid)"
"${KAFKA_HOME}/bin/kafka-storage.sh" format --standalone -t "${CLUSTER_ID}" -c "${RUN_CFG}" > "${WORK_DIR}/format.log" 2>&1

export KAFKA_HEAP_OPTS="-Xms${HEAP_MB}m -Xmx${HEAP_MB}m"
if [[ "${GC}" == "zgc" ]]; then
  export KAFKA_JVM_PERFORMANCE_OPTS="-server -XX:+UseZGC -XX:+ZGenerational -XX:+DisableExplicitGC -Djava.awt.headless=true"
else
  export KAFKA_JVM_PERFORMANCE_OPTS="-server -XX:+UseG1GC -XX:MaxGCPauseMillis=20 -XX:InitiatingHeapOccupancyPercent=35 -XX:G1HeapRegionSize=16M -XX:MinMetaspaceFreeRatio=50 -XX:MaxMetaspaceFreeRatio=80 -XX:+DisableExplicitGC -Djava.awt.headless=true"
fi

T0_NS="$(date +%s%N)"
if [[ -n "${PIN_CORES}" ]]; then
  nohup taskset -c "${PIN_CORES}" "${KAFKA_HOME}/bin/kafka-server-start.sh" "${RUN_CFG}" > "${LOG_FILE}" 2>&1 < /dev/null &
else
  nohup "${KAFKA_HOME}/bin/kafka-server-start.sh" "${RUN_CFG}" > "${LOG_FILE}" 2>&1 < /dev/null &
fi
PID=$!
echo "${PID}" > "${PID_FILE}"

# Wait for TCP + valid Kafka ApiVersions + Metadata RPC using our wire probe
READY=0
for _ in $(seq 1 300); do
  if ! kill -0 "${PID}" 2>/dev/null; then
    echo "error: kafka exited early; check ${LOG_FILE}" >&2
    tail -n 40 "${LOG_FILE}" >&2 || true
    exit 1
  fi
  if [[ -x "${BASE}/bin/kafka_wire_bench" ]]; then
    if "${BASE}/bin/kafka_wire_bench" probe -addr "127.0.0.1:${PORT}" >/dev/null 2>&1; then
      READY=1
      break
    fi
  else
    if bash -c "echo > /dev/tcp/127.0.0.1/${PORT}" 2>/dev/null; then
      READY=1
      break
    fi
  fi
  sleep 0.05
done
T1_NS="$(date +%s%N)"

if [[ "${READY}" -ne 1 ]]; then
  echo "error: kafka failed to become ready on 127.0.0.1:${PORT}" >&2
  tail -n 40 "${LOG_FILE}" >&2 || true
  kill "${PID}" 2>/dev/null || true
  exit 1
fi

COLD_START_MS="$(awk -v t0="${T0_NS}" -v t1="${T1_NS}" 'BEGIN{printf "%.2f", (t1 - t0) / 1000000.0}')"
RSS_KIB="$(awk '/^VmRSS:/{print $2}' "/proc/${PID}/status" 2>/dev/null || echo 0)"
HWM_KIB="$(awk '/^VmHWM:/{print $2}' "/proc/${PID}/status" 2>/dev/null || echo 0)"

cat > "${META_JSON}" <<EOF
{
  "engine": "apache-kafka-4.4.0-kraft",
  "mode": "${MODE}",
  "gc": "${GC}",
  "heap_mb": ${HEAP_MB},
  "pin_cores": "${PIN_CORES}",
  "addr": "127.0.0.1:${PORT}",
  "pid": ${PID},
  "work_dir": "${WORK_DIR}",
  "cold_start_ms": ${COLD_START_MS},
  "idle_vm_rss_kib": ${RSS_KIB},
  "idle_vm_hwm_kib": ${HWM_KIB}
}
EOF

cat "${META_JSON}"
