#!/usr/bin/env bash
set -euo pipefail

WORK_DIR="${1:?usage: stop_kafka.sh <work_dir> [out_json]}"
OUT_JSON="${2:-${WORK_DIR}/shutdown_mem.json}"
PID_FILE="${WORK_DIR}/kafka.pid"

if [[ ! -f "${PID_FILE}" ]]; then
  echo "error: missing ${PID_FILE}" >&2
  exit 1
fi
PID="$(cat "${PID_FILE}")"

RSS_KIB=0
HWM_KIB=0
if [[ -r "/proc/${PID}/status" ]]; then
  RSS_KIB="$(awk '/^VmRSS:/{print $2}' "/proc/${PID}/status" 2>/dev/null || echo 0)"
  HWM_KIB="$(awk '/^VmHWM:/{print $2}' "/proc/${PID}/status" 2>/dev/null || echo 0)"
fi

if kill -0 "${PID}" 2>/dev/null; then
  kill -TERM "${PID}" 2>/dev/null || true
  for _ in $(seq 1 100); do
    if ! kill -0 "${PID}" 2>/dev/null; then
      break
    fi
    sleep 0.1
  done
  if kill -0 "${PID}" 2>/dev/null; then
    kill -KILL "${PID}" 2>/dev/null || true
  fi
fi

cat > "${OUT_JSON}" <<EOF
{
  "pid": ${PID},
  "final_vm_rss_kib": ${RSS_KIB},
  "peak_vm_hwm_kib": ${HWM_KIB},
  "final_vm_rss_mib": $(awk -v k="${RSS_KIB}" 'BEGIN{printf "%.2f", k/1024.0}'),
  "peak_vm_hwm_mib": $(awk -v k="${HWM_KIB}" 'BEGIN{printf "%.2f", k/1024.0}')
}
EOF
cat "${OUT_JSON}"
