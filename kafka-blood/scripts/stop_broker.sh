#!/usr/bin/env bash
# Captures final VmRSS and peak VmHWM before clean SIGTERM shutdown.
# Usage: ./scripts/stop_broker.sh <work_dir> [out_json]
set -euo pipefail
WORK_DIR="${1:?usage: stop_broker.sh <work_dir> [out_json]}"
OUT_JSON="${2:-$WORK_DIR/stop_metrics.json}"
if [ ! -f "$WORK_DIR/broker.pid" ]; then
    echo '{"error":"no broker.pid"}' > "$OUT_JSON"
    exit 0
fi
PID="$(cat "$WORK_DIR/broker.pid")"
RSS=$(awk '/^VmRSS:/ {print $2}' "/proc/$PID/status" 2>/dev/null || echo 0)
HWM=$(awk '/^VmHWM:/ {print $2}' "/proc/$PID/status" 2>/dev/null || echo 0)
kill -TERM "$PID" 2>/dev/null || true
for _ in $(seq 1 50); do
    if ! kill -0 "$PID" 2>/dev/null; then break; fi
    sleep 0.02
done
kill -KILL "$PID" 2>/dev/null || true
cat <<EOF > "$OUT_JSON"
{"pid":$PID,"final_vm_rss_kib":$RSS,"peak_vm_hwm_kib":$HWM}
EOF
cat "$OUT_JSON"
