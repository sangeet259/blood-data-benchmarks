#!/usr/bin/env bash
# Starts kafka-blood-broker, measures exact cold-start ms via kafka_wire_bench probe,
# and records idle VmRSS/VmHWM matching baselines/kafka/scripts/start_kafka.sh.
# Usage: ./scripts/start_broker.sh [pagecache|fsync] [pin_cores=""] [port=9092] [work_dir=""] [bin_path=""]
set -euo pipefail
SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)"
ROOT="$(dirname "$SCRIPT_DIR")"
MODE="${1:-pagecache}"
PIN_CORES="${2:-}"
PORT="${3:-9092}"
WORK_DIR="${4:-/tmp/kafka-blood-run-${MODE}-${PORT}}"
BIN="${5:-$ROOT/bin/kafka-blood-broker}"
PROBE="${KAFKA_WIRE_BENCH:-$(dirname "$ROOT")/baselines/kafka/bin/kafka_wire_bench}"

rm -rf "$WORK_DIR"
mkdir -p "$WORK_DIR/data"

MODE_FLAG="--fsync-mode=none"
if [ "$MODE" = "fsync" ] || [ "$MODE" = "stable" ] || [ "$MODE" = "fsync-stable" ]; then
    MODE_FLAG="--fsync-mode=stable"
elif [ "$MODE" = "fdatasync" ] || [ "$MODE" = "ordered" ] || [ "$MODE" = "fsync-ordered" ]; then
    MODE_FLAG="--fsync-mode=ordered"
fi

CMD=("$BIN" --host 127.0.0.1 --port "$PORT" --data-dir "$WORK_DIR/data" "$MODE_FLAG")
if [ -n "$PIN_CORES" ]; then
    CMD=(taskset -c "$PIN_CORES" "${CMD[@]}")
fi

t0_ns=$(date +%s%N)
"${CMD[@]}" >"$WORK_DIR/broker.log" 2>&1 &
PID=$!
echo "$PID" > "$WORK_DIR/broker.pid"

for _ in $(seq 1 200); do
    if "$PROBE" probe -addr "127.0.0.1:${PORT}" >/dev/null 2>&1; then
        break
    fi
    sleep 0.005
done
t1_ns=$(date +%s%N)
COLD_MS=$(python3 -c "print(round(($t1_ns - $t0_ns)/1e6, 3))")
IDLE_RSS=$(awk '/^VmRSS:/ {print $2}' "/proc/$PID/status" 2>/dev/null || echo 0)
IDLE_HWM=$(awk '/^VmHWM:/ {print $2}' "/proc/$PID/status" 2>/dev/null || echo 0)

cat <<EOF > "$WORK_DIR/start_metrics.json"
{"broker":"kafka-blood","binary":"$BIN","mode":"$MODE","pin_cores":"$PIN_CORES","port":$PORT,"pid":$PID,"cold_start_ms":$COLD_MS,"idle_vm_rss_kib":$IDLE_RSS,"idle_vm_hwm_kib":$IDLE_HWM,"work_dir":"$WORK_DIR"}
EOF
cat "$WORK_DIR/start_metrics.json"
